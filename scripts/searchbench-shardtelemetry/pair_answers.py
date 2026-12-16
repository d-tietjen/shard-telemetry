"""Compare independent references and retained SearchBench captures with one projection."""
from hashlib import sha256
import json
import math
import re

from accounting import MIB, natural, read_json, records, unique_fields
from stream import digest, line


IDS = range(1, 93)
ANSWER_BYTES = 4 * MIB


def canonical_row(q, raw):
    """Only normalize JSON object spelling. Preserve result order, ties, duplicate rows and types."""
    obj = json.loads(raw, object_pairs_hook=unique_fields)
    if not isinstance(obj, dict):
        raise ValueError("expected an answer object")
    if 54 <= q <= 67:
        if (set(obj) != {"keys", "count"} or not natural(obj["count"])
                or not isinstance(obj["keys"], list) or len(obj["keys"]) != (2 if q == 67 else 1)
                or any(value is not None and not isinstance(value, str) for value in obj["keys"])):
            raise ValueError("wrong group projection")
    else:
        field = "score" if q <= 53 else "severity_text"
        if (set(obj) != {"timestamp", "message", "resource_attributes_json", field}
                or natural(obj["timestamp"]) >= 1 << 63 or not isinstance(obj["message"], str)
                or not isinstance(obj["resource_attributes_json"], str)):
            raise ValueError("wrong ranked or time projection")
        if field == "score":
            if type(obj[field]) not in (int, float) or not math.isfinite(obj[field]):
                raise ValueError("invalid relevance score")
        elif not isinstance(obj[field], str):
            raise ValueError("invalid severity")
    return line(dict(sorted(obj.items())))


def answer(q, source, expected_raw=None):
    """Digest the same canonical form for both sides, never a status, row count or timing alone."""
    h = sha256()
    raw_hash = sha256() if expected_raw is not None else None
    rows = size = return_count = 0
    scalar = q <= 32 or q >= 84
    while raw := source.readline(MIB + 1):
        size += len(raw)
        if size > ANSWER_BYTES or len(raw) > MIB or not raw.endswith(b"\n"):
            raise ValueError("oversize or incomplete answer")
        if raw_hash is not None:
            raw_hash.update(raw)
        if scalar:
            if rows or not re.fullmatch(rb"(0|[1-9][0-9]{0,19})\n", raw):
                raise ValueError("invalid cardinality answer")
            return_count = natural(int(raw))
            h.update(raw)
        else:
            h.update(canonical_row(q, raw))
        rows += 1
    if raw_hash is not None and raw_hash.hexdigest() != expected_raw:
        raise ValueError(f"Q{q:02d} raw answer differs")
    if scalar and not rows:
        raise ValueError("missing cardinality answer")
    if ((33 <= q <= 53 or 68 <= q <= 83) and rows > 100) or (q in (57, 58, 59, 67) and rows > 20):
        raise ValueError("answer exceeds query limit")
    return h.hexdigest(), return_count if scalar else rows


def reference_set(report, references, pinned):
    if references.stat().st_size > MIB or digest(references) != pinned:
        raise ValueError("reference manifest changed")
    refs = read_json(references)
    if (refs["format"] != "adapter-v1" or refs["independent"] is not True or not natural(refs["rows"])
            or not isinstance(refs["run"], str) or not refs["run"].strip() or refs["run"] == report["run"]
            or any(refs[k] != report[k] for k in ("source_id", "rows", "query_sha256"))
            or set(refs["answers"]) != {str(i) for i in IDS}):
        raise ValueError("incomplete, different or non-independent reference set")
    provenance = references.parent / "provenance.json"
    if (provenance == references or not provenance.is_file() or provenance.stat().st_size > MIB
            or digest(provenance) != refs["provenance_sha256"]
            or not isinstance(read_json(provenance), dict)):
        raise ValueError("reference provenance differs")
    return refs["answers"]


def reference(q, sql, ref, directory):
    if sha256((sql + "\n").encode()).hexdigest() != ref["sql_sha256"]:
        raise ValueError(f"Q{q:02d} reference used different SQL")
    if "unavailable" in ref:
        reason = ref["unavailable"]
        if "raw_sha256" in ref or not isinstance(reason, str) or not reason.strip() or len(reason) > 384:
            raise ValueError("expected one reference or a brief reason for its absence")
        return {"unavailable": reason}
    if not isinstance(ref.get("raw_sha256"), str):
        raise ValueError(f"Q{q:02d} missing reference digest")
    with (directory / f"Q{q:02d}.answer").open("rb") as source:
        canonical, _ = answer(q, source, ref["raw_sha256"])
    return {"reference_sha256": canonical, "raw_sha256": ref["raw_sha256"]}


def check_collection(directory, admission, summary, references):
    """Replay all evidence without a server. Failed requests can have partial captures."""
    pins = summary["collection"]
    refs = reference_set(admission, references, pins["references_sha256"])
    inputs_hash = sha256()
    with (directory / "inputs.jsonl").open("rb") as source:
        plan = records(source, inputs_hash, limit=MIB)
        for q in IDS:
            item = next(plan, None)
            if not isinstance(item, dict) or natural(item.get("id")) != q:
                raise ValueError("incomplete or unordered query plan")
            expected = reference(q, item["sql"], refs[str(q)], references.parent)
            if (set(item) != {"id", "sql", "params", *expected}
                    or any(item.get(key) != value for key, value in expected.items())):
                raise ValueError(f"Q{q:02d} plan differs from reference")
            row = summary["pairs"][str(q)]
            for phase in ("cold", "warm"):
                outcome = row[phase]
                path = directory / f"Q{q:02d}.{phase}"
                if outcome["status"] in ("ok", "different"):
                    if row["reference_sha256"] != expected.get("reference_sha256"):
                        raise ValueError(f"Q{q:02d} canonical reference differs")
                    with path.open("rb") as raw:
                        actual, _ = answer(q, raw, outcome["raw_sha256"])
                    if actual != outcome["answer_sha256"]:
                        raise ValueError(f"Q{q:02d} canonical result differs")
                elif path.stat().st_size > ANSWER_BYTES or digest(path) != outcome["raw_sha256"]:
                    raise ValueError(f"Q{q:02d} partial capture differs")
        if any(True for _ in plan) or inputs_hash.hexdigest() != pins["inputs_sha256"]:
            raise ValueError("query plan digest or length differs")
