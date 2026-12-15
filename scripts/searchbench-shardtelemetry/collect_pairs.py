"""Collect the pinned adapter's first and repeat answers after full ingestion admission."""
import argparse
from contextlib import contextmanager, nullcontext
from hashlib import sha256
from http.client import HTTPException
from io import BytesIO
import json
import math
import os
from pathlib import Path
import re
import signal
import time

from accounting import MIB, natural, read_json, unique_fields
from fresh_reader import fresh_reader
from stream import digest, files_in, identify, line, source_identity
import verify_loader as gate


IDS = range(1, 93)
ANSWER_BYTES = 4 * MIB


def admit(args):
    """Rebuild the pre-query report. Never authorize a scan from readiness flags alone."""
    pin = read_json(args.manifest)
    witness = read_json(args.witness)
    gate.check_files(witness, manifest=args.manifest, receipt=args.receipt,
                     readback=args.readback, costs=args.costs)
    if args.queries.stat().st_size > MIB or digest(args.queries) != pin["query_sha256"]:
        raise ValueError("query definitions differ from the admitted input")
    files = identify(files_in(args.corpus))
    if files != pin["files"] or source_identity(files) != pin["source_id"]:
        raise ValueError("input files differ from the admitted source")
    receipt = (gate.legacy(args.receipt, pin) if witness["arm"] == "legacy-otlp"
               else read_json(args.receipt))
    report = gate.check(pin, receipt, read_json(args.readback), read_json(args.costs, 16 * MIB), witness)
    if json.dumps(report, sort_keys=True) != json.dumps(read_json(args.admission), sort_keys=True):
        raise ValueError("expected the exact pre-query admission")
    return report


def reader_settings(report, env):
    """Check declared reader settings. Actual cache state requires independent observations."""
    resources = report["resources"]
    # Older admissions predate the split between the engine and the loader.
    engine_bytes = resources.get("engine_bytes", resources["ram"])
    settings = {"ST_RUN_ID": report["run"], "ST_TENANT": resources["tenant"],
                "ST_REVISION": resources["revision"], "ST_S3_REGION": resources["region"],
                "ST_CPU_SET": resources["cpu_set"], "ST_MAX_RAM_BYTES": str(engine_bytes),
                "ST_SHARDS": str(resources["shards"]), "ST_TENANT_PARTITIONS": str(resources["partitions"])}
    scope = sha256(env["ST_S3_BUCKET"].encode() + b"\0" + env["ST_S3_PREFIX"].encode()).hexdigest()
    if (scope != report["scope_sha256"] or not env["ST_S3_BUCKET"] or not env["ST_S3_PREFIX"]
            or any(env[key] != value for key, value in settings.items())
            or env.get("ST_HTTP_HOST", "127.0.0.1") != "127.0.0.1" or not env["ST_TOKEN"]
            or not 1 <= int(env["ST_HTTP_PORT"]) <= 65535):
        raise ValueError("timed reader settings differ from admission")
    warm = env.get("SEARCHBENCH_QUERY_TIMEOUT") or "120"
    cutoffs = {"cold": env.get("SEARCHBENCH_COLD_TIMEOUT") or warm, "warm": warm}
    if not all(re.fullmatch(r"[1-9][0-9]{0,4}", seconds) for seconds in cutoffs.values()):
        raise ValueError("expected positive query deadlines in seconds")
    return {key: int(value) for key, value in cutoffs.items()}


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


def answer(q, source):
    """Digest the same canonical form for both sides, never a status, row count or timing alone."""
    h = sha256()
    rows = size = return_count = 0
    scalar = q <= 32 or q >= 84
    while raw := source.readline(MIB + 1):
        size += len(raw)
        if size > ANSWER_BYTES or len(raw) > MIB or not raw.endswith(b"\n"):
            raise ValueError("oversize or incomplete answer")
        if scalar:
            if rows or not re.fullmatch(rb"(0|[1-9][0-9]{0,19})\n", raw):
                raise ValueError("invalid cardinality answer")
            return_count = natural(int(raw))
            h.update(raw)
        else:
            h.update(canonical_row(q, raw))
        rows += 1
    if scalar and not rows:
        raise ValueError("missing cardinality answer")
    if ((33 <= q <= 53 or 68 <= q <= 83) and rows > 100) or (q in (57, 58, 59, 67) and rows > 20):
        raise ValueError("answer exceeds query limit")
    return h.hexdigest(), return_count if scalar else rows


def inputs(report, adapter, references, pinned):
    """Validate every independent answer and query before starting even the first pair."""
    if references.stat().st_size > MIB or digest(references) != gate.hex_digest(pinned):
        raise ValueError("reference manifest changed")
    refs = read_json(references)
    if (refs["format"] != "adapter-v1" or refs["independent"] is not True
            or not isinstance(refs["run"], str) or not refs["run"].strip() or refs["run"] == report["run"]
            or any(refs[k] != report[k] for k in ("source_id", "rows", "query_sha256"))
            or set(refs["answers"]) != {str(i) for i in IDS}):
        raise ValueError("incomplete, different or non-independent reference set")
    gate.hex_digest(refs["provenance_sha256"])
    mapping = adapter.query_map()
    if len(mapping) != len(IDS) or set(mapping.values()) != set(IDS):
        raise ValueError("adapter must resolve all 92 unique query IDs")
    queries = {q: sql for sql, q in mapping.items()}
    for q in IDS:
        ref = refs["answers"][str(q)]
        sql = queries[q]
        if sha256((sql + "\n").encode()).hexdigest() != ref["sql_sha256"]:
            raise ValueError(f"Q{q:02d} reference used different SQL")
        item = {"id": q, "sql": sql, "params": adapter.spec(q)}
        if "unavailable" in ref:
            reason = ref["unavailable"]
            if "raw_sha256" in ref or not isinstance(reason, str) or not reason.strip() or len(reason) > 384:
                raise ValueError("expected one reference or a brief reason for its absence")
            item["unavailable"] = reason
        else:
            path = references.parent / f"Q{q:02d}.answer"
            if path.stat().st_size > ANSWER_BYTES or digest(path) != ref["raw_sha256"]:
                raise ValueError(f"Q{q:02d} reference bytes differ")
            with path.open("rb") as source:
                item["reference_sha256"], _ = answer(q, source)
            item["raw_sha256"] = ref["raw_sha256"]
        yield item


class Capture(BytesIO):
    """The adapter writes a count or JSON lines in chunks. Never buffer raw RowBinary results."""

    def write(self, data):
        if self.tell() + len(data) > ANSWER_BYTES:
            raise BufferError("answer exceeded the capture limit")
        return super().write(data)


@contextmanager
def deadline(seconds):
    """Bound a whole attempt, including a stream of individually short socket reads."""
    def expired(*_):
        raise TimeoutError

    previous = signal.signal(signal.SIGALRM, expired)
    try:
        signal.setitimer(signal.ITIMER_REAL, seconds)
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def attempt(item, phase, seconds, perform, target):
    q = item["id"]
    capture = Capture()
    start = time.monotonic_ns()
    try:
        with deadline(seconds):
            rows, elapsed = perform(q, capture)
    except (OSError, HTTPException, RuntimeError, ValueError, BufferError) as exc:
        # Never copy response bodies or connection details into the ledger.
        http = re.match(r"Q\d+ HTTP (\d{3}):", str(exc))
        status = "timeout" if isinstance(exc, TimeoutError) else "failed"
        if http and http[1] == "501":
            status = "unsupported"
        reason = "HTTP " + http[1] if http else type(exc).__name__
        if isinstance(exc, BufferError):
            reason = "answer exceeded capture limit"
        result = {"status": status, "reason": reason, "elapsed_ns": time.monotonic_ns() - start}
    else:
        elapsed_ns = natural(round(elapsed * 1_000_000_000))
        if not elapsed_ns:
            raise ValueError("adapter returned no positive timing")
        result = {"elapsed_ns": elapsed_ns}
        capture.seek(0)
        try:
            actual, count = answer(q, capture)
            if count != natural(rows):
                raise ValueError("inconsistent adapter row count")
        except (ValueError, OverflowError, RecursionError):
            result.update(status="failed", reason="invalid answer or row count")
        else:
            result["answer_sha256"] = actual
            if "unavailable" in item:
                result.update(status="failed", reason="no independent reference: " + item["unavailable"])
            elif actual != item["reference_sha256"]:
                result.update(status="different", reason="ordered canonical answer differs")
            else:
                result.update(status="ok", answers_verified=True)
    with capture.getbuffer() as raw:
        (target / f"Q{q:02d}.{phase}").write_bytes(raw)
        result["raw_sha256"] = sha256(raw).hexdigest()
    return result


def collect(report, adapter, references, pinned, cutoffs, target, reader_binary_sha256=None):
    plan = list(inputs(report, adapter, references, pinned))
    header = {"kind": "pairs", **{key: report[key] for key in gate.PAIR_KEYS}}
    if reader_binary_sha256 is not None:
        header["reader_binary_sha256"] = gate.hex_digest(reader_binary_sha256)
    target.mkdir(mode=0o700)
    with (target / "inputs.jsonl").open("xb") as out:
        for item in plan:
            out.write(line(item))
    partial = target / "pairs.partial"
    with partial.open("xb") as out:
        out.write(line(header))
        for item in plan:
            row = {"id": item["id"]}
            if "reference_sha256" in item:
                row["reference_sha256"] = item["reference_sha256"]
            reader = (fresh_reader(item["id"], target, cutoffs["cold"])
                      if reader_binary_sha256 is not None else nullcontext())
            with reader as observation:
                for phase in ("cold", "warm"):
                    row[phase] = attempt(item, phase, cutoffs[phase], adapter.perform, target)
            if observation is not None:
                row["reader"] = observation
            out.write(line(row))
            out.flush()
    if reader_binary_sha256 is not None and digest(Path(os.environ["ST_BINARY"])) != reader_binary_sha256:
        raise ValueError("reader binary changed during collection")
    with partial.open("rb") as source:
        summary = gate.pairs(source, report)
    path = target / "pairs.jsonl"
    partial.rename(path)
    return {"run": report["run"], "pairs_sha256": digest(path), "references_sha256": pinned,
            "inputs_sha256": digest(target / "inputs.jsonl"), "deadlines_seconds": cutoffs,
            "reader_binary_sha256": reader_binary_sha256,
            "counts": summary["counts"], "verified_pairs": summary["verified_pairs"]}


def terminate(signum, _frame):
    # Unwind the active pair so an interrupted collector reaps its foreground child.
    raise SystemExit(128 + signum)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("corpus", "manifest", "receipt", "readback", "costs", "witness", "admission"):
        parser.add_argument(key, type=Path)
    parser.add_argument("--references", type=Path, required=True)
    parser.add_argument("--references-sha256", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--fresh-readers", action="store_true",
                        help="start a new observed read-only server for each pair")
    args = parser.parse_args()
    args.queries = Path(os.environ["ST_QUERY_FILE"])
    admission_sha256 = digest(args.admission)
    report = admit(args)
    cutoffs = reader_settings(report, os.environ)
    if signal.getitimer(signal.ITIMER_REAL) != (0.0, 0.0):
        parser.error("collector requires its own process timer")
    import adapter
    if args.fresh_readers:
        signal.signal(signal.SIGTERM, terminate)
    binary = digest(Path(os.environ["ST_BINARY"])) if args.fresh_readers else None
    summary = collect(report, adapter, args.references, args.references_sha256, cutoffs, args.output, binary)
    summary["admission_sha256"] = admission_sha256
    print(json.dumps(summary, sort_keys=True))


if __name__ == "__main__":
    main()
