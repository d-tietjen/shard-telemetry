"""Refuse comparisons until an independent, fresh reader matches the original input."""
import argparse
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import re

from accounting import read_json, records, natural
from stream import files_in, identify


def digest(path):
    result = sha256()
    with path.open("rb") as source:
        while body := source.read(1 << 20):
            result.update(body)
    return result.hexdigest()


def legacy(log, pin):
    """Read the original load hook's output without changing its hot path."""
    text = {}
    with log.open("rb") as source:
        while raw := source.readline(65537):
            if len(raw) > 65536:
                raise ValueError("oversize legacy output")
            name, _, value = raw.decode().strip().partition(": ")
            if name in {"loaded rows", "S3 settlement elapsed seconds", "batch limits"}:
                if name in text:
                    raise ValueError("multiple legacy loads in receipt")
                text[name] = value
    limits = re.fullmatch(r"(\d+) rows, (\d+) Arrow bytes, (\d+) OTLP bytes", text["batch limits"])
    if not limits or list(map(int, limits.groups()[:2])) != [pin["batch_rows"], pin["arrow_bytes"]]:
        raise ValueError("legacy input allowance differs")
    if (int(text["loaded rows"]) != pin["reference"]["rows"]
            or not re.fullmatch(r"\d+\.\d+", text["S3 settlement elapsed seconds"])):
        raise ValueError("legacy load incomplete")
    return {"arm": "legacy-otlp", "legacy_limits": text["batch limits"]}


def check(pin, receipt, cold, costs, witness):
    ref = pin["reference"]
    if (not natural(ref["rows"]) or not re.fullmatch("[a-f0-9]{128}", ref["multiset_digest"])
            or natural(ref["max_timestamp_ns"]) < natural(ref["min_timestamp_ns"])):
        raise ValueError("invalid typed reference")
    if (cold["match"] is not True or cold["reference"] != ref or cold["observed"] != ref
            or not natural(cold["arrow_streams"])):
        raise ValueError("independent typed readback differs")
    if (witness["fresh_reader"] is not True or witness["writer_stopped"] is not True
            or not natural(costs["cold_verification_gets"]) or costs["source_id"] != pin["source_id"]
            or costs["rows"] != ref["rows"] or costs["run"] != witness["run"]):
        raise ValueError("independent cold reader evidence is incomplete")
    arm = receipt["arm"]
    operations = costs["physical_attempts"]
    if not any(k.startswith("s3/") and k.endswith(("/PUT", "/MULTIPART_PART"))
               and v["sent"] > 0 and v["attempts"] > v["failures"] for k, v in operations.items()):
        raise ValueError("missing physical publication observations")
    protocol = {"legacy-otlp": "/OTLP", "logger-otlp": "/OTLP", "native": "/NATIVE"}.get(arm)
    if protocol and not any(k.startswith("wire/ingest/") and k.endswith(protocol)
                            and v["sent"] > 0 and v["received"] > 0 for k, v in operations.items()):
        raise ValueError("missing physical network observations")
    if arm == "legacy-otlp":
        if not receipt.get("legacy_limits"):
            raise ValueError("missing original OTLP output")
    else:
        if arm not in {"logger-otlp", "embedded", "declared", "native"}:
            raise ValueError("unknown arm")
        if (receipt["completed"] is not True or receipt["eligible_for_cold_verification"] is not True
                or receipt["source_id"] != pin["source_id"] or receipt["reference"] != ref
                or receipt["ordered_digest"] != pin["ordered_digest"]
                or receipt["input_rows"] != ref["rows"] or receipt["acknowledged_rows"] != ref["rows"]
                or receipt["mapping"]["changed_rows"] or receipt["transfers"]["negotiated_envelopes"]):
            raise ValueError("partial, transformed or fallback load")
        if arm == "native" and not natural(receipt["transfers"]["negotiated_columns"]):
            raise ValueError("no negotiated column transfers")
        if receipt["settings"]["s3"] is not True or any(receipt["settings"][k] != witness[k] for k in (
                "run", "revision", "tenant", "region", "shards", "partitions")):
            raise ValueError("cold reader identity differs from the writer")
        probe = receipt["reads"]
        if probe is not None and (natural(probe["failures"]) or not natural(probe["nonempty_during_load"])):
            raise ValueError("no successful concurrent read during ingestion or read failures observed")
    return {"arm": arm, "source_id": pin["source_id"], "rows": ref["rows"], "run": costs["run"],
            "typed_readback": True, "ready_for_query_checks": True}


def pairs(source):
    """Preserve cutoffs and semantic differences in a complete first/repeat ledger."""
    seen = set()
    issues = []
    totals = Counter()
    for row in records(source):
        index = natural(row["id"])
        if not 1 <= index <= 92 or index in seen:
            raise ValueError("unexpected or duplicate query ID")
        seen.add(index)
        for phase in ("cold", "warm"):
            result = row[phase]
            status = result["status"]
            if status not in ("ok", "unsupported", "timeout", "failed", "different"):
                raise ValueError("invalid query status")
            if status == "ok":
                if result["answers_verified"] is not True or not natural(result["elapsed_ns"]):
                    raise ValueError("unchecked answer or timing")
            else:
                reason = result["reason"]
                if not isinstance(reason, str) or not 0 < len(reason) <= 512:
                    raise ValueError("missing or oversize query diagnostic")
                issues.append({"id": index, "phase": phase, "status": status, "reason": reason})
            totals[f"{phase}_{status}"] += 1
    if len(seen) != 92:
        raise ValueError("missing query pair")
    return {"counts": totals, "exceptions": issues}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for item in ("corpus", "manifest", "receipt", "readback", "costs", "witness"):
        parser.add_argument(item, type=Path)
    parser.add_argument("--legacy", action="store_true")
    parser.add_argument("--pairs", type=Path)
    args = parser.parse_args()
    pin, witness = read_json(args.manifest), read_json(args.witness)
    if identify(files_in(args.corpus)) != pin["files"]:
        raise ValueError("source SHA-256 or part order differs from pin")
    for key in ("manifest", "receipt", "readback", "costs"):
        if digest(getattr(args, key)) != witness[key + "_sha256"]:
            raise ValueError("evidence digest mismatch for " + key)
    receipt = legacy(args.receipt, pin) if args.legacy else read_json(args.receipt)
    if not args.legacy and receipt["arm"] == "legacy-otlp":
        raise ValueError("use the original legacy load output")
    report = check(pin, receipt, read_json(args.readback), read_json(args.costs), witness)
    if args.pairs:
        with args.pairs.open("rb") as source:
            report["query_outcomes"] = pairs(source)
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
