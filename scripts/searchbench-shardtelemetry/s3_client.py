"""Reduce one closed S3 client capture separately from physical accounting."""
import argparse
from collections import Counter, defaultdict
import hashlib
import json
from pathlib import Path

from accounting import S3_OPERATIONS, byte_upper_bound, flag, natural, records


OPERATIONS = S3_OPERATIONS - {"COPY", "LIST", "POST"}
FIELDS = {"kind", "index", "operation", "retry", "submitted_body_bytes",
          "polled_body_bytes", "status", "body", "outcome"}


def summarize(source, expected_sha256):
    digest = hashlib.sha256()
    attempts = defaultdict(Counter)
    sizes = defaultdict(Counter)
    pending = Counter()
    count = 0
    closed = False
    for row in records(source, digest, limit=512):
        if closed or not isinstance(row, dict):
            raise ValueError("invalid or trailing client record")
        if row.get("kind") == "s3_client_end":
            if set(row) != {"kind", "records"} or natural(row["records"]) != count:
                raise ValueError("incorrect client record count")
            closed = True
            continue
        count += 1
        if (set(row) != FIELDS or row["kind"] != "s3_client"
                or natural(row["index"]) != count or type(row["operation"]) is not str
                or row["operation"] not in OPERATIONS):
            raise ValueError("unexpected client operation or sequence")
        op, body, outcome = row["operation"], row["body"], row["outcome"]
        sent, polled = natural(row["submitted_body_bytes"]), natural(row["polled_body_bytes"])
        status, retry = row["status"], flag(row["retry"])
        # DELETE describes the store operation. DeleteObjects sends an XML
        # request body even when the client submits a single object.
        if (body not in ("none", "complete", "incomplete", "error")
                or outcome not in ("ok", "retried", "error", "cancelled")
                or (status is None) != (body == "none")
                or (status is not None and not 100 <= natural(status) <= 999)
                or (status is None and polled)
                or (outcome == "ok" and body in ("none", "error"))
                or (op in ("GET", "HEAD", "MULTIPART_ABORT") and sent)):
            raise ValueError("inconsistent client attempt")
        if retry and not pending[op]:
            raise ValueError("unexpected client retry")
        pending[op] += int(outcome == "retried") - int(retry)
        attempts[op].update(operations=int(not retry), attempts=1, retries=int(retry),
                            submitted_body_bytes=sent, polled_body_bytes=polled)
        if status is not None:
            attempts[op][f"http_{status // 100}xx"] += 1
        attempts[op][outcome] += 1
        attempts[op]["body_" + body] += 1
        for name, size in (("submitted", sent), ("polled", polled)):
            sizes[f"{op}/{name}"][byte_upper_bound(size)] += 1
    if not closed or not count or any(pending.values()) or digest.hexdigest() != expected_sha256:
        raise ValueError("incomplete or mismatched client capture")
    return {"client": "object_store/reqwest", "sha256": expected_sha256, "records": count,
            "physical_comparison_complete": False, "client_attempts": dict(attempts),
            "body_counts_by_byte_upper_bound": dict(sizes)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args()
    try:
        with args.capture.open("rb") as source:
            print(json.dumps(summarize(source, args.sha256), sort_keys=True))
    except (OSError, ValueError, TypeError):
        parser.error("invalid or unavailable S3 client capture")
