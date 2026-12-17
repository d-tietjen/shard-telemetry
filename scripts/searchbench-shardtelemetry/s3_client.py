"""Reduce one closed S3 client capture separately from physical accounting."""
import argparse
from collections import Counter, defaultdict
import hashlib
import json
from pathlib import Path

from accounting import S3_OPERATIONS, byte_upper_bound, flag, natural, records


OPERATIONS = S3_OPERATIONS - {"COPY", "POST"}
FIELDS = {"kind", "index", "operation", "retry", "submitted_body_bytes",
          "polled_body_bytes", "status", "body", "outcome"}
WITH_SELECTION = FIELDS | {"component", "response_length", "selected_bytes", "service_ack"}
COMPONENTS = {"catalog_control", "catalog_root", "catalog_page", "manifest", "payload",
              "query_index", "dictionary", "dictionary_catalog", "unknown"}


def selection_stats(stats, row):
    """Account for complete, non-resumed GETs at the cache miss boundary."""
    component = row["component"]
    if not isinstance(component, str) or component not in COMPONENTS:
        raise ValueError("unexpected object component")
    op = row["operation"]
    length, selected = row["response_length"], row["selected_bytes"]
    ack = flag(row["service_ack"])
    polled = row["polled_body_bytes"]
    if ((row["status"] is None and (length is not None or ack))
            or (length is not None and natural(length) < polled)
            or (op == "HEAD" and length not in (None, 0))
            or (op == "LIST" and component != "catalog_control")
            or (selected is not None and op != "GET")):
        raise ValueError("inconsistent response measurements")
    group = stats[component]
    group.update(attempts=1, service_acknowledgements=int(ack), polled_body_bytes=polled)
    if op != "GET":
        return
    if selected is not None:
        natural(selected)
    if (row["outcome"] != "ok" or row["retry"] or row["body"] != "complete"
            or row["status"] not in (200, 206) or length != polled):
        group.update(unresolved_gets=1, unresolved_polled_bytes=polled)
        return
    # Unplanned full reads use the whole consumed body. A planned span
    # can contain only a gap when the provider splits a dense selection.
    useful = polled if selected is None else selected
    if useful > polled:
        raise ValueError("selected intervals exceed the complete response")
    group.update(complete_gets=1, complete_bytes=polled, selected_bytes=useful,
                 gap_bytes=polled - useful)


def summarize(source, expected_sha256):
    digest = hashlib.sha256()
    attempts = defaultdict(Counter)
    sizes = defaultdict(Counter)
    selection = defaultdict(Counter)
    fields = None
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
        if fields is None:
            fields = set(row)
        if (fields not in (FIELDS, WITH_SELECTION) or set(row) != fields or row["kind"] != "s3_client"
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
                or (op in ("GET", "HEAD", "LIST", "MULTIPART_ABORT") and sent)):
            raise ValueError("inconsistent client attempt")
        if retry and not pending[op]:
            raise ValueError("unexpected client retry")
        if fields == WITH_SELECTION:
            selection_stats(selection, row)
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
            **({"selection": dict(selection)} if selection else {}),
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
