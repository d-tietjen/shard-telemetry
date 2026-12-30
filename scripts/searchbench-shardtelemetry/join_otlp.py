"""Validate original-sender and independent physical evidence before publishing observations."""
import argparse
from hashlib import sha256
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

import accounting
from stream import digest, line
import verify_loader


ATTEMPT = {"kind", "phase", "operation", "component", "sent_bytes", "received_bytes",
           "useful_bytes", "billable_transfer_bytes", "billable_request", "retry", "failed"}
EOF = object()  # JSON null is a record too.


def wire_rows(source, target, batches, identity):
    checksum = sha256()
    rows = accounting.records(source, checksum)
    for i in range(batches + 1):
        row = next(rows, EOF)
        payload = i < batches
        expected = ("ingest", "payload", "OTLP") if payload else ("flush", "control", "HTTP")
        if (not isinstance(row, dict) or set(row) != ATTEMPT | {"request_body_bytes", "response_body_bytes"}
                or row["kind"] != "wire" or (row["phase"], row["component"], row["operation"]) != expected
                or row["failed"] or row["retry"] or row["billable_request"] or row["billable_transfer_bytes"]
                or accounting.natural(row["request_body_bytes"]) != row["useful_bytes"]
                or (not payload and (row["useful_bytes"] or accounting.natural(row["response_body_bytes"])))):
            raise ValueError("incomplete or unexpected original HTTP exchange")
        target.write(line(row))
    expected = dict(kind="wire_end", records=batches + 1, sha256=checksum.hexdigest(), **identity)
    end = next(rows, EOF)
    if (not isinstance(end, dict) or any(end.get(k) != v for k, v in expected.items())
            or accounting.natural(end.get("records")) != batches + 1 or next(rows, EOF) is not EOF):
        raise ValueError("missing, mismatched or nonterminal HTTP evidence trailer")
    for key in ("run_sha256", "scope_sha256", "source_id"):
        verify_loader.hex_digest(end.get(key))
    return end


def check_ranges(row):
    """Count consumed intervals once in coordinates of this actual GET reply."""
    ranges = row.pop("useful_ranges")
    if not isinstance(ranges, list):
        raise ValueError("missing GET intervals")
    previous = total = 0
    for interval in ranges:
        if not isinstance(interval, list) or len(interval) != 2:
            raise ValueError("expected a pair of GET offsets")
        start, stop = map(accounting.natural, interval)
        if not previous <= start < stop <= accounting.natural(row["received_bytes"]):
            raise ValueError("overlapping or out-of-bounds GET intervals")
        previous = stop
        total += stop - start
    if total != accounting.natural(row["useful_bytes"]):
        raise ValueError("GET intervals differ from useful bytes")


def physical_rows(source, target, wire, rates_sha256):
    records = accounting.records(source)
    count = listings = 0
    for row in records:
        if not isinstance(row, dict):
            raise ValueError("expected an independent S3 attempt")
        if row.get("kind") == "end":
            break
        fields = ATTEMPT | {"useful_ranges"} if row.get("operation") == "GET" else ATTEMPT
        if row.get("kind") != "s3" or set(row) != fields:
            raise ValueError("expected a redacted physical S3 attempt with explicit billing")
        if row["operation"] == "GET":
            check_ranges(row)
        if row["phase"] == "inventory" and row["operation"] == "LIST" and not row["failed"]:
            listings += 1
        target.write(line(row))
        count += 1
    else:
        raise ValueError("missing physical evidence trailer")

    run = row.get("run")
    if (not isinstance(run, str) or not 0 < len(run.strip()) <= 256
            or sha256(run.encode()).hexdigest() != wire["run_sha256"]
            or row.get("complete") is not True or accounting.natural(row.get("records")) != count
            or row.get("arm") != "legacy-otlp" or row.get("rates_sha256") != rates_sha256
            or any(row.get(k) != wire[k] for k in ("scope_sha256", "source_id", "receipt_sha256"))
            or next(records, EOF) is not EOF):
        raise ValueError("physical evidence is incomplete or for a different run, source, receipt, scope or rates")
    end = dict(kind="end", run=run, arm="legacy-otlp", source_id=wire["source_id"],
               scope_sha256=wire["scope_sha256"], receipt_sha256=wire["receipt_sha256"],
               records=wire["records"] + count, complete=True)
    target.write(line(end))
    return verify_loader.hex_digest(row.get("versions_sha256")), listings


def join(manifest, receipt, wire, physical, rates, versions, local_data, output):
    pin = accounting.read_json(manifest)
    sender = verify_loader.legacy(receipt, pin)
    batches = accounting.natural(sender["submitted_batches"])
    identity = dict(source_id=pin["source_id"], receipt_sha256=digest(receipt))
    # The provisional trailer stays private. Link the result only after all
    # checks pass, without replacing an earlier successful collection.
    with NamedTemporaryFile(dir=output.parent, suffix=".partial") as target:
        with wire.open("rb") as source:
            summary = wire_rows(source, target, batches, identity)
        with physical.open("rb") as source:
            inventory_sha, listings = physical_rows(source, target, summary, digest(rates))
        target.seek(0)
        with versions.open("rb") as pages:
            costs = accounting.fold(target, accounting.read_json(rates), pin["reference"]["rows"], versions=pages)
        coverage = costs["inventory_coverage"]
        if inventory_sha != coverage["sha256"] or listings < coverage["pages"]:
            raise ValueError("inventory differs from recorded pages or lacks physical listing attempts")
        costs["settled_local"] = accounting.local_bytes(local_data)
        payload = verify_loader.physical(costs, sender, pin)
        controls = verify_loader.control_counts(sender["arm"], batches, payload, None)
        verify_loader.wire_controls(costs["physical_attempts"], sender["arm"], controls)
        verify_loader.sender_capture(costs, sender, controls, payload["attempts"])
        os.link(target.name, output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("manifest", "receipt", "wire", "physical", "rates"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--s3-versions", dest="versions", type=Path, required=True)
    parser.add_argument("--local-data", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    try:
        join(**vars(parser.parse_args()))
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
        parser.error(f"cannot reconcile original HTTP and physical S3 evidence ({type(exc).__name__})")


if __name__ == "__main__":
    main()
