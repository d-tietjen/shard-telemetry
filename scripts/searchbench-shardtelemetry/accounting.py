"""Fold bounded, redacted provider observations without opening a bucket."""
import argparse
from collections import Counter, defaultdict
from contextlib import nullcontext
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import re

MIB = 1 << 20
# One STNP header, STM1 prefix and single partition receipt.
NATIVE_ACK_BYTES = 32 + 8 + 36
PHASES = {
    "startup", "schema", "ingest", "index", "flush", "recovery", "maintenance",
    "cold_verify", "active_reads", "query_cold", "query_warm", "inventory",
}
# Startup belongs to the writer. Reader startup is recovery, even before
# its first scan. Concurrent probes retain their own physical observations.
INGESTION_PHASES = {"startup", "schema", "ingest", "index", "flush"}
S3_OPERATIONS = {
    "GET", "HEAD", "PUT", "POST", "COPY", "LIST", "DELETE",
    "MULTIPART_START", "MULTIPART_PART", "MULTIPART_COMPLETE", "MULTIPART_ABORT",
}
SENDER_OPERATIONS = {
    ("startup", "authentication", "NATIVE"), ("startup", "describe", "NATIVE"),
    ("ingest", "authentication", "NATIVE"), ("ingest", "negotiation", "NATIVE"),
    ("ingest", "payload", "NATIVE"), ("ingest", "payload", "OTLP"),
    ("flush", "control", "HTTP"),
}


def unique_fields(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate JSON field")
    return result


def read_json(path, limit=MIB):
    with Path(path).open("rb") as f:
        data = f.read(limit + 1)
    if len(data) > limit:
        raise ValueError("oversize input document")
    return json.loads(data, object_pairs_hook=unique_fields)


def records(source, digest=None):
    while raw := source.readline(65537):
        if len(raw) > 65536 or not raw.endswith(b"\n"):
            raise ValueError("oversize or incomplete observation")
        if digest is not None:
            digest.update(raw)
        yield json.loads(raw, object_pairs_hook=unique_fields)


def natural(value):
    if type(value) is not int or not 0 <= value < 1 << 64:
        raise ValueError("expected a nonnegative integer observation")
    return value


def flag(value):
    if type(value) is not bool:
        raise ValueError("expected an explicit boolean observation")
    return value


def price(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{1,12}(?:\.[0-9]{1,18})?", value):
        raise ValueError("supply nonnegative price strings in dollars")
    return Decimal(value)


def name(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", value):
        raise ValueError("invalid redacted component name")
    return value


def local_bytes(path):
    """One pass over a settled, dedicated directory. Reject shared files."""
    totals = defaultdict(Counter)

    def visit(directory, group, depth):
        if depth > 64:
            raise ValueError("local directory exceeds depth limit")
        with os.scandir(directory) as entries:
            for entry in entries:
                if entry.is_symlink():
                    raise ValueError("unexpected symlink in local directory")
                key = group or (name(entry.name) if entry.is_dir() else "root_files")
                if entry.is_dir():
                    visit(entry.path, key, depth + 1)
                elif entry.is_file():
                    file = entry.stat()
                    if file.st_nlink != 1:
                        raise ValueError("shared local file requires independent block accounting")
                    totals[key].update(files=1, apparent_bytes=file.st_size, allocated_bytes=512 * file.st_blocks)
                    if len(totals) > 128:
                        raise ValueError("too many local components")

    visit(path, None, 0)
    return totals


def native_payload(series, failed_frame, sent, received, failed, retry):
    """Keep one pending write size across interleaved controls and read probes."""
    # A failed write may have sent only a prefix. A successful
    # retransmission must send the entire original frame.
    series["retry_mismatches"] += int(
        retry != (failed_frame is not None)
        or (retry and failed)
        or (failed_frame is not None and sent < failed_frame))
    series["peak_frame_bytes"] = max(series["peak_frame_bytes"], sent)
    if failed:
        return sent
    if received != NATIVE_ACK_BYTES:
        raise ValueError("incomplete native partition acknowledgement")
    series["smallest_frame_bytes"] = min(series.get("smallest_frame_bytes", sent), sent)
    return None


def otlp_payload(series, row, sent, received):
    """Compare protobuf bodies separately while charging the full HTTP exchange once."""
    body = natural(row.get("request_body_bytes"))
    response = natural(row.get("response_body_bytes"))
    if not 0 < body < sent or response >= received or response > 64 << 10:
        raise ValueError("invalid OTLP body sizes in payload observation")
    series.update(otlp_body_bytes=body, otlp_response_bytes=response)
    series["otlp_peak_body_bytes"] = max(series["otlp_peak_body_bytes"], body)


class Sender:
    """Join independent billing and useful-byte evidence to one ordered capture."""

    def __init__(self, fragment):
        self.digest = hashlib.sha256()
        self.rows = records(fragment, self.digest)
        self.count = 0

    def merge(self, witness):
        self.count += 1
        row = next(self.rows, None)
        if (set(witness) != {"kind", "sender_index", "billable_request", "billable_transfer_bytes", "useful_bytes"}
                or natural(witness["sender_index"]) != self.count or not isinstance(row, dict)
                or row.get("kind") != "wire" or natural(row.get("sender_index")) != self.count):
            raise ValueError("missing or mismatched sender observation")
        fields = {"kind", "sender_index", "operation", "phase", "component", "sent_bytes",
                  "received_bytes", "failed", "retry"}
        op = row.get("operation")
        if op in {"HTTP", "OTLP"} and not flag(row.get("failed")):
            fields.update(("request_body_bytes", "response_body_bytes"))
        if set(row) != fields or (row["phase"], row["component"], op) not in SENDER_OPERATIONS:
            raise ValueError("invalid sender fields or operation")
        if op == "HTTP" and not row["failed"] and (
                natural(row["request_body_bytes"]) or natural(row["response_body_bytes"])):
            raise ValueError("unexpected flush body")
        return {**witness, **row}

    def finish(self):
        if not self.count or next(self.rows, None) is not None:
            raise ValueError("incomplete independent sender evidence")
        return {"records": self.count, "sha256": self.digest.hexdigest()}


def fold(source, rates, rows, fragment=None):
    """Physical attempts include all retries. An object inventory is a separate snapshot."""
    if not natural(rows):
        raise ValueError("missing denominator")
    minimum = natural(rates["minimum_object_bytes"])
    unit = natural(rates["bytes_per_unit"])
    if unit == 0:
        raise ValueError("invalid rate unit")
    per_request = {op: price(value) / 1000 for op, value in rates["per_1000"].items()}
    transfer_price = price(rates["per_transfer_unit"])
    monthly = price(rates["per_storage_unit_month"])
    components = defaultdict(Counter)
    attempts = defaultdict(Counter)
    histograms = defaultdict(Counter)
    phases = defaultdict(Counter)
    requests = defaultdict(Decimal)
    end = None
    count = 0
    failed_frame = None
    sender = Sender(fragment) if fragment is not None else None
    for row in records(source):
        if end is not None:
            raise ValueError("data after observation trailer")
        if row["kind"] == "sender":
            if sender is None:
                raise ValueError("missing sender fragment")
            row = sender.merge(row)
        elif "sender_index" in row or (
                sender and row["kind"] == "wire" and row["phase"] in INGESTION_PHASES):
            raise ValueError("duplicate or unbound sender observation")
        kind = row["kind"]
        if kind == "end":
            end = row
            continue
        count += 1
        component = name(row["component"])
        if kind == "object":
            size = natural(row["bytes"])
            components[component].update(objects=1, physical_bytes=size, billed_bytes=max(size, minimum))
            if len(components) > 128:
                raise ValueError("too many physical components")
            continue
        phase = row["phase"]
        op = row["operation"]
        wire = op in {"NATIVE", "OTLP"} or (phase, component, op) == ("flush", "control", "HTTP")
        valid = (kind == "wire" and wire) or (kind == "s3" and op in S3_OPERATIONS)
        if phase not in PHASES or not valid:
            raise ValueError("unsupported physical operation or phase")
        bucket = f"{kind}/{phase}/{component}/{op}"
        if len(attempts) >= 1024 and bucket not in attempts:
            raise ValueError("too many physical series")
        sent, received, useful, billed = map(natural, (
            row["sent_bytes"], row["received_bytes"], row["useful_bytes"], row["billable_transfer_bytes"]))
        available = received if op == "GET" else sent + received
        if useful > available or billed > sent + received:
            raise ValueError("useful and billed bytes must be actual transfer subsets")
        failed = flag(row["failed"])
        retry = flag(row["retry"])
        charged = flag(row["billable_request"])
        if kind == "s3":
            if op not in per_request:
                raise ValueError(f"no explicit price for {op}")
            requests[phase] += per_request[op] * charged
        elif charged:
            raise ValueError("wire messages cannot be charged as S3 requests")
        # Keep successful payload traffic distinct from error bodies and
        # empty successes. Aggregated byte totals cannot establish this.
        counts = dict(
            attempts=1, failures=int(failed), retries=int(retry), billable_requests=int(charged),
            sent=sent, received=received, useful=useful, overfetch=received - useful if op == "GET" else 0,
            wire_successful_sent=sent if kind == "wire" and not failed and received else 0,
            billable_transfer_bytes=billed,
            successful_uploads=int(not failed and op in {"PUT", "MULTIPART_PART"} and sent > 0),
            useful_gets=int(not failed and op == "GET" and useful > 0),
            wire_exchanges=int(kind == "wire" and not failed and sent > 0 and received > 0))
        series = attempts[bucket]
        series.update(counts)
        phases[phase].update(counts)
        if bucket == "wire/ingest/payload/NATIVE":
            failed_frame = native_payload(series, failed_frame, sent, received, failed, retry)
        elif bucket == "wire/ingest/payload/OTLP" and not failed:
            otlp_payload(series, row, sent, received)
        for direction, size in (("sent", sent), ("received", received)):
            bound = 0 if size == 0 else 1 << (size - 1).bit_length()
            histograms[f"{bucket}/{direction}"][bound] += 1
    if (not end or not flag(end["complete"]) or natural(end["records"]) != count
            or not attempts or not components):
        raise ValueError("incomplete attempt log or settled object inventory")
    billed = sum(item["billed_bytes"] for item in components.values())
    storage_cost = Decimal(billed) * monthly / unit
    per_million = Decimal(1_000_000) / rows

    def totals(selected):
        if not selected:
            return None
        counts = Counter()
        cost = Decimal(0)
        for phase in selected:
            counts.update(phases[phase])
            cost += requests[phase]
        transfer = Decimal(counts["billable_transfer_bytes"]) * transfer_price / unit
        return {"counts": dict(counts), "usd_per_million_rows": {
            "requests": str(cost * per_million), "transfer": str(transfer * per_million),
        }}

    all_phases = totals(sorted(phases))
    cold = attempts.get("s3/cold_verify/payload/GET", Counter())
    return {
        "run": end["run"], "source_id": end["source_id"], "rows": rows,
        "scope_sha256": end["scope_sha256"], "arm": end["arm"], "receipt_sha256": end["receipt_sha256"],
        "cold_verification_gets": cold["useful_gets"], "rates": rates,
        **({"wire_capture": sender.finish()} if sender else {}),
        "inventory": dict(components), "physical_attempts": dict(attempts),
        "transfer_counts_by_byte_upper_bound": dict(histograms),
        "by_phase": {phase: totals([phase]) for phase in sorted(phases)},
        "ingestion": totals(sorted(INGESTION_PHASES.intersection(phases))),
        "all_phases": all_phases,
        "usd_per_million_rows": {
            **all_phases["usd_per_million_rows"],
            "settled_storage_per_month": str(storage_cost * per_million),
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("observations", type=Path)
    parser.add_argument("rates", type=Path)
    parser.add_argument("--local-data", type=Path)
    parser.add_argument("--wire-fragment", type=Path)
    args = parser.parse_args()
    pin = read_json(args.manifest)
    wire = args.wire_fragment.open("rb") if args.wire_fragment else nullcontext()
    with args.observations.open("rb") as source, wire as fragment:
        report = fold(source, read_json(args.rates), pin["reference"]["rows"], fragment)
    if report["source_id"] != pin["source_id"]:
        raise ValueError("observations are for a different source")
    if args.local_data is not None:
        report["settled_local"] = local_bytes(args.local_data)
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
