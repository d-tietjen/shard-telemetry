"""Fold bounded, redacted provider observations without opening a bucket."""
import argparse
from collections import Counter, defaultdict
from contextlib import nullcontext
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re

from inventory import local_bytes, version_rows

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
CAPTURE_PHASES = INGESTION_PHASES | {"active_reads"}
S3_OPERATIONS = {
    "GET", "HEAD", "PUT", "POST", "COPY", "LIST", "DELETE",
    "MULTIPART_START", "MULTIPART_PART", "MULTIPART_COMPLETE", "MULTIPART_ABORT",
}
SENDER_OPERATIONS = {
    ("startup", "authentication", "NATIVE"), ("startup", "describe", "NATIVE"),
    ("ingest", "authentication", "NATIVE"), ("ingest", "negotiation", "NATIVE"),
    ("ingest", "payload", "NATIVE"), ("ingest", "payload", "OTLP"),
    ("active_reads", "authentication", "NATIVE"), ("active_reads", "payload", "NATIVE"),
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


def records(source, digest=None, limit=65536):
    while raw := source.readline(limit + 1):
        if len(raw) > limit or not raw.endswith(b"\n"):
            raise ValueError("oversize or incomplete observation")
        if digest is not None:
            digest.update(raw)
        yield json.loads(raw, object_pairs_hook=unique_fields)


def natural(value):
    if type(value) is not int or not 0 <= value < 1 << 64:
        raise ValueError("expected a nonnegative integer observation")
    return value


def byte_upper_bound(size):
    return 0 if size == 0 else 1 << (size - 1).bit_length()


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
        self.reads = Counter()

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
        if row["phase"] == "active_reads":
            self.reads.update(records=1, sent_bytes=natural(row["sent_bytes"]),
                              received_bytes=natural(row["received_bytes"]))
        if op == "HTTP" and not row["failed"] and (
                natural(row["request_body_bytes"]) or natural(row["response_body_bytes"])):
            raise ValueError("unexpected flush body")
        return {**witness, **row}

    def finish(self):
        if not self.count or next(self.rows, None) is not None:
            raise ValueError("incomplete independent sender evidence")
        return {"records": self.count, "sha256": self.digest.hexdigest(),
                **({"active_reads": dict(self.reads)} if self.reads else {})}


def fold(source, rates, rows, fragment=None, versions=None):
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

    def add_object(component, size):
        item = components[component]
        item.update(objects=1, physical_bytes=size, billed_bytes=max(size, minimum))
        if len(components) > 128:
            raise ValueError("too many physical components")
        return item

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
                sender and row["kind"] == "wire" and row["phase"] in CAPTURE_PHASES):
            raise ValueError("duplicate or unbound sender observation")
        kind = row["kind"]
        if kind == "end":
            end = row
            continue
        count += 1
        if kind in {"s3_client", "s3_client_end"}:
            raise ValueError("S3 client diagnostics cannot establish physical transfers")
        component = name(row["component"])
        if kind == "object":
            if versions is not None:
                raise ValueError("use one settled inventory source")
            add_object(component, natural(row["bytes"]))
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
            bound = byte_upper_bound(size)
            histograms[f"{bucket}/{direction}"][bound] += 1
    if not end or not flag(end["complete"]) or natural(end["records"]) != count or not attempts:
        raise ValueError("incomplete attempt log or settled object inventory")
    coverage = {}
    if versions is not None:
        digest = hashlib.sha256()
        pages = records(versions, digest, limit=4 * MIB)
        objects = version_rows(pages, end["scope_sha256"], rates.get("storage_class"), coverage)
        for component, size, current in objects:
            item = add_object(component, natural(size))
            item.update(current_bytes=size if current else 0, noncurrent_bytes=0 if current else size,
                        current_objects=int(current), noncurrent_objects=int(not current))
        coverage["sha256"] = digest.hexdigest()
        coverage["classification_complete"] = bool(components) and "unknown" not in components
        coverage["pricing_complete"] = not (coverage["delete_markers"] or coverage["unpriced_versions"])
        for field in ("physical_bytes", "current_bytes", "noncurrent_bytes"):
            coverage[field] = sum(item[field] for item in components.values())
    if not components and not coverage:
        raise ValueError("missing settled object inventory")
    per_million = Decimal(1_000_000) / rows
    storage_cost = None
    if not coverage or coverage["pricing_complete"]:
        billed = sum(item["billed_bytes"] for item in components.values())
        storage_cost = str(Decimal(billed) * monthly / unit * per_million)
    else:
        for item in components.values():
            item["billed_bytes"] = None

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
        **({"inventory_coverage": coverage} if coverage else {}),
        "inventory": dict(components), "physical_attempts": dict(attempts),
        "transfer_counts_by_byte_upper_bound": dict(histograms),
        "by_phase": {phase: totals([phase]) for phase in sorted(phases)},
        "ingestion": totals(sorted(INGESTION_PHASES.intersection(phases))),
        "all_phases": all_phases,
        "usd_per_million_rows": {
            **all_phases["usd_per_million_rows"],
            "settled_storage_per_month": storage_cost,
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("observations", type=Path)
    parser.add_argument("rates", type=Path)
    parser.add_argument("--local-data", type=Path)
    parser.add_argument("--s3-versions", type=Path)
    parser.add_argument("--wire-fragment", type=Path)
    args = parser.parse_args()

    def optional(path):
        return path.open("rb") if path else nullcontext()

    try:
        pin = read_json(args.manifest)
        with (args.observations.open("rb") as source, optional(args.wire_fragment) as fragment,
              optional(args.s3_versions) as versions):
            report = fold(source, read_json(args.rates), pin["reference"]["rows"], fragment, versions)
    except OSError:
        parser.error("could not read the observation inputs")
    if report["source_id"] != pin["source_id"]:
        raise ValueError("observations are for a different source")
    if args.local_data is not None:
        files = local_bytes(args.local_data)
        report["settled_local"] = files
        report["local_coverage"] = {
            **{k: sum(c[k] for c in files.values()) for k in ("files", "apparent_bytes", "allocated_bytes")},
            "classification_complete": bool(files) and "unknown" not in files,
        }
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
