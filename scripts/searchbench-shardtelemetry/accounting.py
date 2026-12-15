"""Fold bounded, redacted provider observations without opening a bucket."""
import argparse
from collections import Counter, defaultdict
from decimal import Decimal
import json
import os
from pathlib import Path
import re

MIB = 1 << 20
PHASES = {
    "startup", "schema", "ingest", "index", "flush", "recovery", "maintenance",
    "cold_verify", "active_reads", "query_cold", "query_warm", "inventory",
}
S3_OPERATIONS = {
    "GET", "HEAD", "PUT", "POST", "COPY", "LIST", "DELETE",
    "MULTIPART_START", "MULTIPART_PART", "MULTIPART_COMPLETE", "MULTIPART_ABORT",
}


def read_json(path):
    with Path(path).open("rb") as f:
        data = f.read(MIB + 1)
    if len(data) > MIB:
        raise ValueError("oversize input document")
    return json.loads(data)


def records(source):
    while raw := source.readline(65537):
        if len(raw) > 65536 or not raw.endswith(b"\n"):
            raise ValueError("oversize or incomplete observation")
        yield json.loads(raw)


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


def fold(source, rates, rows):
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
    request_cost = Decimal(0)
    transfer_bytes = 0
    cold_gets = 0
    end = None
    count = 0
    for row in records(source):
        if end is not None:
            raise ValueError("data after observation trailer")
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
        valid = (kind == "wire" and op in {"NATIVE", "OTLP"}) or (kind == "s3" and op in S3_OPERATIONS)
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
            request_cost += per_request[op] * charged
            if phase == "cold_verify" and op == "GET" and not failed and received > 0:
                cold_gets += 1
        elif charged:
            raise ValueError("wire messages cannot be charged as S3 requests")
        transfer_bytes += billed
        attempts[bucket].update(
            attempts=1, failures=int(failed), retries=int(retry), billable_requests=int(charged),
            sent=sent, received=received, useful=useful, overfetch=received - useful if op == "GET" else 0,
            billable_transfer_bytes=billed)
        for direction, size in (("sent", sent), ("received", received)):
            bound = 0 if size == 0 else 1 << (size - 1).bit_length()
            histograms[f"{bucket}/{direction}"][bound] += 1
    if (not end or not flag(end["complete"]) or natural(end["records"]) != count
            or not attempts or not components):
        raise ValueError("incomplete attempt log or settled object inventory")
    transfer_cost = Decimal(transfer_bytes) * transfer_price / unit
    billed = sum(item["billed_bytes"] for item in components.values())
    storage_cost = Decimal(billed) * monthly / unit
    per_million = Decimal(1_000_000) / rows
    return {
        "run": end["run"], "source_id": end["source_id"], "rows": rows,
        "cold_verification_gets": cold_gets, "rates": rates,
        "inventory": dict(components), "physical_attempts": dict(attempts),
        "transfer_counts_by_byte_upper_bound": dict(histograms),
        "usd_per_million_rows": {
            "requests": str(request_cost * per_million),
            "transfer": str(transfer_cost * per_million),
            "settled_storage_per_month": str(storage_cost * per_million),
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("observations", type=Path)
    parser.add_argument("rates", type=Path)
    parser.add_argument("--local-data", type=Path)
    args = parser.parse_args()
    pin = read_json(args.manifest)
    with args.observations.open("rb") as source:
        report = fold(source, read_json(args.rates), pin["reference"]["rows"])
    if report["source_id"] != pin["source_id"]:
        raise ValueError("observations are for a different source")
    if args.local_data is not None:
        report["settled_local"] = local_bytes(args.local_data)
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
