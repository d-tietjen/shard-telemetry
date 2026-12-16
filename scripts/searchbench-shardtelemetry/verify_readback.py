"""Compare a settled ShardTelemetry log reader with its SearchBench Parquet input.

Requires pyarrow==22.0.0 and blake3==1.0.8. Uses a fixed-size BLAKE3
multiset digest and exact row count. The digest preserves multiplicity and
ignores row order. It does not compare raw Arrow bytes or recover output rows.
"""

import argparse
from collections import deque
from concurrent.futures import ProcessPoolExecutor
from contextlib import closing, nullcontext
from functools import lru_cache
import http.client
import json
import multiprocessing
import os
from pathlib import Path
import struct
import time
from typing import NamedTuple
from urllib.parse import urlencode

from blake3 import blake3
import pyarrow as pa
import pyarrow.parquet as pq

from accounting import natural, read_json
from declared_readback import Coverage


SOURCE_COLUMNS = (
    "Timestamp", "TimestampTime", "TraceId", "SpanId", "TraceFlags",
    "SeverityNumber", "SeverityText", "Body", "ServiceName", "ResourceSchemaUrl",
    "ScopeSchemaUrl", "ScopeName", "ScopeVersion", "ResourceAttributes",
    "ScopeAttributes", "LogAttributes",
)
ARROW_TYPES = {
    "timestamp": pa.timestamp("ns", tz="UTC"),
    "observed_timestamp": pa.timestamp("ns", tz="UTC"),
    "trace_id": pa.string(),
    "span_id": pa.string(),
    "flags": pa.uint32(),
    "severity_number": pa.int32(),
    "severity_text": pa.string(),
    "message": pa.string(),
    "body_json": pa.string(),
    "resource_id": pa.string(),
    "scope_id": pa.string(),
    "resource_attributes_json": pa.string(),
    "scope_attributes_json": pa.string(),
    "attributes_json": pa.string(),
}
MODULUS = 1 << 512
ARROW_END = b"\xff\xff\xff\xff\x00\x00\x00\x00"
ARROW_READ_LIMIT = 16 * 1024 * 1024
ARROW_READ_MIB = (16, 32, 64)
ARROW_BATCH_IPC_LIMIT = 8 * 1024 * 1024
ARROW_SCHEMA = pa.schema(list(ARROW_TYPES.items()))
DECLARED_SCHEMA = ARROW_SCHEMA.append(pa.field("event_name", pa.string())).append(
    pa.field("dropped_attributes_count", pa.uint32())
)
ENCODE_ROW = json.JSONEncoder(separators=(",", ":"), ensure_ascii=False).encode
ROW_DOMAIN = b"searchbench/shardtelemetry/typed-log-row/v1\x00"
RESOURCE_DOMAIN = b"shard-telemetry/resource-context/v1"
SCOPE_DOMAIN = b"shard-telemetry/scope-context/v1"


class ConversionLimits(NamedTuple):
    batch_rows: int = 4096
    arrow_bytes: int = ARROW_READ_LIMIT


def conversion_limits(manifest, expected_rows, read_limit):
    if manifest is None:
        return ConversionLimits(arrow_bytes=read_limit)
    pin = read_json(manifest)
    rows, size = natural(pin.get("batch_rows")), natural(pin.get("arrow_bytes"))
    if (natural(pin.get("version")) != 1 or natural(pin["reference"]["rows"]) != expected_rows
            or not 1 <= rows <= 65536 or size not in (16 << 20, 32 << 20, 64 << 20)):
        raise ValueError("Invalid readback pin or Arrow allowance")
    return ConversionLimits(min(rows, ConversionLimits().batch_rows), size)


def conversion_batches(batch, limits, *, source=False):
    """Slice before to_pylist. A server batch can be wider than its source rows."""
    if limits.batch_rows <= 0 or limits.arrow_bytes <= 0:
        raise ValueError("Invalid conversion limits")
    offset = 0
    while offset < batch.num_rows:
        count = min(limits.batch_rows, batch.num_rows - offset)
        while True:
            part = batch.slice(offset, count)
            # Match the producer's map allowance before expanding pairs into tuples.
            pairs = 0
            if source:
                for name in SOURCE_COLUMNS[13:]:
                    column = part.column(part.schema.get_field_index(name))
                    if not pa.types.is_map(column.type):
                        raise ValueError(f"{name} must be a Parquet map")
                    pairs += column.offsets[-1].as_py() - column.offsets[0].as_py()
            if part.nbytes <= limits.arrow_bytes and pairs <= 262144:
                break
            if count == 1:
                raise ValueError("Readback single row exceeds the Arrow or map allowance")
            count //= 2
        yield part
        offset += count


def length_prefix(value):
    return struct.pack("<Q", len(value)) + value


def encode_attributes(attributes):
    # src/telemetry/model.rs encodes and sorts literal attributes by
    # their canonical bytes. The corpus has required UTF-8 keys and values.
    encoded = sorted(
        length_prefix(key.encode()) + b"\x00\x00\x00\x00\x01\x01"
        + length_prefix(value.encode())
        for key, value in attributes
    )
    return struct.pack("<Q", len(encoded)) + b"".join(map(length_prefix, encoded))


def context_id(domain, canonical):
    digest = blake3(domain + b"\x00" + length_prefix(canonical)).digest(length=16)
    # The v0.4.0 display implementation prints the little-endian u128 as hex.
    return digest[::-1].hex()


@lru_cache(maxsize=1024)
def resource_id(schema_url, attributes):
    # The adapter's Resource sets zero dropped attributes and no entity refs.
    canonical = (
        length_prefix(schema_url.encode()) + bytes(4) + encode_attributes(attributes) + bytes(8)
    )
    return context_id(RESOURCE_DOMAIN, canonical)


@lru_cache(maxsize=1024)
def scope_id(name, version, schema_url, attributes):
    canonical = (
        length_prefix(name.encode()) + length_prefix(version.encode())
        + length_prefix(schema_url.encode()) + bytes(4) + encode_attributes(attributes)
    )
    return context_id(SCOPE_DOMAIN, canonical)


@lru_cache(maxsize=1024)
def cached_map(serialized):
    # Analytics emits a JSON string containing an ordered list of typed values.
    entries = json.loads(serialized)
    if type(entries) is not list:
        raise ValueError("Expected an Arrow attribute list")
    pairs = []
    for entry in entries:
        key = entry["key"]
        index = entry["key_strindex"]
        value = entry["value"]
        if (
            type(key) is not str or type(index) is not int or index != 0
            or type(value) is not dict or set(value) != {"String"}
            or type(value["String"]) is not str
        ):
            raise ValueError("Expected a literal string attribute in Arrow")
        pairs.append((key, value["String"]))
    return tuple(sorted(pairs))


def typed_map(serialized):
    if len(serialized) > 4096:
        return cached_map.__wrapped__(serialized)
    return cached_map(serialized)


def batch_rows(batch, columns, timestamps):
    arrays = []
    for name in columns:
        index = batch.schema.get_field_index(name)
        if index < 0:
            raise ValueError(f"Missing or ambiguous column {name}")
        array = batch.column(index)
        if name in timestamps:
            array = array.cast(pa.int64())
        arrays.append(array.to_pylist())
    return zip(*arrays, strict=True)


def context(identity, *parts):
    # Repeated contexts are common. Avoid retaining large inputs in each worker.
    attributes = parts[-1]
    if (len(attributes) > 64 or sum(map(len, parts[:-1])) > 4096
            or sum(len(key) + len(value) for key, value in attributes) > 4096):
        return identity.__wrapped__(*parts)
    return identity(*parts)


def source_row(row, *, keep_log_order=False):
    (
        timestamp, observed_ms, trace, span, flags, severity_number, severity_text, body,
        service, resource_url, scope_url, scope_name, scope_version,
        resource_attrs, scope_attrs, log_attrs,
    ) = row
    resource = tuple(sorted(resource_attrs))
    scope = tuple(sorted(scope_attrs))
    service_values = [value for key, value in resource if key == "service.name"]
    if (service_values or service) and service_values != [service]:
        raise ValueError("Source ServiceName differs from the resource service.name attribute")
    return (
        timestamp, observed_ms * 1_000_000, trace or None, span or None,
        flags, severity_number, severity_text, body,
        context(resource_id, resource_url, resource),
        context(scope_id, scope_name, scope_version, scope_url, scope),
        resource, scope, tuple(log_attrs if keep_log_order else sorted(log_attrs)),
    )


def arrow_row(row, coverage=None):
    (
        timestamp, observed, trace, span, flags, severity_number, severity_text, message,
        body_json, resource, scope, resource_attrs, scope_attrs, log_attrs,
    ) = row if coverage is None else row[:-2]
    if coverage is None:
        if type(message) is not str or json.loads(body_json) != {"String": message}:
            raise ValueError("Arrow message differs from its typed string body")
        pairs = typed_map(log_attrs)
    else:
        pairs = coverage.decode(severity_text, severity_number, message, body_json, log_attrs, *row[-2:])
    return (
        timestamp, observed, trace, span, flags, severity_number, severity_text, message,
        resource, scope, typed_map(resource_attrs), typed_map(scope_attrs), pairs,
    )


class MultisetDigest:
    def __init__(self, declared_templates=False):
        self.coverage = Coverage() if declared_templates else None
        self.log_order_total = 0
        self.rows = 0
        self.total = 0
        self.min_timestamp = None
        self.max_timestamp = None

    @staticmethod
    def hash_row(row):
        canonical = ENCODE_ROW(row).encode()
        hashed = blake3(ROW_DOMAIN + canonical).digest(length=64)
        return int.from_bytes(hashed, "little")

    def add(self, row):
        if type(row[0]) is not int:
            raise ValueError("Expected an integer nanosecond timestamp")
        value = self.hash_row(row)
        if self.coverage is not None:
            # Preserve the pinned canonical digest on both sides. Also prove
            # the order of the original attributes after the argument prefix.
            self.log_order_total = (self.log_order_total + value) % MODULUS
            ordered = tuple(sorted(row[-1]))
            if ordered != row[-1]:
                value = self.hash_row((*row[:-1], ordered))
        self.total = (self.total + value) % MODULUS
        self.rows += 1
        timestamp = row[0]
        if self.min_timestamp is None or timestamp < self.min_timestamp:
            self.min_timestamp = timestamp
        if self.max_timestamp is None or timestamp > self.max_timestamp:
            self.max_timestamp = timestamp

    def result(self):
        return {
            "rows": self.rows,
            "multiset_digest": f"{self.total:0128x}",
            "min_timestamp_ns": self.min_timestamp,
            "max_timestamp_ns": self.max_timestamp,
        }

    def merge(self, other):
        if (self.coverage is None) != (other.coverage is None):
            raise ValueError("cannot merge different readback modes")
        if other.rows == 0:
            return
        if self.coverage is not None:
            self.coverage.merge(other.coverage)
            self.log_order_total = (self.log_order_total + other.log_order_total) % MODULUS
        self.rows += other.rows
        self.total = (self.total + other.total) % MODULUS
        if self.min_timestamp is None or other.min_timestamp < self.min_timestamp:
            self.min_timestamp = other.min_timestamp
        if self.max_timestamp is None or other.max_timestamp > self.max_timestamp:
            self.max_timestamp = other.max_timestamp


def add_source_rows(reference, parquet, row_groups=None, limits=ConversionLimits()):
    # Each spawned worker decodes one batch at a time on its own CPU.
    for batch in parquet.iter_batches(
        batch_size=limits.batch_rows, row_groups=row_groups,
        columns=SOURCE_COLUMNS, use_threads=row_groups is None
    ):
        for part in conversion_batches(batch, limits, source=True):
            for row in batch_rows(part, SOURCE_COLUMNS, ("Timestamp", "TimestampTime")):
                reference.add(source_row(row, keep_log_order=reference.coverage is not None))
            del part, row
        del batch


def partition_source_groups(files, workers):
    group_count = sum(groups for _, groups in files)
    if group_count == 0:
        return []
    workers = min(workers, group_count)
    groups_per_worker, extra = divmod(group_count, workers)
    remaining_files = iter((path, groups) for path, groups in files if groups)
    path, groups = next(remaining_files)
    offset = 0
    partitions = []
    for worker in range(workers):
        remaining = groups_per_worker + (worker < extra)
        ranges = []
        while remaining:
            take = min(remaining, groups - offset)
            ranges.append((path, offset, offset + take))
            remaining -= take
            offset += take
            if offset == groups:
                path, groups = next(remaining_files, (None, 0))
                offset = 0
        partitions.append(ranges)
    return partitions


def digest_source_groups(ranges, declared_templates=False, limits=ConversionLimits()):
    reference = MultisetDigest(declared_templates)
    for path, start, end in ranges:
        with pq.ParquetFile(path) as parquet:
            add_source_rows(reference, parquet, range(start, end), limits)
    return reference


def parquet_reference(files, workers, expected_rows, declared_templates=False, limits=ConversionLimits()):
    reference = MultisetDigest(declared_templates)
    metadata_rows = 0
    row_group_files = []
    for path in files:
        with pq.ParquetFile(path) as parquet:
            schema = parquet.schema_arrow
            if not all(schema.get_field_index(name) >= 0 for name in SOURCE_COLUMNS):
                raise ValueError("Missing or ambiguous SearchBench source columns")
            if schema.field("Timestamp").type != pa.timestamp("ns", tz="UTC") or (
                schema.field("TimestampTime").type != pa.timestamp("ms", tz="UTC")
            ):
                raise ValueError("Unexpected SearchBench Parquet timestamp types")
            metadata_rows += parquet.metadata.num_rows
            row_group_files.append((path, parquet.num_row_groups))

    if metadata_rows != expected_rows:
        raise ValueError(f"Expected {expected_rows} source rows, Parquet declares {metadata_rows}")
    partitions = partition_source_groups(row_group_files, workers)
    if len(partitions) <= 1:
        for path in files:
            with pq.ParquetFile(path) as parquet:
                add_source_rows(reference, parquet, limits=limits)
    else:
        with ProcessPoolExecutor(max_workers=len(partitions), mp_context=multiprocessing.get_context("spawn")) as pool:
            for partial in pool.map(digest_source_groups, partitions, [declared_templates] * len(partitions),
                                    [limits] * len(partitions)):
                reference.merge(partial)
    if reference.rows != metadata_rows:
        raise ValueError(
            f"Parquet cardinality mismatch: streamed={reference.rows}, metadata={metadata_rows}, expected={expected_rows}"
        )
    return reference


def windows(reference, width):
    if width <= 0:
        raise ValueError("Window width must be positive")
    if reference.rows == 0:
        yield {}
        return
    # Include both tails so unexpected timestamps outside the Parquet range also count.
    start = {}
    boundary = reference.min_timestamp + width
    while boundary <= reference.max_timestamp:
        yield {**start, "end_ns": boundary}
        start = {"start_ns": boundary}
        boundary += width
    yield start


class ArrowBody:
    """Track the IPC terminator while PyArrow requests bounded reads."""

    def __init__(self, response, read_limit=ARROW_READ_LIMIT):
        if read_limit not in (mib * 1024 * 1024 for mib in ARROW_READ_MIB):
            raise ValueError("Unsupported Arrow read limit")
        self.response = response
        self.read_limit = read_limit
        self.peak_read = 0
        self.tail = b""
        self.closed = False

    def read(self, size=-1):
        if not 0 <= size <= self.read_limit:
            raise ValueError(f"Arrow read limit exceeded by request for {size} bytes")
        self.peak_read = max(size, self.peak_read)
        if size <= ARROW_READ_LIMIT:
            data = self.response.read(size)
        else:
            # Arrow needs a contiguous body. Fill it in place without joining
            # Python byte strings or asking the socket for a larger read.
            data = pa.allocate_buffer(size)
            view = memoryview(data).cast("B")
            offset = 0
            while offset < size:
                count = self.response.readinto(view[offset:offset + ARROW_READ_LIMIT])
                if not count:
                    raise ValueError(f"Truncated Arrow body after {offset} of {size} bytes")
                offset += count
        self.tail = (self.tail + bytes(data[-len(ARROW_END):]))[-len(ARROW_END):]
        return data

    def close(self):
        self.closed = True


def add_arrow_rows(batch, observed, limits=ConversionLimits()):
    # Limit expansion into Python objects even when a server emits larger batches.
    columns = DECLARED_SCHEMA.names if observed.coverage is not None else ARROW_TYPES
    for part in conversion_batches(batch, limits):
        for row in batch_rows(part, columns, ("timestamp", "observed_timestamp")):
            observed.add(arrow_row(row, observed.coverage))


def digest_arrow_batch(serialized, declared_templates=False, limits=ConversionLimits()):
    observed = MultisetDigest(declared_templates)
    schema = DECLARED_SCHEMA if declared_templates else ARROW_SCHEMA
    batch = pa.ipc.read_record_batch(pa.BufferReader(serialized), schema)
    add_arrow_rows(batch, observed, limits)
    return observed


def scan_arrow(window, observed, idle_timeout, pool=None, workers=1, read_limit=ARROW_READ_LIMIT, limits=None):
    if limits is None:
        limits = ConversionLimits(arrow_bytes=read_limit)
    declared_templates = observed.coverage is not None
    schema = DECLARED_SCHEMA if declared_templates else ARROW_SCHEMA
    parameters = {"relation": "logs", "wire": "arrow", "columns": ",".join(schema.names)}
    path = "/shardtelemetry/api/v1/clickhouse/scan?" + urlencode({**parameters, **window})
    host = os.environ.get("ST_HTTP_HOST", "127.0.0.1")
    port = int(os.environ.get("ST_HTTP_PORT", "32100"))
    headers = {
        "Authorization": f"Bearer {os.environ['ST_TOKEN']}",
        "X-Scope-OrgID": os.environ.get("ST_TENANT", "benchmark"),
    }
    with closing(http.client.HTTPConnection(host, port, timeout=idle_timeout)) as connection:
        connection.request("GET", path, headers=headers)
        with closing(connection.getresponse()) as response:
            if response.status != 200:
                raise RuntimeError(f"Arrow readback {window} gave HTTP {response.status}")
            if (
                response.getheader("Content-Type") != "application/vnd.apache.arrow.stream"
                or response.getheader("x-shardtelemetry-schema-version") != "1"
                or response.getheader("x-shardtelemetry-relation") != "logs"
            ):
                raise ValueError("Unexpected Arrow readback content type or schema contract")
            body = ArrowBody(response, read_limit)
            pending = deque()
            with pa.ipc.open_stream(body) as reader:
                if reader.schema.names != schema.names or reader.schema.types != schema.types:
                    raise ValueError(f"Arrow readback schema mismatch: {reader.schema}")
                for batch in reader:
                    if pool is None or batch.nbytes > ARROW_BATCH_IPC_LIMIT:
                        add_arrow_rows(batch, observed, limits)
                    else:
                        if len(pending) == workers:
                            observed.merge(pending.popleft().result())
                        serialized = batch.serialize()
                        if serialized.size > ARROW_BATCH_IPC_LIMIT:
                            add_arrow_rows(batch, observed, limits)
                        else:
                            pending.append(pool.submit(digest_arrow_batch, serialized.to_pybytes(),
                                                       declared_templates, limits))
                        del serialized
                    del batch  # Release the previous body before requesting the next one.
            if body.tail != ARROW_END:
                raise ValueError(f"Arrow readback {window} has no explicit IPC end marker")
            if response.read(1):
                raise ValueError(f"Arrow readback {window} has trailing bytes")
            if response.length not in (None, 0):
                raise ValueError(f"Arrow readback {window} has an incomplete HTTP body")
            for result in pending:
                observed.merge(result.result())
            return body.peak_read


def merge_window(total, current, window):
    # An order-independent sum cannot detect windows served in the wrong order.
    if current.rows and (
        ("start_ns" in window and current.min_timestamp < window["start_ns"])
        or ("end_ns" in window and current.max_timestamp >= window["end_ns"])
    ):
        raise ValueError(f"Reader returned timestamps outside {window}")
    total.merge(current)


def positive_integer(value):
    parsed = int(value)
    if parsed <= 0:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return parsed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("corpus", type=Path, help="Parquet file or directory of part_*.parquet files")
    parser.add_argument("--expected-rows", type=positive_integer, required=True, help="scored input row count")
    parser.add_argument("--manifest", type=Path, help="apply the loader pin's row and byte limits to conversion")
    parser.add_argument("--declared-templates", action="store_true",
                        help="check the registered logger forms, fallback rows and original attribute order")
    parser.add_argument("--source-workers", type=int, choices=range(1, 9), default=1,
                        help="process budget for Parquet verification (default: 1)")
    parser.add_argument("--arrow-workers", type=int, choices=range(1, 5), default=1,
                        help="parallel row checks on a single Arrow stream (default: 1)")
    parser.add_argument("--arrow-read-mib", type=int, choices=ARROW_READ_MIB, default=16,
                        help="maximum single PyArrow read in MiB (default: 16)")
    parser.add_argument("--window-ns", type=positive_integer, default=200_000_000,
                        help="Arrow query window in nanoseconds (default: 200 ms)")
    parser.add_argument("--idle-timeout", type=positive_integer, default=600, help="socket idle timeout in seconds")
    args = parser.parse_args()
    files = sorted(args.corpus.glob("part_*.parquet")) if args.corpus.is_dir() else [args.corpus]
    if not files:
        parser.error("No part_*.parquet files")

    source_started = time.monotonic()
    read_limit = args.arrow_read_mib * 1024 * 1024
    limits = conversion_limits(args.manifest, args.expected_rows, read_limit)
    reference = parquet_reference(files, args.source_workers, args.expected_rows, args.declared_templates, limits)
    source_elapsed = time.monotonic() - source_started

    observed = MultisetDigest(args.declared_templates)
    window_count = 0
    peak_read = 0
    arrow_started = time.monotonic()
    cpu_started = os.times()
    worker_pool = nullcontext()
    if args.arrow_workers > 1:
        worker_pool = ProcessPoolExecutor(
            max_workers=args.arrow_workers, mp_context=multiprocessing.get_context("spawn")
        )
    with worker_pool as pool:
        for window in windows(reference, args.window_ns):
            current = MultisetDigest(args.declared_templates)
            peak = scan_arrow(window, current, args.idle_timeout, pool, args.arrow_workers, read_limit, limits)
            peak_read = max(peak_read, peak)
            merge_window(observed, current, window)
            window_count += 1
    arrow_elapsed = time.monotonic() - arrow_started
    # The POSIX child times include exited workers once the pool has joined.
    cpu_finished = os.times()
    expected = reference.result()
    actual = observed.result()
    report = {
        "method": "sum of domain-separated BLAKE3-512 row hashes modulo 2^512 plus exact row count",
        "row_order": "ignored",
        "context_proof": "v0.4.0 BLAKE3-128 resource and scope IDs derived from Parquet fields",
        "arrow_columns": DECLARED_SCHEMA.names if args.declared_templates else list(ARROW_TYPES),
        "window_ns": args.window_ns,
        "arrow_streams": window_count,
        "arrow_client_cpu_seconds": (
            sum(cpu_finished[:4]) - sum(cpu_started[:4]) if os.name == "posix" else None
        ),
        "conversion_limits": limits._asdict(),
        "arrow_read_limit_bytes": read_limit,
        "arrow_peak_read_bytes": peak_read,
        "source_reference_elapsed_seconds": source_elapsed,
        "arrow_readback_elapsed_seconds": arrow_elapsed,
        "reference": expected,
        "observed": actual,
        "match": actual == expected,
    }
    if args.declared_templates:
        report["template_input"] = observed.coverage.result()
        report["source_attribute_order_digest"] = f"{reference.log_order_total:0128x}"
        report["reader_attribute_order_digest"] = f"{observed.log_order_total:0128x}"
        report["match"] &= reference.log_order_total == observed.log_order_total
    print(json.dumps(report, sort_keys=True), flush=True)
    if not report["match"]:
        raise SystemExit("Typed Arrow readback differs from Parquet")


if __name__ == "__main__":
    main()
