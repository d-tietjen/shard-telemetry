#!/usr/bin/env python3
"""SearchBench adapter for ShardTelemetry's analytical scan endpoint."""

from __future__ import annotations

from bisect import bisect_left
from collections.abc import Iterable
import datetime as dt
import http.client
from itertools import islice, pairwise
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing
from pathlib import Path
from typing import BinaryIO
from urllib.parse import urlencode

import pyarrow as pa
import pyarrow.parquet as pq
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import (
    ExportLogsServiceRequest,
    ExportLogsServiceResponse,
)
from opentelemetry.proto.common.v1.common_pb2 import AnyValue, InstrumentationScope, KeyValue
from opentelemetry.proto.logs.v1.logs_pb2 import ResourceLogs, ScopeLogs
from opentelemetry.proto.resource.v1.resource_pb2 import Resource

import otlp_wire


HOST = os.environ.get("ST_HTTP_HOST", "127.0.0.1")
PORT = int(os.environ.get("ST_HTTP_PORT", "32100"))
OTLP_PORT = int(os.environ.get("ST_OTLP_PORT", "34318"))
TENANT = os.environ.get("ST_TENANT", "benchmark")
TOKEN = os.environ.get("ST_TOKEN", "shard-telemetry-searchbench-token")
QUERY_FILE = Path(os.environ["ST_QUERY_FILE"])
S3_DATASET_ROWS = {"otel_logs_100k": 100_000, "otel_logs_100m": 100_000_000, "otel_logs_1b": 1_000_000_000}

MAX_BATCH_ROWS = 65_536
MAX_BATCH_BYTES = 16 * 1024 * 1024
MAX_RECEIPT_BYTES = 64 * 1024
# Two significant decimal digits from 10 us through 990 s, plus overflow.
ACCEPTANCE_NS = tuple(level * 10**exp for exp in range(3, 11) for level in range(10, 100))


def kv(key: str, value: str) -> KeyValue:
    return KeyValue(key=key, value=AnyValue(string_value=value))


def attribute_values(array: pa.Array) -> Iterable[str | None]:
    """Decode each distinct string once per batch while reading Arrow map entries."""
    if not len(array) or array.null_count or not pa.types.is_string(array.type):
        return array.to_pylist()
    encoded = array.dictionary_encode()
    indices = encoded.indices
    if indices.type != pa.int32():
        return array.to_pylist()
    # The non-null index buffer is native int32. Keep the slice offset when
    # iterating it directly, without building a second list of Python integers.
    ids = memoryview(indices.buffers()[1]).cast("i")
    values = encoded.dictionary.to_pylist()
    return map(values.__getitem__, ids[indices.offset:indices.offset + len(indices)])


def attribute_rows(array: pa.MapArray) -> list[tuple]:
    """Decode only this slice. Keep duplicate field names and original pair order."""
    offsets = array.offsets.to_pylist()
    start = offsets[0]
    length = offsets[-1] - start
    keys = attribute_values(array.keys.slice(start, length))
    values = attribute_values(array.items.slice(start, length))
    pairs = zip(keys, values, strict=True)
    return [tuple(islice(pairs, hi - lo)) for lo, hi in pairwise(offsets)]


def columns(table: pa.Table | pa.RecordBatch) -> dict[str, list]:
    result = {}
    for name in table.column_names:
        array = table[name]
        if name in ("Timestamp", "TimestampTime"):
            array = array.cast(pa.int64())
        if isinstance(array, pa.MapArray) and not array.null_count:
            result[name] = attribute_rows(array)
        else:
            result[name] = array.to_pylist()
    return result


def attribute_pairs(items) -> tuple[tuple[str, str], ...]:
    if isinstance(items, dict):
        items = items.items()
    return tuple(items or ())


def string_map(items) -> list[KeyValue]:
    return [kv(key, value) for key, value in items]


def load_byte_limits() -> tuple[int, int]:
    """Bound decoded input independently of the server's smaller OTLP allowance."""
    arrow_mib = os.environ.get("ST_LOAD_ARROW_MIB")
    if arrow_mib is not None and arrow_mib not in ("16", "32", "64"):
        raise ValueError("ST_LOAD_ARROW_MIB must be 16, 32, or 64")
    wire = os.environ.get("ST_LOAD_MAX_REQUEST_BYTES")
    if wire is not None and (not wire.isdecimal() or not 1 <= int(wire) <= MAX_BATCH_BYTES):
        raise ValueError(f"ST_LOAD_MAX_REQUEST_BYTES must be between 1 and {MAX_BATCH_BYTES}")
    arrow_bytes = MAX_BATCH_BYTES if arrow_mib is None else int(arrow_mib) << 20
    return arrow_bytes, MAX_BATCH_BYTES if wire is None else int(wire)


def make_otlp(table: pa.Table | pa.RecordBatch) -> bytes:
    arrow_bytes, request_bytes = load_byte_limits()
    if table.num_rows > MAX_BATCH_ROWS or table.nbytes > arrow_bytes:
        raise ValueError(
            f"Arrow batch exceeds {MAX_BATCH_ROWS:,} rows or {arrow_bytes:,} bytes. Reduce ST_LOAD_BATCH_ROWS."
        )
    data = columns(table)
    request = ExportLogsServiceRequest()
    resources: dict[tuple, tuple[ResourceLogs, dict[tuple, ScopeLogs]]] = {}
    for index in range(table.num_rows):
        service = data["ServiceName"][index] or ""
        resource_attrs = attribute_pairs(data["ResourceAttributes"][index])
        service_values = [value for key, value in resource_attrs if key == "service.name"]
        if (service_values or service) and service_values != [service]:
            raise ValueError("ServiceName differs from the resource service.name attribute")

        resource_url = data["ResourceSchemaUrl"][index] or ""
        resource_key = (resource_url, resource_attrs)
        if resource_key not in resources:
            resources[resource_key] = (
                request.resource_logs.add(
                    resource=Resource(attributes=string_map(resource_attrs)), schema_url=resource_url
                ),
                {},
            )
        resource, scopes = resources[resource_key]

        scope_name = data["ScopeName"][index] or ""
        scope_version = data["ScopeVersion"][index] or ""
        scope_url = data["ScopeSchemaUrl"][index] or ""
        scope_attrs = attribute_pairs(data["ScopeAttributes"][index])
        scope_key = (scope_name, scope_version, scope_url, scope_attrs)
        if scope_key not in scopes:
            scopes[scope_key] = resource.scope_logs.add(
                scope=InstrumentationScope(
                    name=scope_name, version=scope_version, attributes=string_map(scope_attrs)
                ),
                schema_url=scope_url,
            )
        trace_id = data["TraceId"][index] or ""
        span_id = data["SpanId"][index] or ""
        record = scopes[scope_key].log_records.add(
            time_unix_nano=int(data["Timestamp"][index]),
            # The corpus has a second, millisecond-resolution timestamp.
            observed_time_unix_nano=int(data["TimestampTime"][index]) * 1_000_000,
            severity_number=int(data["SeverityNumber"][index] or 0),
            severity_text=data["SeverityText"][index] or "",
            trace_id=bytes.fromhex(trace_id) if trace_id else b"",
            span_id=bytes.fromhex(span_id) if span_id else b"",
            flags=int(data["TraceFlags"][index] or 0),
        )
        record.body.string_value = data["Body"][index] or ""
        for key, value in attribute_pairs(data["LogAttributes"][index]):
            item = record.attributes.add(key=key)
            if value is None:
                # Preserve an explicitly present AnyValue with no selected field.
                item.value.SetInParent()
            else:
                item.value.string_value = value
    payload = request.SerializeToString()
    if len(payload) > request_bytes:
        raise ValueError(
            f"OTLP request of {len(payload):,} bytes exceeds {request_bytes:,} bytes. Reduce ST_LOAD_BATCH_ROWS."
        )
    return payload


def request_headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {TOKEN}", "X-Scope-OrgID": TENANT}


def send_batch(batch: pa.RecordBatch, wire=None) -> int:
    payload = make_otlp(batch)
    with otlp_wire.post(HOST, OTLP_PORT, 180, wire, len(payload)) as connection:
        connection.request(
            "POST",
            "/v1/logs",
            body=payload,
            headers={**request_headers(), "Content-Type": "application/x-protobuf"},
        )
        response = connection.getresponse()
        if response.status != 200:
            if wire is not None:
                raise RuntimeError(f"OTLP load failed: HTTP {response.status}")
            raise RuntimeError(f"OTLP load failed: HTTP {response.status}: {response.read(1024)!r}")
        body = response.read(MAX_RECEIPT_BYTES + 1)
        if wire is not None:
            connection.response_body_bytes = len(body)
        if len(body) > MAX_RECEIPT_BYTES:
            raise RuntimeError("OTLP acceptance response exceeds 64 KiB")
        if response.length not in (None, 0):
            raise RuntimeError("Incomplete OTLP acceptance response")
        receipt = ExportLogsServiceResponse.FromString(body)
        partial = receipt.partial_success
        if partial.rejected_log_records:
            if wire is not None:
                raise RuntimeError(f"OTLP rejected {partial.rejected_log_records} rows")
            raise RuntimeError(f"OTLP rejected {partial.rejected_log_records} rows: {partial.error_message}")
        if partial.error_message:
            print("OTLP warning" if wire else f"OTLP warning: {partial.error_message}", file=sys.stderr)
    return batch.num_rows


def flush_store(wire=None) -> None:
    timeout = int(os.environ.get("ST_FLUSH_TIMEOUT_SECONDS", "600")) + 5
    with otlp_wire.post(HOST, PORT, timeout, wire) as connection:
        connection.request("POST", "/flush", headers=request_headers())
        response = connection.getresponse()
        if response.status != 204:
            if wire is not None:
                raise RuntimeError(f"Store flush failed: HTTP {response.status}")
            raise RuntimeError(f"Store flush failed: HTTP {response.status}: {response.read(1024)!r}")


def timed_send(batch: pa.RecordBatch, wire=None) -> tuple[int, int]:
    started = time.perf_counter_ns()
    accepted = send_batch(batch) if wire is None else send_batch(batch, wire)
    return accepted, time.perf_counter_ns() - started


class AcceptanceTimes:
    """Accumulate completed requests on the submitting thread, independent of corpus size."""

    def __init__(self):
        self.rows = 0
        self.buckets = [0] * (len(ACCEPTANCE_NS) + 1)
        self.maximum_ns = 0

    def record(self, accepted: int, elapsed_ns: int) -> None:
        self.rows += accepted
        self.buckets[bisect_left(ACCEPTANCE_NS, elapsed_ns)] += 1
        self.maximum_ns = max(self.maximum_ns, elapsed_ns)

    def percentile_upper_ns(self, percent: int) -> int:
        remaining = (sum(self.buckets) * percent + 99) // 100
        for bound, count in zip(ACCEPTANCE_NS, self.buckets):
            remaining -= count
            if remaining <= 0:
                return min(bound, self.maximum_ns)
        return self.maximum_ns


def load(data_dir: str) -> None:
    inputs = sorted(Path(data_dir).glob("part_*.parquet"))
    if not inputs:
        raise SystemExit(f"no parquet input in {data_dir}")
    s3 = bool(os.environ.get("ST_S3_BUCKET"))
    worker_count = int(os.environ.get("ST_LOAD_WORKERS", "4" if s3 else "16"))
    batch_rows = int(os.environ.get("ST_LOAD_BATCH_ROWS", "4096" if s3 else "8192"))
    max_workers = 4 if s3 else 16
    if not 1 <= worker_count <= max_workers:
        raise SystemExit(f"ST_LOAD_WORKERS must be between 1 and {max_workers}")
    if not 1 <= batch_rows <= MAX_BATCH_ROWS:
        raise SystemExit(f"ST_LOAD_BATCH_ROWS must be between 1 and {MAX_BATCH_ROWS}")
    try:
        arrow_bytes, request_bytes = load_byte_limits()
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc
    source_rows = sum(pq.read_metadata(path).num_rows for path in inputs)
    if source_rows == 0:
        raise SystemExit("empty Parquet corpus")
    if s3:
        dataset = os.environ.get("SEARCHBENCH_DATASET", "")
        expected = S3_DATASET_ROWS.get(dataset)
        if expected is None or source_rows != expected:
            raise SystemExit(f"{dataset or 'unnamed dataset'} has {source_rows} rows, expected {expected}")
    with otlp_wire.recording(HOST, worker_count, inputs) as wire:
        send_inputs(inputs, source_rows, s3, worker_count, batch_rows, arrow_bytes, request_bytes, wire)


def send_inputs(inputs, source_rows, s3, worker_count, batch_rows, arrow_bytes, request_bytes, wire):
    summary = AcceptanceTimes()
    started = time.monotonic()
    pending = set()
    with ThreadPoolExecutor(max_workers=worker_count) as workers:
        for path in inputs:
            with pq.ParquetFile(path) as source:
                for batch in source.iter_batches(batch_size=batch_rows, use_threads=True):
                    pending.add(workers.submit(timed_send, batch, wire))
                    if len(pending) >= worker_count * 2:
                        completed = next(as_completed(pending))
                        pending.remove(completed)
                        summary.record(*completed.result())
        for completed in as_completed(pending):
            summary.record(*completed.result())
    elapsed = time.monotonic() - started
    total = summary.rows
    if total != source_rows:
        raise RuntimeError(f"OTLP accepted {total} rows, expected {source_rows}")
    # Accepted batches can still be pending when a scan starts, even locally.
    flush_store(wire)
    destination = "S3" if s3 else "Local"
    receipt = "\n".join([
        f"{destination} settlement elapsed seconds: {time.monotonic() - started:.6f}",
        f"batch limits: {batch_rows} rows, {arrow_bytes} Arrow bytes, {request_bytes} OTLP bytes",
        f"accepted batches: {sum(summary.buckets)}",
        *(f"batch acceptance p{p} upper ns: {summary.percentile_upper_ns(p)}" for p in (50, 95, 99)),
        f"loaded rows: {total}",
        f"load elapsed seconds: {elapsed:.6f}",
        f"rows per second: {total / elapsed:.2f}",
    ]) + "\n"
    print(receipt, end="")
    if wire is not None:
        sys.stdout.flush()
        wire.finish(receipt)


def normalize(sql: str) -> str:
    return re.sub(r"\s+", " ", sql.strip())


def query_map() -> dict[str, int]:
    result: dict[str, int] = {}
    current = None
    for raw in QUERY_FILE.read_text().splitlines():
        tag = re.match(r"\s*--\s*(Q\d+)\s+task=", raw)
        if tag:
            current = int(tag.group(1)[1:])
        elif current is not None and raw.strip() and not raw.lstrip().startswith("--"):
            result[normalize(raw)] = current
            current = None
    return result


def add(params: list[tuple[str, str]], key: str, value: str) -> None:
    params.append((key, value))


def spec(q: int) -> list[tuple[str, str]]:
    p: list[tuple[str, str]] = []

    def terms(*items: str) -> None:
        for item in items:
            add(p, "message_token_ci", item)

    def any_terms(*items: str, minimum: int | None = None) -> None:
        for item in items:
            add(p, "message_any", item)
        if minimum is not None:
            add(p, "message_min_match", str(minimum))

    def phrase(*items: str, gap: int = 0) -> None:
        add(p, "message_phrase", "|".join(items) + f":{gap}")

    def regex(pattern: str) -> None:
        # The scan API searches within a token. SearchBench matches the whole token.
        add(p, "message_token_regex_ci", f"^{pattern}$")

    def service(name: str) -> None:
        add(p, "resource.service.name", name)

    def window(minutes: int) -> None:
        start = int(dt.datetime(2025, 9, 23, tzinfo=dt.timezone.utc).timestamp() * 1_000_000_000)
        end = start + minutes * 60 * 1_000_000_000
        add(p, "start_ns", str(start))
        add(p, "end_ns", str(end + 1))

    if q == 1:
        terms("error")
    elif q == 2:
        terms("payment")
    elif q == 3:
        terms("failed", "order")
    elif q == 4:
        terms("failed", "charge", "card", "cache")
    elif q == 5:
        terms("failed", "send", "order", "confirmation", "email", "service", "expected", "post")
    elif q == 6:
        any_terms("error", "failed")
    elif q == 7:
        any_terms("connection", "request", "conversion", "post")
    elif q == 8:
        any_terms("payment", "exception", "refused", "send", "confirmation", "email", "expected", "deadline")
    elif q == 9:
        any_terms("error", "failed", "charge", "cache", minimum=2)
    elif q == 10:
        phrase("place", "order")
    elif q == 11:
        phrase("failed", "to", "place", "order")
    elif q == 12:
        phrase("post", "to", "email", "service", "expected", "200", "got", "500")
    elif q == 13:
        phrase("failed", "order", gap=2)
    elif q == 14:
        add(p, "predicate_operator", "or")
        phrase("failed", "to", "place", "order")
        any_terms("charge")
    elif q == 15:
        phrase("failed", "to", "place", "order")
        terms("charge")
    elif q == 16:
        regex("charg.*")
    elif q == 17:
        regex("ord.*")
    elif q == 18:
        regex("conn.*")
    elif q == 19:
        regex("c.che")
    elif q == 20:
        add(p, "message_token_prefix_ci", "conn")
    elif q == 21:
        add(p, "message_token_prefix_ci", "charg")
    elif q == 22:
        add(p, "message_fuzzy", "connection:1")
    elif q == 23:
        add(p, "message_fuzzy", "connection:2")
    elif q == 24:
        add(p, "message_fuzzy", "connection:2")
        add(p, "message_token_prefix_ci", "conn")
    elif q == 25:
        add(p, "message_like", "conn%")
    elif q == 26:
        add(p, "message_like", "%tion")
    elif q == 27:
        add(p, "message_like", "%nnec%")
    elif q == 28:
        terms("error")
        add(p, "message_not", "cache")
    elif q == 29:
        any_terms("error", "failed")
        add(p, "message_not", "charge")
    elif q == 30:
        terms("error")
        window(360)
    elif q == 31:
        service("frontend")
        terms("failed")
        window(360)
    elif q == 32:
        any_terms("payment", "exception", "refused", "send", "confirmation", "email", "expected", "deadline")
        window(360)
    elif 33 <= q <= 53:
        add(p, "order", "relevance_desc")
        add(p, "limit", "100")
        if q in (33, 34, 35):
            terms(("charge", "connection", "payment")[q - 33])
        elif q == 36:
            terms("failed", "order")
        elif q == 37:
            terms("failed", "charge", "card", "cache")
        elif q == 38:
            terms("failed", "send", "order", "confirmation", "email", "service", "expected", "post")
        elif q == 39:
            any_terms("error", "failed")
        elif q == 40:
            any_terms("connection", "request", "conversion", "post")
        elif q == 41:
            any_terms("payment", "exception", "refused", "send", "confirmation", "email", "expected", "deadline")
        elif q == 42:
            any_terms("error", "failed", "charge", "cache", minimum=2)
        elif q == 43:
            phrase("place", "order")
        elif q == 44:
            phrase("failed", "to", "place", "order")
        elif q == 45:
            phrase("post", "to", "email", "service", "expected", "200", "got", "500")
        elif q == 46:
            regex("conn.*")
        elif q == 47:
            add(p, "message_token_prefix_ci", "charg")
        elif q == 48:
            add(p, "message_fuzzy", "connection:1")
        elif q == 49:
            add(p, "message_fuzzy", "connection:2")
        elif q == 50:
            add(p, "message_like", "conn%")
        elif q == 51:
            add(p, "predicate_operator", "or")
            phrase("failed", "to", "place", "order")
            any_terms("charge")
        elif q == 52:
            terms("error")
            add(p, "message_not", "cache")
        elif q == 53:
            service("payment")
            terms("charge")
            window(360)
    elif 54 <= q <= 67:
        add(p, "wire", "json")
        if q in (54, 57, 60, 67):
            any_terms("error", "failed")
        elif q == 55:
            terms("charge")
        elif q == 56:
            terms("failed", "order")
        elif q == 58:
            regex("charg.*")
        elif q == 59:
            add(p, "message_fuzzy", "connection:1")
        elif q in (61, 65):
            terms("error")
        elif q == 62:
            terms("failed", "order")
        elif q == 63:
            phrase("failed", "to", "place", "order")
        elif q == 64:
            any_terms("error", "failed", "charge")
        elif q == 66:
            service("frontend")
            terms("failed")
        if q in (54, 55, 56, 66):
            add(p, "group_by", "severity_text")
        elif q in (57, 58, 59, 60):
            add(p, "group_by", "scope_name")
        elif q in (61, 62, 63, 64, 65):
            add(p, "group_by", "minute")
        else:
            add(p, "group_by", "severity_text,scope_name")
        if q in (54, 55, 57, 58, 59, 66, 67):
            add(p, "group_order", "count_desc")
        if q in (57, 58, 59, 67):
            add(p, "group_limit", "20")
    elif 68 <= q <= 83:
        add(p, "limit", "100")
        if 68 <= q <= 75:
            add(p, "order", "timestamp_desc")
        if q in (68, 76):
            service("checkout")
            terms("failed", "order")
        elif q in (69, 77):
            any_terms("error", "failed", "charge")
            add(p, "field_numeric.otel.severity_number", "ge:13")
        elif q in (70, 78):
            terms("error")
        elif q in (71, 79):
            phrase("failed", "to", "place", "order")
        elif q in (72, 80):
            service("payment")
            terms("charge")
        elif q in (73, 81):
            service("cart")
        elif q in (74, 82):
            regex("charg.*")
        elif q in (75, 83):
            any_terms("connection", "request", "conversion")
        window(30 if q in (68, 69, 72, 73, 75, 76, 77, 80, 81, 83) else 360)
    elif 84 <= q <= 92:
        add(p, "cardinality_only", "1")
        add(p, "columns", "offset")
        if q == 84:
            service("frontend")
            terms("failed")
            add(p, "trace_join_service", "payment")
        elif q == 85:
            any_terms("error", "failed")
            add(p, "trace_join_service", "payment")
        elif q == 86:
            phrase("failed", "to", "place", "order")
            add(p, "trace_join_service", "payment")
        elif q == 87:
            regex("charg.*")
            add(p, "trace_join_service", "frontend")
        elif q == 88:
            terms("failed", "order")
            add(p, "trace_join_service", "cart")
        elif q == 89:
            any_terms("connection", "request")
            add(p, "trace_join_service", "frontend")
        elif q == 90:
            terms("charge", "request")
            add(p, "trace_join_service", "frontend")
        elif q == 91:
            terms("order")
            add(p, "trace_join_service", "payment")
        elif q == 92:
            add(p, "message_token_prefix_ci", "charg")
            add(p, "trace_join_service", "frontend")
    else:
        raise ValueError(f"unsupported SearchBench query Q{q:02d}")

    if 33 <= q <= 53:
        add(p, "columns", "timestamp,message,resource_attributes_json,score")
    elif 68 <= q <= 83:
        add(p, "columns", "timestamp,message,resource_attributes_json,severity_text")
    if q in range(1, 33):
        add(p, "cardinality_only", "1")
        add(p, "columns", "offset")
        add(p, "wire", "rowbinary")
    elif q in range(33, 54) or q in range(68, 84):
        add(p, "wire", "json")
    elif q in range(84, 93):
        add(p, "wire", "rowbinary")
    return p


def perform(q: int, output: BinaryIO) -> tuple[int, float]:
    params = spec(q)
    path = "/shardtelemetry/api/v1/clickhouse/scan?" + urlencode(params)
    cardinality = dict(params).get("cardinality_only") == "1"
    warm_deadline = int(os.environ.get("SEARCHBENCH_QUERY_TIMEOUT") or "120")
    cold_deadline = int(os.environ.get("SEARCHBENCH_COLD_TIMEOUT") or str(warm_deadline))
    socket_timeout = max(180, 5 + max(warm_deadline, cold_deadline))
    count = 0
    with closing(http.client.HTTPConnection(HOST, PORT, timeout=socket_timeout)) as connection:
        connection.connect()
        started = time.monotonic()
        connection.request("GET", path, headers=request_headers())
        response = connection.getresponse()
        if response.status != 200:
            raise RuntimeError(f"Q{q:02d} HTTP {response.status}: {response.read(500)!r}")
        while chunk := response.read(65_536):
            if cardinality:
                count += len(chunk)
            else:
                count += chunk.count(b"\n")
                output.write(chunk)
        if response.length not in (None, 0):
            raise RuntimeError(f"Q{q:02d} returned an incomplete response")
    if cardinality:
        count, remainder = divmod(count, 8)
        if remainder:
            raise RuntimeError(f"Q{q:02d} returned an incomplete cardinality record")
        output.write(f"{count}\n".encode())
    output.flush()
    return count, time.monotonic() - started


def run_query() -> None:
    sql = sys.stdin.read()
    q = query_map().get(normalize(sql))
    if q is None:
        raise SystemExit(f"query is not present in {QUERY_FILE}: {normalize(sql)[:120]}")
    rows, elapsed = perform(q, sys.stdout.buffer)
    print(f"SEARCHBENCH_ROWS={rows}", file=sys.stderr)
    print(f"{elapsed:.6f}", file=sys.stderr)


if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] not in {"load", "query"}:
        raise SystemExit("usage: adapter.py load DATA_DIR | adapter.py query")
    if sys.argv[1] == "load":
        if len(sys.argv) != 3:
            raise SystemExit("usage: adapter.py load DATA_DIR")
        load(sys.argv[2])
    else:
        if len(sys.argv) != 2:
            raise SystemExit("usage: adapter.py query")
        run_query()
