"""Checks for the SearchBench corpus and protocol mappings."""

from contextlib import redirect_stdout
import io
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

import pyarrow as pa
import pyarrow.parquet as pq
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import (
    ExportLogsServiceRequest,
    ExportLogsServiceResponse,
)

os.environ.setdefault("ST_QUERY_FILE", "queries.sql")
import adapter
import accounting
import join_otlp
import otlp_wire
import stream
from test_inventory import BUCKET, PREFIX
from test_otlp import InterruptedReply, Peer, evidence


def corpus():
    attributes = pa.map_(pa.string(), pa.string())
    return pa.table({
        "Timestamp": pa.array([1_123_456_789, 2_987_654_321], pa.timestamp("ns", tz="UTC")),
        "TimestampTime": pa.array([1_000, 2_000], pa.timestamp("ms", tz="UTC")),
        "TraceId": ["01" * 16, "02" * 16],
        "SpanId": ["03" * 8, "04" * 8],
        "TraceFlags": [1, 0],
        "SeverityText": ["WARN", "INFO"],
        "SeverityNumber": [13, 9],
        "ServiceName": ["cart", "cart"],
        "Body": ["first", "second"],
        "ResourceSchemaUrl": ["https://schemas.example/resource", ""],
        "ResourceAttributes": pa.array(
            [[("service.name", "cart"), ("zone", "east")], [("service.name", "cart"), ("zone", "west")]],
            attributes,
        ),
        "ScopeSchemaUrl": ["https://schemas.example/scope", ""],
        "ScopeName": ["checkout", "checkout"],
        "ScopeVersion": ["1.0", "2.0"],
        "ScopeAttributes": pa.array([[("component", "payment")], []], attributes),
        "LogAttributes": pa.array([[("attempt", "1")], [("attempt", "2")]], attributes),
    })


class OriginalSenderTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.wire = self.root / "wire.jsonl"
        self.env = dict(ST_RUN_ID="fixture", ST_S3_BUCKET=BUCKET, ST_S3_PREFIX=PREFIX[:-1],
                        ST_LOAD_WORKERS="1", ST_LOAD_BATCH_ROWS="2", SEARCHBENCH_DATASET="fixture",
                        ST_OTLP_OBSERVATIONS=str(self.wire))
        self.output = io.StringIO()

    def load(self, batches, peers):
        pq.write_table(pa.concat_tables([corpus()] * batches), self.root / "part_000.parquet")
        replies = iter(peers)

        def connect(connection):
            connection.sock = next(replies)

        with (patch.dict(os.environ, self.env, clear=True), redirect_stdout(self.output),
              patch.object(adapter, "S3_DATASET_ROWS", {"fixture": batches * 2}),
              patch.object(adapter, "TOKEN", "fixture-value"), patch.object(adapter, "TENANT", "fixture-team"),
              patch.object(otlp_wire.Exchange, "connect", connect)):
            adapter.load(self.root)

    def test_original_http_totals_reconcile_with_independent_inventory(self):
        reply = ExportLogsServiceResponse()
        reply.partial_success.SetInParent()
        body = reply.SerializeToString()
        self.assertTrue(body)
        empty = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"
        chunked = (b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n" +
                   f"{len(body):x}\r\n".encode() + body + b"\r\n0\r\nX-End: yes\r\n\r\n")
        peers = [Peer(chunked if i % 2 else empty) for i in range(25)]
        peers.append(Peer(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n"))
        self.load(25, peers)
        self.assertEqual(self.wire.stat().st_mode & 0o777, 0o600)
        self.assertNotIn(b"fixture-", self.wire.read_bytes())
        self.assertNotIn(b"Authorization", self.wire.read_bytes())
        self.assertNotIn(b"/v1/logs", self.wire.read_bytes())
        receipt = self.root / "receipt.txt"
        receipt.write_text(self.output.getvalue())
        files = stream.identify(stream.files_in(self.root))
        pin = dict(reference={"rows": 50}, batch_rows=2, max_request_bytes=16 << 20,
                   arrow_bytes=16 << 20, source_id=stream.source_identity(files))
        args = evidence(self.root, self.wire, receipt, pin)
        join_otlp.join(**args)
        with args["output"].open("rb") as output:
            rows = [r for r in accounting.records(output) if r["kind"] == "wire"]
        self.assertEqual(len(rows), 26)
        for i, (row, peer) in enumerate(zip(rows, peers)):
            headers, sent = peer.request.split(b"\r\n\r\n", 1)
            self.assertTrue(headers.startswith(b"POST /v1/logs " if i < 25 else b"POST /flush "))
            self.assertEqual(row["sent_bytes"], len(peer.request))
            self.assertEqual(row["received_bytes"], len(peer.reply))
            self.assertEqual(row["request_body_bytes"], len(sent))
            self.assertEqual(row["response_body_bytes"], len(body) if peer.reply == chunked else 0)

    def test_short_response_preserves_diagnostic_only(self):
        headers = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n"
        prefix = headers + b"abc"
        for error in (RuntimeError, TimeoutError, ConnectionResetError):
            with self.subTest(error=error):
                path = self.root / f"{error.__name__}.jsonl"
                self.env["ST_OTLP_OBSERVATIONS"] = str(path)
                reply = prefix if error is RuntimeError else InterruptedReply(prefix, error)
                with self.assertRaises(error):
                    self.load(1, [Peer(reply)])
                with path.open("rb") as file:
                    row, = accounting.records(file)
                self.assertTrue(row["failed"])
                self.assertEqual(row["received_bytes"], len(headers) + 3)
                self.assertEqual(self.output.getvalue(), "")

    def test_requires_one_sender_and_exclusive_output(self):
        self.env["ST_LOAD_WORKERS"] = "2"
        with self.assertRaisesRegex(ValueError, "one loopback sender"):
            self.load(1, [])
        self.assertFalse(self.wire.exists())
        self.env["ST_LOAD_WORKERS"] = "1"
        self.wire.write_bytes(b"prior")
        with self.assertRaises(FileExistsError):
            self.load(1, [])
        self.assertEqual(self.wire.read_bytes(), b"prior")

    def test_default_receipt_keeps_its_original_bytes_and_boundaries(self):
        del self.env["ST_OTLP_OBSERVATIONS"]
        with (patch.object(adapter, "time") as clock, patch.object(adapter, "send_batch", return_value=2),
              patch.object(adapter.http.client, "HTTPConnection") as connect,
              patch.object(stream, "identify") as fingerprint):
            clock.monotonic.side_effect = (5.0, 6.0, 7.0)
            clock.perf_counter_ns.side_effect = (10, 130)
            connect.return_value.getresponse.return_value.status = 204
            self.load(1, [])
            fingerprint.assert_not_called()
        self.assertFalse(self.wire.exists())
        self.assertEqual(self.output.getvalue(), (
            "S3 settlement elapsed seconds: 2.000000\n"
            "batch limits: 2 rows, 16777216 Arrow bytes, 16777216 OTLP bytes\n"
            "accepted batches: 1\n"
            "batch acceptance p50 upper ns: 120\n"
            "batch acceptance p95 upper ns: 120\n"
            "batch acceptance p99 upper ns: 120\n"
            "loaded rows: 2\nload elapsed seconds: 1.000000\nrows per second: 2.00\n"))


class SearchBenchAdapterTest(unittest.TestCase):
    def test_legacy_request_groups_nonadjacent_records_by_context(self):
        table = corpus().take([0, 1, 0])
        table = table.set_column(table.schema.get_field_index("Body"), "Body", pa.array(["A1", "B", "A2"]))
        request = ExportLogsServiceRequest.FromString(adapter.make_otlp(table))
        groups = [[record.body.string_value for scope in resource.scope_logs for record in scope.log_records]
                  for resource in request.resource_logs]
        self.assertEqual(groups, [["A1", "A2"], ["B"]])

    def test_record_batch_slices_match_the_reference_arrow_maps(self):
        pairs = [("route", "/α"), ("route", "/β"), ("empty", "")]
        table = pa.concat_tables([corpus()] * 2).combine_chunks()
        field = table.schema.get_field_index("LogAttributes")
        maps = pa.array(
            [[("ignored", "before")], pairs, [], [("ignored", "after")]],
            type=table.schema.field(field).type,
        )
        table = table.set_column(field, "LogAttributes", maps)
        batch, = table.to_batches()
        # The table uses Arrow's chunked conversion as an independent reference.
        sliced = batch.slice(1, 2)
        self.assertEqual(adapter.make_otlp(sliced), adapter.make_otlp(table.slice(1, 2)))
        self.assertEqual(adapter.make_otlp(batch.slice(2, 0)), b"")
        request = ExportLogsServiceRequest.FromString(adapter.make_otlp(sliced))
        first, second = [r.scope_logs[0].log_records[0] for r in request.resource_logs]
        self.assertEqual([(a.key, a.value.string_value) for a in first.attributes], pairs)
        self.assertEqual(list(second.attributes), [])

    def test_record_batch_preserves_nullable_maps_and_values(self):
        table = corpus()
        field = table.schema.get_field_index("LogAttributes")
        for empty in (None, []):
            with self.subTest(empty=empty):
                maps = pa.array([[("none", None), ("empty", "")], empty],
                                type=table.schema.field(field).type)
                batch, = table.set_column(field, "LogAttributes", maps).to_batches()
                request = ExportLogsServiceRequest.FromString(adapter.make_otlp(batch))
                first, second = [r.scope_logs[0].log_records[0] for r in request.resource_logs]
                item, blank = first.attributes
                self.assertTrue(item.HasField("value"))
                self.assertIsNone(item.value.WhichOneof("value"))
                self.assertEqual(blank.value.WhichOneof("value"), "string_value")
                self.assertEqual(blank.value.string_value, "")
                self.assertEqual(list(second.attributes), [])

    def test_corpus_fields_survive_otlp_encoding(self):
        request = ExportLogsServiceRequest.FromString(adapter.make_otlp(corpus()))
        first, second = request.resource_logs
        self.assertEqual(first.schema_url, "https://schemas.example/resource")
        self.assertEqual(first.resource.attributes[1].value.string_value, "east")
        self.assertEqual(second.resource.attributes[1].value.string_value, "west")
        first_scope, = first.scope_logs
        second_scope, = second.scope_logs
        self.assertEqual(first_scope.schema_url, "https://schemas.example/scope")
        self.assertEqual(first_scope.scope.name, "checkout")
        self.assertEqual(first_scope.scope.version, "1.0")
        self.assertEqual(second_scope.scope.version, "2.0")
        self.assertEqual(first_scope.scope.attributes[0].value.string_value, "payment")
        row, = first_scope.log_records
        self.assertEqual(row.time_unix_nano, 1_123_456_789)
        self.assertEqual(row.observed_time_unix_nano, 1_000_000_000)
        self.assertEqual(row.trace_id, bytes.fromhex("01" * 16))
        self.assertEqual(row.span_id, bytes.fromhex("03" * 8))
        self.assertEqual((row.flags, row.severity_number, row.severity_text), (1, 13, "WARN"))
        self.assertEqual(row.body.string_value, "first")
        self.assertEqual(row.attributes[0].value.string_value, "1")

    @patch("adapter.http.client.HTTPConnection")
    def test_success_response_accounts_for_partial_rejection(self, connect):
        response = connect.return_value.getresponse.return_value
        response.status = 200
        response.length = 0
        response.read.return_value = b""
        batch, = corpus().to_batches()
        self.assertEqual(adapter.send_batch(batch), 2)

        receipt = ExportLogsServiceResponse()
        receipt.partial_success.rejected_log_records = 1
        receipt.partial_success.error_message = "test fixture"
        response.read.return_value = receipt.SerializeToString()
        with self.assertRaisesRegex(RuntimeError, "rejected 1 rows"):
            adapter.send_batch(batch)
        connect.return_value.close.assert_called()

    @patch("adapter.http.client.HTTPConnection")
    def test_rejects_oversized_and_truncated_otlp_receipts(self, connect):
        batch, = corpus().to_batches()
        response = connect.return_value.getresponse.return_value
        response.status = 200
        response.length = 0
        response.read.return_value = bytes(adapter.MAX_RECEIPT_BYTES + 1)
        with self.assertRaisesRegex(RuntimeError, "exceeds 64 KiB"):
            adapter.send_batch(batch)
        response.read.assert_called_once_with(adapter.MAX_RECEIPT_BYTES + 1)
        response.read.return_value = b""
        response.length = 2
        with self.assertRaisesRegex(RuntimeError, "Incomplete OTLP"):
            adapter.send_batch(batch)

    @patch("adapter.http.client.HTTPConnection")
    def test_rejects_large_input_and_expanded_wire_payload_before_posting(self, connect):
        table = corpus()
        batch, = table.to_batches()
        with patch.object(adapter, "MAX_BATCH_BYTES", batch.nbytes - 1):
            with self.assertRaisesRegex(ValueError, "Arrow batch"):
                adapter.send_batch(batch)
        body = pa.array(["x" * 8192] * 2).dictionary_encode()
        batch, = table.set_column(table.schema.get_field_index("Body"), "Body", body).to_batches()
        with patch.object(adapter, "MAX_BATCH_BYTES", batch.nbytes):
            with self.assertRaisesRegex(ValueError, "OTLP request"):
                adapter.send_batch(batch)
        connect.assert_not_called()

    @patch.dict(os.environ, {}, clear=True)
    def test_large_row_target_preserves_records_and_default_byte_limits(self):
        table = corpus().take(pa.array([0, 1] * 8192, type=pa.int32()))
        batch, = table.combine_chunks().to_batches()
        self.assertEqual(adapter.load_byte_limits(), (16 << 20, 16 << 20))
        request = ExportLogsServiceRequest.FromString(adapter.make_otlp(batch))
        records = [
            record
            for resource in request.resource_logs
            for scope in resource.scope_logs
            for record in scope.log_records
        ]
        self.assertEqual(len(records), 16_384)
        self.assertEqual(sum(r.time_unix_nano == 1_123_456_789 for r in records), 8192)

    @patch.dict(os.environ, {"ST_LOAD_ARROW_MIB": "64"}, clear=True)
    @patch("adapter.http.client.HTTPConnection")
    def test_wider_arrow_window_still_enforces_server_body_limit(self, connect):
        batch, = corpus().to_batches()
        self.assertEqual(adapter.load_byte_limits(), (64 << 20, 16 << 20))
        payload = adapter.make_otlp(batch)
        os.environ["ST_LOAD_MAX_REQUEST_BYTES"] = str(len(payload))
        self.assertEqual(adapter.make_otlp(batch), payload)
        os.environ["ST_LOAD_MAX_REQUEST_BYTES"] = str(len(payload) - 1)
        with self.assertRaisesRegex(ValueError, "OTLP request"):
            adapter.send_batch(batch)
        connect.assert_not_called()

    def test_large_windows_are_refused_before_opening_the_corpus(self):
        with TemporaryDirectory() as directory, patch("adapter.pq.read_metadata") as metadata:
            (Path(directory) / "part_000.parquet").touch()
            for key, count in (
                ("ST_LOAD_BATCH_ROWS", "65537"),
                ("ST_LOAD_WORKERS", "17"),
                ("ST_LOAD_ARROW_MIB", "128"),
                ("ST_LOAD_MAX_REQUEST_BYTES", "0"),
                ("ST_LOAD_MAX_REQUEST_BYTES", str((16 << 20) + 1)),
                ("ST_LOAD_MAX_REQUEST_BYTES", "invalid"),
            ):
                with self.subTest(key=key), patch.dict(os.environ, {key: count}, clear=True):
                    with self.assertRaisesRegex(SystemExit, key):
                        adapter.load(directory)
            metadata.assert_not_called()

    @patch.dict(os.environ, {"ST_LOAD_WORKERS": "1", "ST_LOAD_BATCH_ROWS": "1"}, clear=True)
    @patch("adapter.http.client.HTTPConnection")
    def test_reads_one_file_at_a_time_and_reports_per_batch_acceptance(self, connect):
        connect.return_value.getresponse.return_value.status = 204
        opened = []
        parquet_file = pq.ParquetFile

        def open_one(path):
            self.assertTrue(all(item.closed for item in opened))
            opened.append(parquet_file(path))
            return opened[-1]

        def accept(batch):
            connect.assert_not_called()
            self.assertEqual(batch.num_rows, 1)
            self.assertTrue(adapter.make_otlp(batch))
            return batch.num_rows

        output = io.StringIO()
        with TemporaryDirectory() as directory:
            for part in ("000", "001"):
                pq.write_table(corpus(), Path(directory) / f"part_{part}.parquet")
            with patch("adapter.pq.ParquetFile", open_one), patch("adapter.send_batch", accept):
                with redirect_stdout(output):
                    adapter.load(directory)
        self.assertEqual(len(opened), 2)
        self.assertTrue(all(item.closed for item in opened))
        connect.return_value.request.assert_called_once_with(
            "POST", "/flush", headers=adapter.request_headers()
        )
        connect.return_value.close.assert_called_once()
        self.assertIn("Local settlement elapsed seconds:", output.getvalue())
        self.assertNotIn("S3 settlement", output.getvalue())
        self.assertIn("loaded rows: 4", output.getvalue())
        self.assertIn("accepted batches: 4", output.getvalue())
        self.assertIn("batch acceptance p99 upper ns:", output.getvalue())

    @patch("adapter.S3_DATASET_ROWS", {"fixture": 2})
    @patch("adapter.send_batch", return_value=2)
    @patch("adapter.http.client.HTTPConnection")
    def test_load_requires_a_successful_final_flush(self, connect, send):
        response = connect.return_value.getresponse.return_value
        response.status = 503
        response.read.return_value = b"not ready"
        with TemporaryDirectory() as directory:
            pq.write_table(corpus(), Path(directory) / "part_000.parquet")
            for bucket in ("", "benchmark"):
                env = {"ST_S3_BUCKET": bucket, "SEARCHBENCH_DATASET": "fixture"}
                output = io.StringIO()
                with self.subTest(bucket=bucket), patch.dict(os.environ, env, clear=True):
                    with redirect_stdout(output), self.assertRaisesRegex(RuntimeError, "flush failed: HTTP 503"):
                        adapter.load(directory)
                    self.assertNotIn("settlement elapsed", output.getvalue())
                    self.assertNotIn("loaded rows", output.getvalue())
        self.assertEqual(send.call_count, 2)
        self.assertEqual(connect.return_value.request.call_count, 2)

    def test_acceptance_histogram_is_per_batch_with_fixed_storage(self):
        timing = adapter.AcceptanceTimes()
        size = len(timing.buckets)
        for i in range(100, 0, -1):
            timing.record(1 if i < 100 else 500, i * 10_000)
        self.assertEqual(len(timing.buckets), size)
        self.assertEqual(timing.rows, 599)
        self.assertEqual(timing.percentile_upper_ns(50), 500_000)
        self.assertEqual(timing.percentile_upper_ns(99), 990_000)
        timing.record(1, adapter.ACCEPTANCE_NS[-1] + 1)
        self.assertEqual(timing.percentile_upper_ns(100), adapter.ACCEPTANCE_NS[-1] + 1)

    @patch("adapter.http.client.HTTPConnection")
    def test_binary_cardinality_stream_counts_fixed_width_records(self, connect):
        response = Mock(status=200, length=None)
        response.read.side_effect = [b"a" * 5, b"b" * 11, b""]
        connect.return_value.getresponse.return_value = response
        output = io.BytesIO()
        rows, _ = adapter.perform(1, output)
        self.assertEqual(rows, 2)
        self.assertEqual(output.getvalue(), b"2\n")
        response.length = 8
        response.read.side_effect = [b"a" * 8, b""]
        with self.assertRaisesRegex(RuntimeError, "incomplete response"):
            adapter.perform(1, io.BytesIO())
        response.length = 0
        response.read.side_effect = [b"a" * 7, b""]
        with self.assertRaisesRegex(RuntimeError, "incomplete cardinality record"):
            adapter.perform(1, io.BytesIO())

    @patch.dict(os.environ, {"SEARCHBENCH_QUERY_TIMEOUT": "120", "SEARCHBENCH_COLD_TIMEOUT": "600"})
    @patch("adapter.http.client.HTTPConnection")
    def test_query_socket_timeout_covers_the_configured_cutoffs(self, connect):
        response = Mock(status=200, length=None)
        response.read.return_value = b""
        connect.return_value.getresponse.return_value = response
        adapter.perform(1, io.BytesIO())
        connect.assert_called_once_with(adapter.HOST, adapter.PORT, timeout=605)

    def test_benchmark_uses_the_adapter_python_for_the_corpus_fetcher(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            entrypoint = root / "lib" / "benchmark.sh"
            entrypoint.parent.mkdir()
            entrypoint.write_text("#!/usr/bin/env bash\nprintf '%s\\n' \"$SEARCHBENCH_PYTHON\"\n")
            entrypoint.chmod(0o700)
            interpreter = root / "venv" / "bin" / "python"
            env = {
                "PATH": os.environ["PATH"],
                "SEARCHBENCH_ROOT": str(root),
                "ST_PRODUCT_ROOT": str(root),
                "ST_ENGINE_DATA_DIR": str(root / "engine"),
                "ST_PYTHON": str(interpreter),
            }
            wrapper = Path(__file__).with_name("benchmark.sh")
            output = subprocess.check_output([str(wrapper), "--index"], env=env, text=True)
            self.assertEqual(output.strip(), str(interpreter))

    @patch.dict(os.environ, {"ST_S3_BUCKET": "bench-test", "SEARCHBENCH_DATASET": "otel_logs_100m"})
    @patch("adapter.send_batch")
    def test_s3_load_rejects_a_mislabeled_corpus_before_ingest(self, send):
        with TemporaryDirectory() as directory:
            pq.write_table(corpus(), Path(directory) / "part_000.parquet")
            with self.assertRaisesRegex(SystemExit, "has 2 rows, expected 100000000"):
                adapter.load(directory)
        send.assert_not_called()

    def test_regular_expressions_match_whole_tokens(self):
        # SearchBench evaluates these patterns against each complete token.
        cases = (
            ((16, 58, 74, 82, 87), "charg.*", "CHARGE", "discharge"),
            ((17,), "ord.*", "orders", "word"),
            ((18, 46), "conn.*", "connection", "disconnect"),
            ((19,), "c.che", "cache", "cached"),
        )
        expected = {q for queries, *_ in cases for q in queries}
        observed = {
            q for q in range(1, 93)
            if "message_token_regex_ci" in dict(adapter.spec(q))
        }
        self.assertEqual(observed, expected)
        for queries, pattern, match, miss in cases:
            for query in queries:
                with self.subTest(query=query):
                    regex = dict(adapter.spec(query))["message_token_regex_ci"]
                    self.assertIsNotNone(re.search(regex, match, re.IGNORECASE))
                    self.assertIsNone(re.search(regex, miss, re.IGNORECASE))
                    self.assertEqual(regex, f"^{pattern}$")

    def test_ordered_query_uses_source_projection_and_inclusive_window(self):
        query = dict(adapter.spec(73))
        self.assertEqual(query["order"], "timestamp_desc")
        self.assertIn("severity_text", query["columns"])
        self.assertEqual(int(query["end_ns"]) - int(query["start_ns"]), 1_800_000_000_001)


if __name__ == "__main__":
    unittest.main()
