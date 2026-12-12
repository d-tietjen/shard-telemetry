"""Checks for the SearchBench corpus and protocol mappings."""

import io
import os
from pathlib import Path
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


class SearchBenchAdapterTest(unittest.TestCase):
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
    def test_binary_cardinality_stream_counts_fixed_width_records(self, connect):
        response = Mock(status=200)
        response.read.side_effect = [b"a" * 5, b"b" * 11, b""]
        connect.return_value.getresponse.return_value = response
        output = io.BytesIO()
        rows, _ = adapter.perform(1, output)
        self.assertEqual(rows, 2)
        self.assertEqual(output.getvalue(), b"2\n")
        response.read.side_effect = [b"a" * 7, b""]
        with self.assertRaisesRegex(RuntimeError, "incomplete cardinality record"):
            adapter.perform(1, io.BytesIO())

    @patch.dict(os.environ, {"SEARCHBENCH_QUERY_TIMEOUT": "120", "SEARCHBENCH_COLD_TIMEOUT": "600"})
    @patch("adapter.http.client.HTTPConnection")
    def test_query_socket_timeout_covers_the_configured_cutoffs(self, connect):
        response = Mock(status=200)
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

    def test_ordered_query_uses_source_projection_and_inclusive_window(self):
        query = dict(adapter.spec(73))
        self.assertEqual(query["order"], "timestamp_desc")
        self.assertIn("severity_text", query["columns"])
        self.assertEqual(int(query["end_ns"]) - int(query["start_ns"]), 1_800_000_000_001)


if __name__ == "__main__":
    unittest.main()
