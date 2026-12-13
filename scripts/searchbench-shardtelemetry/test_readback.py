"""Regression tests for independent SearchBench Parquet and Arrow verification."""

import io
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

from test_adapter import corpus
import verify_readback as verify


def expected_rows():
    rows = verify.batch_rows(corpus(), verify.SOURCE_COLUMNS, ("Timestamp", "TimestampTime"))
    return [verify.source_row(row) for row in rows]


def attributes(pairs):
    return json.dumps([
        {"key": key, "key_strindex": 0, "value": {"String": value}}
        for key, value in reversed(pairs)
    ])


def arrow_row(source):
    return dict(zip(verify.ARROW_TYPES, (
        *source[:8], json.dumps({"String": source[7]}), *source[8:10],
        *(attributes(pairs) for pairs in source[10:]),
    ), strict=True))


def ipc(rows, schema=verify.ARROW_SCHEMA):
    data = io.BytesIO()
    with pa.ipc.new_stream(data, schema) as stream:
        stream.write_batch(pa.RecordBatch.from_pylist(rows, schema=schema))
    return data.getvalue()


class Response(io.BytesIO):
    status = 200
    length = None
    headers = {
        "Content-Type": "application/vnd.apache.arrow.stream",
        "x-shardtelemetry-schema-version": "1",
        "x-shardtelemetry-relation": "logs",
    }

    def getheader(self, name):
        return self.headers.get(name)


def read(data):
    result = verify.MultisetDigest()
    with patch.dict(os.environ, ST_TOKEN="fixture"), patch.object(verify.http.client, "HTTPConnection") as connection:
        connection.return_value.getresponse.return_value = Response(data)
        verify.scan_arrow({}, result, 1)
    return result


class ReadbackTest(unittest.TestCase):
    def test_equal_after_reordering_but_not_after_substitution(self):
        first, second = map(arrow_row, expected_rows())
        with TemporaryDirectory() as tmp:
            file = Path(tmp) / "part_000.parquet"
            pq.write_table(corpus(), file, row_group_size=1)
            expected = verify.parquet_reference([file], 1, 2).result()
            self.assertEqual(verify.parquet_reference([file], 2, 2).result(), expected)
            with self.assertRaisesRegex(ValueError, "source rows"):
                verify.parquet_reference([file], 1, 3)
        self.assertEqual(read(ipc([second, first])).result(), expected)
        self.assertNotEqual(read(ipc([first, first])).result(), expected)
        for field in ("trace_id", "span_id", "observed_timestamp", "flags", "severity_number",
                      "resource_id", "scope_id", "resource_attributes_json", "attributes_json"):
            with self.subTest(field=field):
                changed = dict(second, **{field: first[field]})
                self.assertNotEqual(read(ipc([first, changed])).result(), expected)

    def test_context_identity_includes_schema_and_scope(self):
        source, _ = expected_rows()
        self.assertEqual(source[1], 1_000_000_000)
        self.assertNotEqual(verify.resource_id("", source[10]), source[8])
        self.assertNotEqual(verify.scope_id("checkout", "2.0", "https://schemas.example/scope", source[11]), source[9])

    def test_duplicate_maps_survive_and_non_string_attributes_fail(self):
        self.assertEqual(verify.typed_map(attributes([("a", "1")] * 2)), (("a", "1"), ("a", "1")))
        first = arrow_row(expected_rows()[0])
        with self.assertRaisesRegex(ValueError, "typed string body"):
            read(ipc([dict(first, body_json='{"String":"other"}')]))
        with self.assertRaisesRegex(ValueError, "literal string"):
            bad = '[{"key":"a","key_strindex":0,"value":{"Int":1}}]'
            read(ipc([dict(first, attributes_json=bad)]))

    def test_query_windows_cover_both_tails_and_reject_crossed_bounds(self):
        total = verify.MultisetDigest()
        for timestamp in [100, 101, 120]:
            total.add((timestamp,))
        self.assertEqual(list(verify.windows(total, 10)), [
            {"end_ns": 110}, {"start_ns": 110, "end_ns": 120}, {"start_ns": 120},
        ])
        subset = verify.MultisetDigest()
        subset.add((120,))
        with self.assertRaisesRegex(ValueError, "outside"):
            verify.merge_window(total, subset, {"end_ns": 120})
        with self.assertRaisesRegex(ValueError, "outside"):
            verify.merge_window(total, subset, {"start_ns": 121})
        self.assertEqual(total.rows, 3)
        verify.merge_window(total, verify.MultisetDigest(), {"end_ns": 120})
        verify.merge_window(total, subset, {"start_ns": 120})
        self.assertEqual(total.rows, 4)

    def test_group_partitions_cover_empty_and_split_files(self):
        parts = verify.partition_source_groups([("a", 2), ("b", 0), ("c", 7)], 4)
        groups = [(f, i) for part in parts for f, lo, hi in part for i in range(lo, hi)]
        self.assertEqual(groups, [("a", 0), ("a", 1)] + [("c", i) for i in range(7)])
        self.assertEqual(verify.partition_source_groups([("a", 0)], 4), [])

    def test_oversized_ipc_read_stops_before_fetch(self):
        response = io.BytesIO(b"untouched")
        with self.assertRaisesRegex(ValueError, "Arrow read limit"):
            verify.ArrowBody(response).read(16 * 1024 * 1024 + 1)
        self.assertEqual(response.tell(), 0)

    def test_missing_http_bytes_fail_even_after_ipc_end(self):
        with patch.object(Response, "length", 1), self.assertRaisesRegex(ValueError, "HTTP body"):
            read(ipc([arrow_row(expected_rows()[0])]))

    def test_truncated_extra_and_wrong_schema_streams_fail(self):
        data = ipc([arrow_row(expected_rows()[0])])
        self.assertTrue(data.endswith(verify.ARROW_END))
        with self.assertRaisesRegex(ValueError, "end marker"):
            read(data[:-len(verify.ARROW_END)])
        with self.assertRaisesRegex(ValueError, "trailing bytes"):
            read(data + b"x")
        with self.assertRaisesRegex(ValueError, "schema mismatch"):
            read(ipc([{"message": "missing fields"}], pa.schema([("message", pa.string())])))


if __name__ == "__main__":
    unittest.main()
