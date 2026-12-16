"""Regression tests for independent SearchBench Parquet and Arrow verification."""

from collections import Counter
import io
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import pyarrow as pa
import pyarrow.parquet as pq

from declared_readback import DECLARED_COLUMNS
from test_adapter import corpus
import stream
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


class ProducerRowsTest(unittest.TestCase):
    def test_slices_do_not_split_a_frame_or_change_the_pinned_bytes(self):
        import argparse
        from blake3 import blake3

        count = 2 * stream.EMISSION_ROWS + 3
        table = corpus().take([i % 2 for i in range(count)])
        with TemporaryDirectory() as work:
            folder = Path(work)
            part = folder / "part.parquet"
            pq.write_table(table, part)
            args = argparse.Namespace(command="pin", corpus=part, queries=Path(__file__),
                                      arrow_mib=16, batch_rows=4096, expected_rows=count,
                                      max_request_bytes=16 << 20, manifest=folder / "pin.json")
            pin = io.BytesIO()
            stream.produce(args, pin)
            args.manifest.write_bytes(pin.getvalue())
            args.command = "emit"
            out = io.BytesIO()
            with (
                patch.object(stream, "emission_rows", wraps=stream.emission_rows) as decode,
                patch.object(stream, "checked_row", wraps=stream.checked_row) as per_row,
            ):
                stream.produce(args, out)
            self.assertEqual(per_row.call_count, 0)
        self.assertEqual([call.args[0].num_rows for call in decode.call_args_list],
                         [stream.EMISSION_ROWS, stream.EMISSION_ROWS, 3])
        frames, end, _ = out.getvalue().rsplit(b"\n", 2)
        self.assertEqual(json.loads(end)["rows"], count)
        self.assertEqual(len(frames.splitlines()), 1 + count)
        self.assertEqual(blake3(stream.ORDER_DOMAIN + frames + b"\n").hexdigest(),
                         json.loads(pin.getvalue())["ordered_digest"])

    def test_emission_rejects_invalid_maps_even_in_a_later_slice(self):
        import argparse

        count = stream.EMISSION_ROWS + 1
        good = corpus().take([0] * count)
        strings = pa.map_(pa.string(), pa.string())
        cases = (
            ("ResourceAttributes", strings, None),
            ("ScopeAttributes", strings, [("key", None)]),
            ("LogAttributes", pa.map_(pa.string(), pa.int64()), [("key", 1)]),
            ("ResourceAttributes", pa.map_(pa.int64(), pa.string()), [(1, "value")]),
        )
        with TemporaryDirectory() as work:
            part = Path(work) / "part.parquet"
            manifest = Path(work) / "pin.json"
            for name, dtype, value in cases:
                with self.subTest(name=name, value=value):
                    column = pa.array([[]] * (count - 1) + [value], dtype)
                    table = good.set_column(good.schema.get_field_index(name), name, column)
                    pq.write_table(table, part)
                    files = stream.identify([part])
                    manifest.write_text(json.dumps(dict(
                        version=1, files=files, source_id=stream.source_identity(files),
                        arrow_bytes=16 << 20, batch_rows=4096, reference={"rows": count},
                        null_ids_as_absent={"trace_id": 0, "span_id": 0})))
                    out = io.BytesIO()
                    args = argparse.Namespace(command="emit", corpus=part, manifest=manifest)
                    with self.assertRaisesRegex(ValueError, "typed map"):
                        stream.produce(args, out)
                    self.assertEqual(out.getvalue(), b"")

    def test_emission_matches_the_independent_pin_for_sliced_maps(self):
        fixture = corpus().to_batches()[0].take([0, 1, 0, 1, 0])
        attrs = pa.map_(pa.string(), pa.string())
        entries = [[("ignored", "before")], [("é", "x"), ("é", "y"), ("", "")],
                   [], [("key", 'line\n"quoted"')], [("ignored", "after")]]
        index = fixture.schema.get_field_index("LogAttributes")
        fixture = fixture.set_column(index, "LogAttributes", pa.array(entries, type=attrs))
        for start, length in ((1, 3), (2, 1), (3, 1), (3, 0)):
            batch = fixture.slice(start, length)
            expected = verify.batch_rows(batch, verify.SOURCE_COLUMNS, {"Timestamp", "TimestampTime"})
            actual = stream.emission_rows(batch, verify.SOURCE_COLUMNS)
            self.assertEqual([stream.line(row) for row in expected], [stream.line(row) for row in actual])

    def test_emission_preserves_missing_ids_and_rejects_invalid_text(self):
        batch = corpus().to_batches()[0]
        for name in ("TraceId", "SpanId"):
            index = batch.schema.get_field_index(name)
            batch = batch.set_column(index, name, pa.array([None, ""], pa.string()))
        absent = Counter()
        rows = [stream.checked_row(row, absent) for row in stream.emission_rows(batch, verify.SOURCE_COLUMNS)]
        self.assertEqual(absent, {"trace_id": 1, "span_id": 1})
        self.assertEqual([row[2:4] for row in rows], [["", ""], ["", ""]])
        for value in (None, [("key", None)]):
            attrs = pa.array([value, []], pa.map_(pa.string(), pa.string()))
            bad = batch.set_column(batch.schema.get_field_index("LogAttributes"), "LogAttributes", attrs)
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "typed map"):
                stream.checked_row(next(stream.emission_rows(bad, verify.SOURCE_COLUMNS)), Counter())


class ReadbackTest(unittest.TestCase):
    def test_declared_and_raw_rows_keep_original_order_and_the_pinned_digest(self):
        self.assertEqual(verify.DECLARED_SCHEMA.names, DECLARED_COLUMNS)
        source, raw = expected_rows()
        pairs = (("value", "z"), ("value", "a"))
        source = (*source[:7], "n=200", *source[8:-1], pairs)
        table = corpus()
        for name, values in (("Body", [source[7], raw[7]]), ("LogAttributes", [list(pairs), list(raw[-1])])):
            field = table.schema.field(name)
            table = table.set_column(table.schema.get_field_index(name), field, pa.array(values, field.type))
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = Path(tmp.name) / "part_000.parquet"
        pq.write_table(table, path, row_group_size=1)
        pinned = verify.parquet_reference([path], 1, 2)
        pin = Path(tmp.name) / "pin.json"
        pin.write_text(json.dumps(dict(batch_rows=1, arrow_bytes=16 << 20, version=1, reference=pinned.result())))
        body = [{"String": ""}]
        values = []
        for key, kind, value, literal in (
            ("prefix", 4, "", ""), ("key", 4, "n", "="), ("value", 2, 200, ""), ("tail", 4, "", ""),
        ):
            body.extend([{"String": key}, {"Integer": kind}, "Empty", "Empty",
                         {"Integer": 0}, {"Integer": 0}, {"String": literal}])
            values.append(dict(key=key, key_strindex=0, value={"Integer" if kind == 2 else "String": value}))
        tagged = dict(arrow_row(source), body_json=json.dumps({"Array": body}),
                      event_name="searchbench.kv-uint.v1.warn", dropped_attributes_count=0)
        plain = dict(arrow_row(raw), event_name="", dropped_attributes_count=0)

        def observed(original, *, matches):
            tagged["attributes_json"] = json.dumps(values + [
                dict(key=k, key_strindex=0, value={"String": v}) for k, v in original
            ])
            argv = ["verify_readback.py", str(path), "--expected-rows", "2", "--declared-templates",
                    "--manifest", str(pin), "--source-workers", "2", "--arrow-workers", "2",
                    "--window-ns", "4000000000"]
            with (
                patch.dict(os.environ, ST_TOKEN="fixture"),
                patch("sys.argv", argv),
                patch("sys.stdout", new_callable=io.StringIO) as output,
                patch.object(verify.http.client, "HTTPConnection") as connection,
            ):
                connection.return_value.getresponse.return_value = Response(
                    ipc([plain, tagged], verify.DECLARED_SCHEMA))
                if matches:
                    verify.main()
                else:
                    with self.assertRaisesRegex(SystemExit, "differs"):
                        verify.main()
                path_sent = connection.return_value.request.call_args.args[1]
                self.assertEqual(parse_qs(urlsplit(path_sent).query)["columns"], [",".join(DECLARED_COLUMNS)])
                result = json.loads(output.getvalue())
            self.assertEqual(result["observed"], pinned.result())
            self.assertEqual(result["match"], matches)
            self.assertEqual(result["source_attribute_order_digest"] == result["reader_attribute_order_digest"],
                             matches)
            return result["template_input"]

        recovered = observed(pairs, matches=True)
        self.assertEqual(recovered["raw_rows"], 1)
        self.assertEqual(recovered["declared_rows"], 1)
        self.assertEqual(observed(pairs[::-1], matches=False), recovered)
        del values[0]
        with self.assertRaisesRegex(ValueError, "position"):
            observed(pairs, matches=True)

    def test_small_pinned_batches_bound_both_readers_without_changing_the_digest(self):
        with TemporaryDirectory() as root:
            path, pin = Path(root) / "part_000.parquet", Path(root) / "pin.json"
            pq.write_table(corpus(), path)
            expected = verify.parquet_reference([path], 1, 2).result()
            rows = [arrow_row(row) for row in expected_rows()]
            limits = {"batch_rows": 1, "arrow_bytes": 16 << 20}
            pin.write_text(json.dumps(dict(limits, version=1, reference=expected)))
            argv = ["verify_readback.py", str(path), "--expected-rows", "2", "--manifest", str(pin),
                    "--window-ns", "4000000000"]
            with (
                patch.dict(os.environ, ST_TOKEN="fixture"), patch("sys.argv", argv),
                patch("sys.stdout", new_callable=io.StringIO) as output,
                patch.object(pq.ParquetFile, "iter_batches", autospec=True,
                             side_effect=pq.ParquetFile.iter_batches) as iterate,
                patch.object(verify, "batch_rows", wraps=verify.batch_rows) as convert,
                patch.object(verify.http.client, "HTTPConnection") as connection,
            ):
                connection.return_value.getresponse.return_value = Response(ipc(rows))
                verify.main()
            report = json.loads(output.getvalue())
            self.assertEqual(iterate.call_args.kwargs["batch_size"], 1)
            self.assertEqual(report["conversion_limits"], limits)
            self.assertEqual(report["reference"], expected)
            self.assertEqual(report["observed"], expected)
            self.assertEqual([call.args[0].num_rows for call in convert.call_args_list], [1] * 4)

    def test_invalid_pin_and_excessive_map_entries_are_rejected_before_conversion(self):
        with TemporaryDirectory() as root:
            pin, path = Path(root) / "pin.json", Path(root) / "part_000.parquet"
            fields = dict(batch_rows=1, arrow_bytes=16 << 20, version=1, reference={"rows": 2})
            for key, value in (("batch_rows", True), ("batch_rows", 0), ("batch_rows", 65537),
                               ("arrow_bytes", 17 << 20), ("reference", {"rows": 3})):
                pin.write_text(json.dumps(dict(fields, **{key: value})))
                with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                    verify.conversion_limits(pin, 2, 32 << 20)
            table = corpus()
            field = table.schema.field("LogAttributes")
            maps = pa.array([[("a", "b")] * 262145, []], type=field.type)
            pq.write_table(table.set_column(table.schema.get_field_index(field.name), field, maps), path)
            with patch.object(verify, "batch_rows", wraps=verify.batch_rows) as convert:
                with self.assertRaisesRegex(ValueError, "single row"):
                    verify.parquet_reference([path], 1, 2)
                convert.assert_not_called()

    def test_wide_batches_are_split_before_python_conversion(self):
        table = pa.concat_tables([corpus()] * 16).combine_chunks()
        message = "x" * (520 << 10)
        table = table.set_column(table.schema.get_field_index("Body"), "Body", pa.array([message] * 32))
        self.assertGreater(table.nbytes, 16 << 20)
        rows = [arrow_row((*row[:7], message, *row[8:])) for row in expected_rows()]
        batch = pa.RecordBatch.from_pylist(rows * 16, schema=verify.ARROW_SCHEMA)
        with TemporaryDirectory() as root, patch.object(verify, "batch_rows", wraps=verify.batch_rows) as convert:
            path = Path(root) / "part_000.parquet"
            pq.write_table(table, path)
            expected = verify.parquet_reference([path], 1, 32)
            observed = verify.MultisetDigest()
            verify.add_arrow_rows(batch, observed)
            sizes = [call.args[0].nbytes for call in convert.call_args_list]
        self.assertEqual(observed.result(), expected.result())
        self.assertLessEqual(max(sizes), 16 << 20)

    def test_single_oversize_arrow_row_is_rejected_before_conversion(self):
        row = arrow_row(expected_rows()[0])
        row["message"] = "x" * (8 << 20)
        row["body_json"] = json.dumps({"String": row["message"]})
        batch = pa.RecordBatch.from_pylist([row], schema=verify.ARROW_SCHEMA)
        with patch.object(verify, "batch_rows", wraps=verify.batch_rows) as convert:
            with self.assertRaisesRegex(ValueError, "single row"):
                verify.add_arrow_rows(batch, verify.MultisetDigest())
            convert.assert_not_called()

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

    def test_worker_pool_finishes_one_http_window_before_opening_the_next(self):
        replies = [Response(ipc([arrow_row(row)])) for row in expected_rows()]
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "part_000.parquet"
            pq.write_table(corpus(), path)
            argv = ["verify_readback.py", str(path), "--expected-rows", "2",
                    "--arrow-workers", "2", "--window-ns", "1000000000"]
            with (
                patch.dict(os.environ, ST_TOKEN="fixture"),
                patch("sys.argv", argv),
                patch("sys.stdout", new_callable=io.StringIO) as output,
                patch.object(verify.http.client, "HTTPConnection") as connection,
            ):
                def check_previous_closed(*args, **kwargs):
                    if connection.call_count > 1:
                        self.assertTrue(replies[0].closed)

                connection.return_value.request.side_effect = check_previous_closed
                connection.return_value.getresponse.side_effect = replies
                verify.main()
                self.assertEqual(connection.call_count, 2)
                self.assertTrue(all(response.closed for response in replies))
                report = json.loads(output.getvalue())
        self.assertTrue(report["match"])
        self.assertEqual(report["arrow_streams"], 2)
        if os.name == "posix":
            self.assertGreaterEqual(report["arrow_client_cpu_seconds"], 0)
        else:
            self.assertIsNone(report["arrow_client_cpu_seconds"])

    def test_read_capacity_refusal_fails_without_retry_or_credited_rows(self):
        result = verify.MultisetDigest()
        reply = Response()
        reply.status = 429
        with patch.dict(os.environ, ST_TOKEN="fixture"), patch.object(verify.http.client, "HTTPConnection") as conn:
            conn.return_value.getresponse.return_value = reply
            with self.assertRaisesRegex(RuntimeError, "HTTP 429"):
                verify.scan_arrow({}, result, 1)
            conn.return_value.request.assert_called_once()
        self.assertTrue(reply.closed)
        self.assertEqual(result.rows, 0)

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

    def test_explicit_read_limit_checks_before_allocation_or_socket_io(self):
        response = io.BytesIO(b"untouched")
        with self.assertRaisesRegex(ValueError, "Unsupported Arrow"):
            verify.ArrowBody(response, 65 * 1024 * 1024)
        with patch.object(verify.pa, "allocate_buffer") as allocate:
            for mib in (32, 64):
                body = verify.ArrowBody(response, mib * 1024 * 1024)
                for size in (-1, mib * 1024 * 1024 + 1):
                    with self.assertRaisesRegex(ValueError, "Arrow read limit"):
                        body.read(size)
            allocate.assert_not_called()
        self.assertEqual(response.tell(), 0)

    def test_short_reads_fill_one_buffer_and_reject_truncation(self):
        size = 16_929_472  # Read requested by a 100M SearchBench stream.

        class Partial(Response):
            def readinto(self, view):
                self.max_request = max(len(view), getattr(self, "max_request", 0))
                return super().readinto(view[:4093])

        data = b"xyz!" * (size // 4 - 2) + verify.ARROW_END
        response = Partial(data)
        body = verify.ArrowBody(response, 32 * 1024 * 1024)
        result = body.read(size)
        self.assertIsInstance(result, pa.Buffer)
        self.assertTrue(result.equals(pa.py_buffer(data)))
        self.assertEqual(body.peak_read, size)
        self.assertLessEqual(response.max_request, verify.ARROW_READ_LIMIT)
        self.assertEqual(body.tail, verify.ARROW_END)
        with self.assertRaisesRegex(ValueError, "Truncated Arrow body"):
            verify.ArrowBody(Partial(data[:-1]), 32 * 1024 * 1024).read(size)

    def test_large_real_ipc_batch_is_hashed_inline_with_explicit_limit(self):
        source = expected_rows()[0]
        message = "x" * (8 * 1024 * 1024)
        source = (*source[:7], message, *source[8:])
        data = ipc([arrow_row(source)])
        with self.assertRaisesRegex(ValueError, "Arrow read limit"):
            read(data)
        observed, expected = verify.MultisetDigest(), verify.MultisetDigest()
        expected.add(source)
        with patch.dict(os.environ, ST_TOKEN="fixture"), patch.object(verify.http.client, "HTTPConnection") as conn:
            conn.return_value.getresponse.return_value = Response(data)
            with patch.object(verify, "ProcessPoolExecutor") as pool:
                peak = verify.scan_arrow({}, observed, 1, pool, 1, 32 * 1024 * 1024)
                pool.submit.assert_not_called()
        self.assertGreater(peak, verify.ARROW_READ_LIMIT)
        self.assertLessEqual(peak, 32 * 1024 * 1024)
        self.assertEqual(observed.result(), expected.result())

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
