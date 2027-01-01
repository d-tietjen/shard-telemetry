"""Offline verification contracts, never benchmark output."""
from importlib.util import find_spec
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

import adapter


def run_guard_fixture(action, directory):
    """Run in a fresh interpreter with a real, independently blocking child."""
    owner = os.pidfd_open(os.getpid())
    output = Path(directory)

    def blocked(candidate):
        # Interrupt only after the worker has staged a complete result.
        json.dump({"queries": [dict(number=1, status="verified", startup=1,
                                    cpu_ns=[1] * 3, seconds=[0.5] * 3)]}, candidate)
        candidate.flush()
        if (output / "report.json").exists():
            raise AssertionError("published before worker exit")
        if action == "success":
            return
        child = subprocess.Popen([
            sys.executable, "-B", "-c",
            "import os, signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
            "print(os.getpgrp(), flush=True); time.sleep(8)",
        ], stdout=subprocess.PIPE)
        group = int(child.stdout.readline())
        print(os.getpid(), child.pid, group, flush=True)
        if action == "orphan":
            return  # Exit zero with a child still running.
        if action == "worker":
            os._exit(17)
        if action in {"term", "owner"}:
            signal.pidfd_send_signal(owner, signal.SIGTERM if action == "term" else signal.SIGKILL)
        child.wait()

    return adapter.run_and_publish(output, 1 if action == "timeout" else 6, blocked)


class Verification(unittest.TestCase):
    def test_guard_reaps_own_group_on_timeout_interruption_or_abrupt_exit(self):
        for action in ("success", "timeout", "term", "worker", "orphan", "owner"):
            with self.subTest(action=action), TemporaryDirectory() as tmp:
                output = Path(tmp) / "run"
                run = subprocess.run([
                    sys.executable, "-B", "-c",
                    "import sys, test_adapter; sys.exit(0 if test_adapter.run_guard_fixture(*sys.argv[1:]) else 1)",
                    action, str(output),
                ], cwd=Path(__file__).parent, capture_output=True, text=True,
                    start_new_session=True, timeout=4)
                expected = {"success": 0, "owner": -signal.SIGKILL}.get(action, 1)
                self.assertEqual(run.returncode, expected, run.stderr)
                if action == "success":
                    self.assertEqual([p.name for p in output.iterdir()], ["report.json"])
                    report = json.loads((output / "report.json").read_text())
                    self.assertEqual(report["queries"][0]["seconds"], [0.5] * 3)
                    continue
                self.assertFalse((output / "report.json").exists())
                if action == "owner":
                    self.assertEqual(list(output.iterdir()), [])
                else:
                    self.assertEqual([p.name for p in output.iterdir()], ["failure.json"])
                    diagnostic = json.loads((output / "failure.json").read_text())
                    self.assertIn("failure", diagnostic)
                    self.assertEqual(diagnostic["queries"][0]["status"], "failed")
                    self.assertEqual(diagnostic["queries"][0]["seconds"], [None] * 3)
                    self.assertNotIn("cpu_ns", diagnostic["queries"][0])
                    self.assertNotIn("startup", diagnostic["queries"][0])
                worker, child, group = map(int, run.stdout.split())
                self.assertEqual(worker, group)
                for pid in (worker, child):
                    self.assertFalse(Path(f"/proc/{pid}").exists(), f"unreaped PID {pid}")

    def test_existing_report_is_never_reused(self):
        with TemporaryDirectory() as tmp, patch.object(adapter, "supervise") as supervise:
            output = Path(tmp)
            report = output / "report.json"
            report.write_text("previous run")
            with self.assertRaisesRegex(FileExistsError, "no results belong to this run"):
                adapter.run_and_publish(output, 1, None)
            supervise.assert_not_called()
            self.assertEqual(report.read_text(), "previous run")

    def test_raw_epoch_units_and_binary_text(self):
        for field in ("EventTime", "ClientEventTime", "LocalEventTime"):
            for raw in (-9_223_372_036, -1, 0, 1_373_835_627, 9_223_372_036):
                self.assertEqual(adapter.source_value(field, raw), raw * 1_000_000_000)
            for raw in (-9_223_372_037, 9_223_372_037, None, True, 0.5):
                with self.assertRaises(ValueError):
                    adapter.source_value(field, raw)
        for raw in (-(1 << 31), -1, 15_900, (1 << 31) - 1):
            self.assertEqual(adapter.source_value("EventDate", raw), raw)
        for raw in (-(1 << 31) - 1, 1 << 31, False):
            with self.assertRaises(ValueError):
                adapter.source_value("EventDate", raw)
        self.assertEqual(adapter.source_value("Title", "a雪".encode()), "a雪")
        for raw in (b"\xff", None):
            with self.assertRaises(ValueError):
                adapter.source_value("Title", raw)

    @unittest.skipUnless(find_spec("duckdb") and find_spec("pyarrow"),
                         "the physical Parquet check needs DuckDB and PyArrow")
    @patch.object(adapter, "ROWS", 1)
    def test_physical_parquet_conversion_and_independent_sql(self):
        import duckdb
        import pyarrow as pa
        import pyarrow.parquet as pq

        fields = {"EventTime": ("TIMESTAMP", 1_373_835_627), "ClientEventTime": ("TIMESTAMP", -1),
                  "LocalEventTime": ("TIMESTAMP", 0), "EventDate": ("DATE", -1),
                  "Title": ("VARCHAR", "雪".encode())}
        fields.update({f"col{i}": ("INTEGER", i) for i in range(100)})
        expected = [1_373_835_627_000_000_000, -1_000_000_000, 0, -1, "雪", *range(100)]
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "duckdb").mkdir()
            ddl = ", ".join(f"{name} {sql}" for name, (sql, _) in fields.items())
            (root / "duckdb/create.sql").write_text(f"CREATE TABLE hits ({ddl})")
            path = root / "fixture.parquet"

            def write_fixture(kind, days):
                columns = {name: [raw] for name, (_, raw) in fields.items()}
                columns["EventDate"] = pa.array([days], type=kind)
                columns["EventTime"] = pa.array([1_373_835_627], type=pa.int32())
                pq.write_table(pa.table(columns), path)

            for kind, days in ((pa.int16(), -1), (pa.int32(), 15_900), (pa.int64(), -1),
                               (pa.uint16(), 15_900), (pa.uint32(), 15_900), (pa.uint64(), 15_900)):
                with self.subTest(kind=kind, days=days):
                    write_fixture(kind, days)
                    expected[3] = days
                    source = io.BytesIO()
                    adapter.write_source(path, list(fields), source)
                    self.assertEqual(json.loads(source.getvalue()), expected)
                    db, tags, statement = adapter.reference(path, root, root / "spill", 64, 16)
                    try:
                        self.assertEqual(tags[:5], ["Int64", "Int64", "Int64", "Int32", "String"])
                        self.assertEqual(list(adapter.reference_rows(db, statement)), [(0, *expected)])
                        minute = db.execute("SELECT date_trunc('minute', EventTime) FROM hits").fetchone()
                        self.assertEqual(adapter.canonical(minute[0]), 1_373_835_627 // 60 * 60 * 10**9)
                    finally:
                        db.close()

            for kind, days in ((pa.int64(), -(1 << 31) - 1), (pa.int64(), 1 << 31),
                               (pa.uint32(), 1 << 31), (pa.uint64(), (1 << 64) - 1)):
                with self.subTest(kind=kind, days=days):
                    write_fixture(kind, days)
                    with self.assertRaisesRegex(ValueError, "epoch days"):
                        adapter.write_source(path, list(fields), io.BytesIO())
                    db, _, statement = adapter.reference(path, root, root / "spill", 64, 16)
                    try:
                        with self.assertRaises(duckdb.ConversionException):
                            db.execute(statement).fetchall()
                    finally:
                        db.close()

            write_fixture(pa.float64(), 0.5)
            with self.assertRaisesRegex(ValueError, "epoch days"):
                adapter.write_source(path, list(fields), io.BytesIO())
            with self.assertRaisesRegex(ValueError, "integer epoch values"):
                adapter.reference(path, root, root / "spill", 64, 16)

    def test_all_positions_and_types_must_match(self):
        tags = ["Int64", "String"]
        expected = (1, -(1 << 63), "same")
        cells = [{"Int64": expected[1]}, {"String": "same"}]
        adapter.check_row(1, expected, [1, cells], tags)
        for actual in ([0, cells], [1, cells[:1]], [1, cells[::-1]],
                       [1, [{"UInt64": expected[1]}, cells[1]]],
                       [1, [cells[0], {"String": "different"}]]):
            with self.assertRaises(ValueError):
                adapter.check_row(1, expected, actual, tags)

    @patch.object(adapter, "ROWS", 2)
    def test_duplicate_multiplicity_and_alignment(self):
        def verify(*ordinals):
            stream = "".join(json.dumps([n, [{"Int32": 5}]]) + "\n" for n in ordinals)
            return adapter.verify([(0, 5), (1, 5)], io.StringIO(stream), ["Int32"])

        self.assertEqual(verify(0, 1), 2)
        for ordinals in ((0,), (0, 0), (0, 1, 1), (1, 0)):
            with self.assertRaises(ValueError):
                verify(*ordinals)

    def test_tie_break_precedes_offset(self):
        self.assertEqual(
            adapter.reference_sql(39, "ORDER BY PageViews DESC LIMIT 10 OFFSET 1000;"),
            "ORDER BY PageViews DESC, min(file_row_number) LIMIT 10 OFFSET 1000;",
        )
        self.assertEqual(adapter.reference_sql(18, "GROUP BY a LIMIT 10;"),
                         "GROUP BY a ORDER BY min(file_row_number) LIMIT 10;")
        self.assertEqual(adapter.reference_sql(27, "ORDER BY t, p LIMIT 10;"),
                         "ORDER BY t, p, file_row_number LIMIT 10;")

    def test_coverage_and_incomplete_or_wrong_trials(self):
        attempts = set(range(1, 44)) - set(adapter.UNSUPPORTED)
        self.assertEqual(attempts, {1, 2, 3, 5, 6, 7, 8, 13, 15, 16, 17, 18, 20, 25,
                                    26, 27, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 42, 43})
        answer = [["a", 2], ["b", 2]]
        trial = dict(answer=answer, seconds=0.1, startup=1, cpu_ns=1, peak_rss_kib=1)
        self.assertEqual(adapter.trials(13, answer, [trial] * 3)["status"], "verified")
        for last in ([], [trial, trial], [dict(trial, answer=answer[::-1])],
                     [dict(trial, peak_rss_kib=None)], [dict(trial, peak_rss_kib=0)],
                     [dict(trial, seconds=float("nan"))], [dict(trial, startup=-1)]):
            row = adapter.trials(13, answer, [trial, trial, *last])
            self.assertEqual(row["seconds"], [None] * 3)
        self.assertFalse(adapter.same_answer([[True]], [[1]]))
        self.assertFalse(adapter.same_answer([[42.0]], [[42]]))
        for status in ("unsupported", "capacity", "timeout", "mismatch", "failed", "not_run"):
            self.assertEqual(adapter.outcome(1, status, "reason")["seconds"], [None] * 3)

    def test_unreadable_or_changed_final_input_invalidates_all_observations(self):
        for result in ("changed", OSError("read failure")):
            report = {"queries": [dict(number=1, status="verified", startup=1,
                                       cpu_ns=[1] * 3, seconds=[0.5] * 3),
                                  adapter.outcome(4, "unsupported", "unavailable")]}
            with patch.object(adapter, "sha256", side_effect=[result]):
                with self.assertRaises((OSError, ValueError)):
                    adapter.final_check(report, None, "pinned")
            first, second = report["queries"]
            self.assertEqual(first["status"], "failed")
            self.assertEqual(first["seconds"], [None] * 3)
            self.assertNotIn("startup", first)
            self.assertNotIn("cpu_ns", first)
            self.assertEqual(second["status"], "unsupported")

    @patch.object(adapter, "Timer")
    @patch.object(adapter.subprocess, "Popen")
    def test_reader_timing_starts_before_launch_and_covers_all_responses(self, popen, timer):
        process = popen.return_value.__enter__.return_value
        process.stdin = io.BytesIO()
        process.stdout = io.BytesIO(b"ready\n" + b"{}\n" * 3)
        process.wait.return_value = 0
        with patch.object(adapter.time, "monotonic", side_effect=range(10)):
            records = adapter.query_process(["reader"], 20)
        timer.assert_called_once_with(19, process.kill)
        self.assertEqual(process.stdin.getvalue(), b"\x01" * 3)
        self.assertEqual(records, [dict(startup=2, seconds=1)] * 3)

    @patch.object(adapter, "Timer")
    @patch.object(adapter.subprocess, "Popen")
    def test_reader_timeout_and_capacity_are_distinct(self, popen, _timer):
        process = popen.return_value.__enter__.return_value
        process.poll.return_value = None
        for timeout, error in ((2, subprocess.TimeoutExpired), (20, BufferError)):
            process.stdin = io.BytesIO()
            process.stdout = io.BytesIO(b"ready\ncapacity\n")
            with patch.object(adapter.time, "monotonic", side_effect=range(6)):
                with self.assertRaises(error):
                    adapter.query_process(["reader"], timeout)
        self.assertEqual(process.kill.call_count, 2)
        self.assertEqual(process.wait.call_count, 2)
