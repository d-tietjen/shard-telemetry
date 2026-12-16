"""Literal offline examples for the first/repeat collector, with no adapter or service."""
from contextlib import contextmanager, nullcontext
from hashlib import sha256
from io import BytesIO, StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import collect_pairs as pairs
from stream import digest, identify, line
from test_loader import artifacts
import verify_loader as gate


def example(q):
    if q <= 32 or q >= 84:
        return 3, b"3\n"
    if 54 <= q <= 67:
        keys = ["INFO", None] if q == 67 else ["INFO"]
        return 1, line({"keys": keys, "count": 3})
    row = {"timestamp": 9, "message": "text", "resource_attributes_json": "[]"}
    row.update({"score": 1.5} if q <= 53 else {"severity_text": "INFO"})
    return 1, line(row)


class PairTest(unittest.TestCase):
    def setUp(self):
        scratch = TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.output = self.root / "capture"
        pin, receipt, cold, costs, witness = artifacts("embedded")
        self.reader = dict(ST_RUN_ID="fixture", ST_TENANT="t", ST_REVISION="a" * 40, ST_S3_REGION="us",
                           ST_CPU_SET="0,1", ST_MAX_RAM_BYTES=str(witness["engine_bytes"]), ST_SHARDS="1",
                           ST_TENANT_PARTITIONS="1", ST_S3_BUCKET="example", ST_S3_PREFIX="test",
                           ST_HTTP_PORT="32100", ST_TOKEN="fixture")
        env = patch.dict(pairs.os.environ, ST_RUNTIME_WORKERS="2", ST_READER_GRACE_SECONDS="600",
                         ST_FLUSH_TIMEOUT_SECONDS="600", SEARCHBENCH_COLD_TIMEOUT="15",
                         SEARCHBENCH_QUERY_TIMEOUT="10")
        env.start()
        self.addCleanup(env.stop)
        self.sql = {f"SELECT {i};": i for i in pairs.IDS}
        queries = self.root / "queries.sql"
        queries.write_text("".join(f"-- Q{q} task=literal\n{s}\n" for s, q in self.sql.items()))
        pin["query_sha256"] = digest(queries)
        corpus = self.root / "source"
        corpus.write_bytes(b"literal fixture")
        pin["files"] = identify([corpus])
        witness["scope_sha256"] = costs["scope_sha256"] = sha256(b"example\0test").hexdigest()
        self.args = SimpleNamespace(corpus=corpus, queries=queries)
        for key, data in (("manifest", pin), ("receipt", receipt), ("readback", cold), ("costs", costs)):
            if key == "costs":
                costs["receipt_sha256"] = witness["receipt_sha256"]
            path = self.root / key
            path.write_bytes(line(data))
            setattr(self.args, key, path)
            witness[key + "_sha256"] = digest(path)
        self.report = gate.check(pin, receipt, cold, costs, witness)
        self.args.witness, self.args.admission = self.root / "witness", self.root / "admission"
        self.args.witness.write_bytes(line(witness))
        self.args.admission.write_bytes(line(self.report))
        self.calls = []
        self.adapter = SimpleNamespace(query_map=lambda: self.sql, spec=lambda q: [("q", str(q))],
                                       perform=self.perform)
        self.refs = self.root / "references.json"
        self.provenance = self.root / "provenance.json"
        self.provenance.write_bytes(line({"generator": "fixture", "order": "source"}))
        self.index = {"format": "adapter-v1", "independent": True, "run": "other",
                      "provenance_sha256": digest(self.provenance), "answers": {},
                      **{k: self.report[k] for k in ("source_id", "rows", "query_sha256")}}
        for sql, q in self.sql.items():
            raw = example(q)[1]
            (self.root / f"Q{q:02d}.answer").write_bytes(raw)
            self.index["answers"][str(q)] = {"raw_sha256": sha256(raw).hexdigest(),
                                             "sql_sha256": sha256((sql + "\n").encode()).hexdigest()}
        self.refs.write_bytes(line(self.index))

    def perform(self, q, out):
        self.calls.append(q)
        rows, raw = example(q)
        if q == 1 and len(self.calls) == 1:
            rows, raw = 2, b"2\n"
        if q == 2:
            raise TimeoutError
        if q == 3:
            raise RuntimeError("Q03 HTTP 501: private response")
        if q == 4:
            raise RuntimeError("Q04 HTTP 429: private response")
        if q == 54:
            raw = b'{"count":3,"keys":["INFO"]}\n'
        out.write(raw[:1])
        out.write(raw[1:])
        return rows, 0.000123

    def collect(self, pinned=None):
        settings = pairs.reader_settings(self.report, dict(pairs.os.environ, **self.reader))
        with patch.object(pairs, "deadline", side_effect=lambda seconds: nullcontext()), \
             patch.object(pairs.time, "monotonic_ns", side_effect=range(1, 1000)):
            return pairs.collect(self.report, self.adapter, self.refs, pinned or digest(self.refs),
                                 settings, self.output)

    def test_pre_query_report_is_rebuilt_and_rechecked(self):
        # This suite has no BLAKE3 dependency. Only the part-identity function is substituted.
        with patch.object(pairs, "source_identity", return_value=self.report["source_id"]):
            self.assertEqual(pairs.admit(self.args), self.report)
            for key in ("scope_sha256", "run", "rows", "resources", "query_outcomes"):
                self.args.admission.write_bytes(line(dict(self.report, **{key: "different"})))
                with self.assertRaises(ValueError):
                    pairs.admit(self.args)
            self.args.admission.write_bytes(line(self.report))
            for path in (self.args.readback, self.args.receipt, self.args.corpus, self.args.queries):
                raw = path.read_bytes()
                path.write_bytes(raw + b"\n")
                with self.assertRaises(ValueError):
                    pairs.admit(self.args)
                path.write_bytes(raw)

    def test_reader_must_match_admitted_run_and_scope(self):
        self.assertEqual(pairs.reader_settings(self.report, self.reader), {"cold": 120, "warm": 120})
        for field in ("ST_S3_PREFIX", "ST_TENANT", "ST_CPU_SET", "ST_RUN_ID", "SEARCHBENCH_COLD_TIMEOUT"):
            with self.assertRaises(ValueError):
                pairs.reader_settings(self.report, dict(self.reader, **{field: "different"}))

    def test_reader_uses_admitted_engine_budget_without_granting_the_loader_reserve(self):
        host = dict(self.reader, ST_MAX_RAM_BYTES=str(self.report["resources"]["ram"]))
        with self.assertRaisesRegex(ValueError, "settings differ"):
            pairs.reader_settings(self.report, host)
        # Only historical admissions predate the split. They compare with each other.
        prior = dict(self.report, resources=dict(self.report["resources"]))
        del prior["resources"]["engine_bytes"]
        self.assertEqual(pairs.reader_settings(prior, host), {"cold": 120, "warm": 120})
        with self.assertRaisesRegex(ValueError, "settings differ"):
            pairs.reader_settings(prior, self.reader)

    def test_last_reference_and_all_ids_checked_before_first_attempt(self):
        with self.assertRaises(ValueError):
            self.collect("0" * 64)
        for key, value in (("run", "fixture"), ("independent", False), ("rows", 42), ("answers", {})):
            self.refs.write_bytes(line(dict(self.index, **{key: value})))
            with self.assertRaises(ValueError):
                self.collect()
        self.refs.write_bytes(line(self.index))
        final = self.root / "Q92.answer"
        final.write_bytes(b"4\n")
        with self.assertRaises(ValueError):
            self.collect()
        final.write_bytes(b"3\n")
        self.sql.pop("SELECT 92;")
        with self.assertRaises(ValueError):
            self.collect()
        self.assertFalse(self.calls)
        self.assertFalse(self.output.exists())

    def test_exact_projection_ties_types_and_bounds(self):
        _, raw = example(33)
        other = raw.replace(b"text", b"other")
        self.assertNotEqual(pairs.answer(33, BytesIO(raw + other)), pairs.answer(33, BytesIO(other + raw)))
        self.assertEqual(pairs.answer(33, BytesIO(raw * 2))[1], 2)
        for q, invalid in ((1, b""), (1, b"00\n"), (2, b"2\n3\n"), (33, raw[:-1]), (33, raw * 101),
                           (33, raw.replace(b"1.5", b"NaN")), (68, raw), (67, example(54)[1]),
                           (54, b'{"count":1,"keys":[null],"count":1}\n')):
            with self.assertRaises(ValueError):
                pairs.answer(q, BytesIO(invalid))
        with patch.object(pairs, "ANSWER_BYTES", 2):
            out = pairs.Capture()
            out.write(b"ab")
            with self.assertRaises(BufferError):
                out.write(b"c")
            self.assertEqual(out.getvalue(), b"ab")

    def test_generator_record_must_match_before_any_query(self):
        self.provenance.write_bytes(line({"generator": "replacement"}))
        with self.assertRaisesRegex(ValueError, "provenance"):
            self.collect()
        self.assertFalse(self.calls)
        self.assertFalse(self.output.exists())

    def test_admission_binds_manifest_plan_and_each_answer_capture(self):
        collection = self.collect()
        path = self.output / "pairs.jsonl"
        with self.assertRaisesRegex(ValueError, "references"):
            gate.pairs_file(path, self.report)
        summary = gate.pairs_file(path, self.report, self.refs)
        for key in ("inputs_sha256", "references_sha256", "reader_policy"):
            self.assertEqual(summary["collection"][key], collection[key])
        self.assertEqual(collection["reader_policy"], {
            "deadlines_seconds": {"cold": 15, "warm": 10}, "runtime_workers": 2,
            "reader_grace_seconds": 600, "flush_timeout_seconds": 600,
        })
        for file in (self.refs, self.provenance, self.root / "Q92.answer", self.output / "inputs.jsonl",
                     self.output / "Q01.cold", self.output / "Q02.warm", self.output / "Q92.warm"):
            raw = file.read_bytes()
            file.write_bytes(raw + b"\n")
            with self.subTest(file=file.name), self.assertRaises(ValueError):
                gate.pairs_file(path, self.report, self.refs)
            file.write_bytes(raw)

        # Replacing the recorded raw digest cannot reconcile a changed canonical answer.
        ledger = path.read_bytes().splitlines(keepends=True)
        header = json.loads(ledger[0])
        del header["collection"]
        with self.assertRaisesRegex(ValueError, "collector evidence"):
            gate.pairs(BytesIO(line(header) + b"".join(ledger[1:])), self.report)
        row = json.loads(ledger[92])
        (self.output / "Q92.warm").write_bytes(b"4\n")
        row["warm"]["raw_sha256"] = digest(self.output / "Q92.warm")
        path.write_bytes(b"".join(ledger[:-1]) + line(row))
        with self.assertRaisesRegex(ValueError, "canonical"):
            gate.pairs_file(path, self.report, self.refs)

    def test_comparison_refuses_another_generator_even_when_results_match(self):
        self.collect()
        summary = gate.pairs_file(self.output / "pairs.jsonl", self.report, self.refs)
        other = dict(summary, collection=dict(summary["collection"], references_sha256="b" * 64))
        baseline = dict(self.report, run="earlier", scope_sha256="b" * 64, query_outcomes=other)
        with self.assertRaisesRegex(ValueError, "reference"):
            gate.compare(dict(self.report, query_outcomes=summary), baseline, False)

    def test_comparison_refuses_different_reader_limits_with_identical_answers(self):
        self.collect()
        summary = gate.pairs_file(self.output / "pairs.jsonl", self.report, self.refs)
        baseline = dict(self.report, run="earlier", scope_sha256="b" * 64, query_outcomes=summary)
        for field, value in (("SEARCHBENCH_COLD_TIMEOUT", "16"), ("SEARCHBENCH_QUERY_TIMEOUT", "9"),
                             ("ST_RUNTIME_WORKERS", "3"), ("ST_READER_GRACE_SECONDS", "601"),
                             ("ST_FLUSH_TIMEOUT_SECONDS", "60")):
            with self.subTest(setting=field), patch.dict(pairs.os.environ, {field: value}):
                self.output = self.root / field
                self.calls.clear()
                self.collect()
                other = gate.pairs_file(self.output / "pairs.jsonl", self.report, self.refs)
                self.assertEqual(summary["pairs"], other["pairs"])
                with self.assertRaisesRegex(ValueError, "reader"):
                    gate.compare(dict(self.report, query_outcomes=other), baseline, False)

    def test_reader_controls_are_required_before_collection_and_on_replay(self):
        for field, value in (("ST_RUNTIME_WORKERS", ""), ("ST_RUNTIME_WORKERS", "0"),
                             ("ST_READER_GRACE_SECONDS", "20"), ("ST_FLUSH_TIMEOUT_SECONDS", "86401")):
            with self.subTest(setting=field), patch.dict(pairs.os.environ, {field: value}), \
                 self.assertRaises(ValueError):
                self.collect()
        with self.assertRaisesRegex(ValueError, "deadlines differ"):
            pairs.collect(self.report, self.adapter, self.refs, digest(self.refs),
                          {"cold": 14, "warm": 10}, self.output)
        self.assertEqual(self.calls, [])
        self.assertFalse(self.output.exists())

        self.collect()
        summary = gate.pairs_file(self.output / "pairs.jsonl", self.report, self.refs)
        policy = summary["collection"].pop("reader_policy")
        with self.assertRaisesRegex(ValueError, "collector evidence"):
            gate.checked_pairs(summary)
        for changes in ({"runtime_workers": True}, {"flush_timeout_seconds": 0},
                        {"reader_grace_seconds": 20}, {"deadlines_seconds": {"cold": 15}},
                        {"deadlines_seconds": {"cold": "15", "warm": 10}}):
            summary["collection"]["reader_policy"] = dict(policy, **changes)
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                gate.checked_pairs(summary)

    def test_default_reader_controls_match_the_explicit_settings(self):
        default = pairs.reader_policy({"ST_RUNTIME_WORKERS": "2"})
        self.assertEqual(default, pairs.reader_policy({
            "ST_RUNTIME_WORKERS": "2", "ST_FLUSH_TIMEOUT_SECONDS": "600",
            "ST_READER_GRACE_SECONDS": "600", "SEARCHBENCH_COLD_TIMEOUT": "120",
            "SEARCHBENCH_QUERY_TIMEOUT": "120",
        }))

    def test_admission_command_replays_the_collection_using_the_pinned_ledger(self):
        self.collect()
        ledger = self.output / "pairs.jsonl"
        witness = json.loads(self.args.witness.read_bytes())
        witness["pairs_sha256"] = digest(ledger)
        self.args.witness.write_bytes(line(witness))
        sources = ("corpus", "manifest", "receipt", "readback", "costs", "witness")
        args = ["verify_loader.py", *(str(getattr(self.args, k)) for k in sources),
                "--queries", str(self.args.queries), "--pairs", str(ledger), "--references", str(self.refs)]
        with patch("sys.argv", args), patch("sys.stdout", new_callable=StringIO) as output, \
             patch.object(gate, "source_identity", return_value=self.report["source_id"]):
            gate.main()
            report = json.loads(output.getvalue())
            self.assertEqual(report["pairs_sha256"], digest(ledger))
            self.assertEqual(report["query_outcomes"]["verified_pairs"], list(range(5, 93)))
            ledger.write_bytes(ledger.read_bytes() + b"\n")
            with self.assertRaisesRegex(ValueError, "digest mismatch for pairs"):
                gate.main()

    def test_real_digests_mixed_outcomes_and_unavailable_reference(self):
        last = self.index["answers"]["92"]
        del last["raw_sha256"]
        last["unavailable"] = "independent join unavailable"
        self.refs.write_bytes(line(self.index))
        summary = self.collect()
        self.assertEqual(self.calls, [q for q in pairs.IDS for _ in range(2)])
        ledger = self.output / "pairs.jsonl"
        self.assertEqual(summary["pairs_sha256"], digest(ledger))
        with ledger.open("rb") as source:
            checked = gate.pairs(source, self.report)
        self.assertEqual(checked, gate.pairs_file(ledger, self.report, self.refs))
        self.assertEqual(checked["verified_pairs"], list(range(5, 92)))
        results = checked["pairs"]
        self.assertEqual(results["1"]["cold"]["status"], "different")
        self.assertEqual(results["1"]["cold"]["answer_sha256"], sha256(b"2\n").hexdigest())
        self.assertEqual(results["1"]["warm"]["elapsed_ns"], 123000)
        self.assertEqual(results["2"]["cold"]["status"], "timeout")
        self.assertEqual(results["3"]["warm"]["status"], "unsupported")
        self.assertEqual(results["4"]["cold"]["reason"], "HTTP 429")
        self.assertEqual(results["92"]["cold"]["status"], "failed")
        self.assertNotIn(b"private response", ledger.read_bytes())
        self.assertEqual((self.output / "Q01.cold").read_bytes(), b"2\n")
        self.assertEqual(json.loads((self.output / "inputs.jsonl").read_bytes().splitlines()[0])["id"], 1)
        with self.assertRaises(FileExistsError):
            self.collect()
        self.assertEqual(len(self.calls), 184)

    def test_invalid_time_or_row_count_cannot_score(self):
        self.adapter.perform = lambda q, out: (1, 0)
        with self.assertRaises(ValueError):
            self.collect()
        self.assertFalse((self.output / "pairs.jsonl").exists())
        with patch.object(pairs, "deadline", return_value=nullcontext()):
            def bad_count(q, out):
                out.write(b"2\n")
                return 9, 0.01
            result = pairs.attempt({"id": 1}, "cold", 1, bad_count, self.output)
            self.assertEqual(result["status"], "failed")

    def test_start_once_per_pair_and_keep_reader_policy_separate(self):
        launches = []
        binary = digest(self.args.manifest)

        @contextmanager
        def launch(q, output, timeout):
            self.assertEqual((output, timeout), (self.output, 15))
            self.assertEqual(len(self.calls), 2 * (q - 1))
            launches.append(q)
            receipt = {"ready_ns": 111}
            yield receipt
            self.assertEqual(self.calls[-2:], [q, q])
            capture = output / f"Q{q:02d}.s3.jsonl"
            capture.write_bytes(line(dict(kind="s3_client", index=1, operation="GET", retry=False,
                                           submitted_body_bytes=0, polled_body_bytes=q, status=200,
                                           body="complete", outcome="ok")) +
                                line(dict(kind="s3_client_end", records=1)))
            receipt.update(shutdown_ns=777, s3_sha256=digest(capture))

        with patch.object(pairs, "fresh_reader", side_effect=launch), \
             patch.dict(pairs.os.environ, ST_BINARY=str(self.args.manifest)):
            summary = pairs.collect(self.report, self.adapter, self.refs, digest(self.refs),
                                    {"cold": 15, "warm": 10}, self.output, binary)
        self.assertEqual(launches, list(pairs.IDS))
        self.assertEqual(summary["reader_binary_sha256"], binary)
        ledger = (self.output / "pairs.jsonl").read_bytes().splitlines(keepends=True)
        admitted = gate.pairs(BytesIO(b"".join(ledger)), self.report)
        self.assertEqual(gate.pairs_file(self.output / "pairs.jsonl", self.report, self.refs), admitted)
        (self.output / "Q01.s3.jsonl").write_bytes((self.output / "Q02.s3.jsonl").read_bytes())
        with self.assertRaisesRegex(ValueError, "client capture"):
            gate.pairs_file(self.output / "pairs.jsonl", self.report, self.refs)
        self.assertEqual(admitted["pairs"]["1"]["reader"]["ready_ns"], 111)
        self.assertEqual(admitted["pairs"]["92"]["reader"]["shutdown_ns"], 777)
        self.assertEqual(admitted["pairs"]["5"]["cold"]["elapsed_ns"], 123000)
        self.assertEqual(admitted["verified_pairs"], list(range(5, 93)))
        for changes in (None, {"ready_ns": 0}, {"s3_sha256": ""}, {"shutdown_ns": False}):
            tail = json.loads(ledger[-1])
            if changes is None:
                del tail["reader"]
            else:
                tail["reader"].update(changes)
            with self.assertRaises(ValueError):
                gate.pairs(BytesIO(b"".join(ledger[:-1]) + line(tail)), self.report)

        baseline = dict(self.report, run="earlier", scope_sha256="b" * 64)
        now = dict(self.report, query_outcomes=admitted)
        external = {"pairs": {q: {k: v for k, v in p.items() if k != "reader"}
                              for q, p in admitted["pairs"].items()},
                    "verified_pairs": admitted["verified_pairs"], "counts": admitted["counts"],
                    "collection": admitted["collection"]}
        for prior in (external, dict(admitted, reader_binary_sha256="e" * 64)):
            with self.assertRaisesRegex(ValueError, "reader"):
                gate.compare(now, dict(baseline, query_outcomes=prior), False)
        comparison = gate.compare(now, dict(baseline, query_outcomes=admitted), False)
        self.assertEqual(comparison["comparable_pairs"], list(range(5, 93)))

    def test_incomplete_reader_shutdown_keeps_only_partial_ledger(self):
        @contextmanager
        def interrupted(q, output, timeout):
            yield {"ready_ns": 5}
            raise RuntimeError("reader did not finish")

        with patch.object(pairs, "fresh_reader", side_effect=interrupted), \
             self.assertRaisesRegex(RuntimeError, "reader did not finish"):
            pairs.collect(self.report, self.adapter, self.refs, digest(self.refs),
                          {"cold": 15, "warm": 10}, self.output, "a" * 64)
        self.assertEqual(self.calls, [1, 1])
        self.assertTrue((self.output / "pairs.partial").exists())
        self.assertFalse((self.output / "pairs.jsonl").exists())

    def test_server_replacement_invalidates_the_run(self):
        @contextmanager
        def launch(q, output, timeout):
            yield {"ready_ns": 1, "shutdown_ns": 1, "s3_sha256": "d" * 64}
            if q == 92:
                self.args.manifest.write_bytes(b"replacement")

        with patch.object(pairs, "fresh_reader", side_effect=launch), \
             patch.dict(pairs.os.environ, ST_BINARY=str(self.args.manifest)), \
             self.assertRaisesRegex(ValueError, "reader binary changed"):
            pairs.collect(self.report, self.adapter, self.refs, digest(self.refs),
                          {"cold": 15, "warm": 10}, self.output, digest(self.args.manifest))
        self.assertTrue((self.output / "pairs.partial").exists())
        self.assertFalse((self.output / "pairs.jsonl").exists())
