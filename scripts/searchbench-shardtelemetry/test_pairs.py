"""Literal offline examples for the first/repeat collector, with no adapter or service."""
from contextlib import nullcontext
from hashlib import sha256
from io import BytesIO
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
        self.index = {"format": "adapter-v1", "independent": True, "run": "other",
                      "provenance_sha256": "0" * 64, "answers": {},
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
        with patch.object(pairs, "deadline", side_effect=lambda seconds: nullcontext()), \
             patch.object(pairs.time, "monotonic_ns", side_effect=range(1, 1000)):
            return pairs.collect(self.report, self.adapter, self.refs, pinned or digest(self.refs),
                                 {"cold": 15, "warm": 10}, self.output)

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
