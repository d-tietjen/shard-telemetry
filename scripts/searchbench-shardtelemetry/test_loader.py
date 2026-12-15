"""Deterministic literal fixtures. No corpus, server, cloud, clock or listener."""
from collections import Counter
from io import BytesIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import accounting
import stream
import verify_loader


def lines(rows):
    return BytesIO(b"".join(stream.line(row) for row in rows))


def attempt(**extra):
    return dict({
        "kind": "s3", "operation": "GET", "phase": "cold_verify", "component": "payload",
        "sent_bytes": 0, "received_bytes": 100, "useful_bytes": 73,
        "billable_transfer_bytes": 100, "retry": False, "failed": False, "billable_request": True,
    }, **extra)


def upload(**options):
    return attempt(operation="PUT", phase="flush", sent_bytes=7, received_bytes=0,
                   useful_bytes=7, billable_transfer_bytes=0, **options)


def inventory(observations, minimum=0, arm="declared", rows=1_000_000):
    rates = {
        "minimum_object_bytes": minimum, "bytes_per_unit": 1000,
        "per_1000": {"GET": "0.001", "PUT": "0.002", "HEAD": "0.001",
                     "MULTIPART_PART": "0.002", "MULTIPART_COMPLETE": "0.001"},
        "per_transfer_unit": "2", "per_storage_unit_month": "1",
    }
    return accounting.fold(lines(observations + [{
        "kind": "end", "run": "fixture", "source_id": "a" * 64, "complete": True,
        "records": len(observations), "scope_sha256": "b" * 64, "arm": arm, "receipt_sha256": "f" * 64,
    }]), rates, rows)


def artifacts(arm="declared", observations=None):
    ref = {"rows": 1000, "multiset_digest": "a" * 128, "min_timestamp_ns": 1, "max_timestamp_ns": 1}
    pin = dict(version=1, reference=ref, ordered_digest="c" * 64, source_id="a" * 64, query_sha256="d" * 64,
               batch_rows=4096, arrow_bytes=16 << 20, max_request_bytes=16 << 20,
               null_ids_as_absent={"trace_id": 0, "span_id": 0})
    cold = {"reference": ref, "observed": dict(ref), "match": True, "arrow_streams": 1}
    settings = dict(run="fixture", revision="a" * 40, tenant="t", region="us", shards=1, partitions=1,
                    ram=1 << 31, cpu_set="0,1", cores=1, profile="writer", linger_micros=250,
                    max_request_bytes=16 << 20, s3=True)
    protocol = verify_loader.PROTOCOL.get(arm)
    witness = dict(settings, arm=arm, fresh_reader=True, writer_stopped=True, load_workers=1, hardware="sample",
                   scope_sha256="b" * 64, manifest_sha256="e" * 64, receipt_sha256="f" * 64,
                   readback_sha256="2" * 64, costs_sha256="3" * 64, recovery_journal=bool(protocol))
    receipt = dict(pin, arm=arm, completed=True, eligible_for_cold_verification=True, input_rows=ref["rows"],
                   acknowledged_rows=ref["rows"], mapping={"changed_rows": 0, "transformed_fields": {}},
                   transfers=dict(negotiated_envelopes=0, partial_confirmed_rows=0, negotiated_columns=1,
                                  confirmed_ranges=1, otlp_body_bytes=12 if protocol == "OTLP" else 0),
                   submitted_batches=1, settings=settings, reads=None, through_last_ack_ns=10, through_flush_ns=20,
                   ack_boundary="otlp_acceptance" if protocol == "OTLP" else "durable_indexed",
                   ack={"p50_upper_ns": 4, "p99_upper_ns": 8})
    if observations is None:
        observations = [attempt(), upload()]
        if protocol:
            observations.append(attempt(kind="wire", phase="ingest", operation=protocol,
                                        sent_bytes=12, billable_request=False, billable_transfer_bytes=0))
    costs = inventory(observations + [{"kind": "object", "component": "payload", "bytes": 7}],
                      arm=arm, rows=ref["rows"])
    costs["settled_local"] = {"log": {"allocated_bytes": 4096}}
    return pin, receipt, cold, costs, witness


def ledger(report):
    header = {"kind": "pairs", **{key: report[key] for key in verify_loader.PAIR_KEYS}}
    result = {"status": "ok", "elapsed_ns": 17, "answers_verified": True, "answer_sha256": "b" * 64}
    return [header] + [dict(id=i, cold=dict(result), warm=dict(result), reference_sha256="b" * 64)
                       for i in range(1, 93)]


class LoaderTest(unittest.TestCase):
    def test_literal_pairs_preserve_duplicates_and_explicit_id_normalization(self):
        raw = [1, 1, None, "", 0, 9, "INFO", "α", "", "", "", "", "", [], [], [("k", "one"), ("k", "two")]]
        absent = Counter()
        row = stream.checked_row(raw, absent)
        self.assertEqual(json.loads(stream.line(row))[15], [["k", "one"], ["k", "two"]])
        self.assertEqual((row[2:4], dict(absent)), (["", ""], {"trace_id": 1}))
        self.assertIsNone(raw[2])
        for index, value in [(0, -1), (1, 1 << 63), (2, "A" * 32), (3, "0" * 16), (3, "abc"),
                             (4, 1 << 32), (5, False), (14, ["ab"]), (15, [("k", None)]), (15, [("k", 2)])]:
            with self.subTest(index=index, value=value), self.assertRaises(ValueError):
                stream.checked_row(raw[:index] + [value] + raw[index + 1:], Counter())
        with self.assertRaises(ValueError):
            stream.checked_row(raw + ["unmapped"], Counter())
        for names in (["a"], ["a", "a"], ["a", "b", "unknown"]):
            with self.assertRaises(ValueError):
                stream.check_columns(names, ["a", "b"])
        stream.check_columns(["b", "a"], ["a", "b"])
        with self.assertRaises(ValueError):
            stream.line("x" * (1 << 20))

    def test_attempts_include_heads_retries_failures_and_object_minimums(self):
        rows = [attempt(received_bytes=0, useful_bytes=0, billable_transfer_bytes=0, failed=True),
                attempt(retry=True),
                attempt(operation="HEAD", received_bytes=0, useful_bytes=0, billable_transfer_bytes=0),
                upload(),
                {"kind": "object", "component": "payload", "bytes": 7},
                {"kind": "object", "component": "payload", "bytes": 4}]
        raw = inventory(rows)
        billed = inventory(rows, 131072)
        self.assertEqual(raw["inventory"]["payload"]["billed_bytes"], 11)
        self.assertEqual(billed["inventory"]["payload"]["physical_bytes"], 11)
        self.assertEqual(billed["inventory"]["payload"]["billed_bytes"], 262144)
        self.assertEqual(billed["cold_verification_gets"], 1)
        gets = billed["physical_attempts"]["s3/cold_verify/payload/GET"]
        self.assertEqual([gets[k] for k in ("attempts", "failures", "retries", "overfetch")], [2, 1, 1, 27])
        self.assertEqual(billed["transfer_counts_by_byte_upper_bound"]["s3/cold_verify/payload/GET/received"][128], 1)
        self.assertEqual(billed["usd_per_million_rows"], {
            "requests": "0.000005", "transfer": "0.2", "settled_storage_per_month": "262.144",
        })

    def test_phase_costs_keep_recovery_verification_and_queries_out_of_ingestion(self):
        traffic = [attempt(phase=p) for p in sorted(accounting.PHASES)]
        costs = inventory(traffic + [upload(), {"kind": "object", "component": "payload", "bytes": 1}])
        self.assertEqual(costs["ingestion"]["counts"]["attempts"], 6)
        self.assertEqual(costs["ingestion"]["usd_per_million_rows"], {"requests": "0.000007", "transfer": "1"})
        self.assertEqual(costs["by_phase"]["recovery"]["usd_per_million_rows"]["transfer"], "0.2")
        self.assertEqual(costs["by_phase"]["query_warm"]["counts"]["overfetch"], 27)
        self.assertEqual(costs["all_phases"]["counts"]["attempts"], 13)
        self.assertEqual(costs["all_phases"]["usd_per_million_rows"], {"requests": "0.000014", "transfer": "2.4"})

    def test_missing_or_impossible_observations_are_never_assumed_zero(self):
        for source in (BytesIO(b"{}"), BytesIO(b"x" * 65537 + b"\n"), BytesIO(b'{"rows":1,"rows":2}\n')):
            with self.assertRaises(ValueError):
                list(accounting.records(source))
        for row in [attempt(useful_bytes=101), attempt(billable_transfer_bytes=-1),
                    attempt(retry=1), attempt(operation="LIST"), attempt()]:
            with self.assertRaises(ValueError):
                inventory([row])

    def test_gate_requires_independent_cold_service_and_exact_source(self):
        pin, receipt, cold, costs, witness = artifacts()
        self.assertTrue(verify_loader.check(pin, receipt, cold, costs, witness)["typed_readback"])
        receipt["reads"] = {"failures": 0, "nonempty_during_load": 1, "interval_ms": 100}
        self.assertTrue(verify_loader.check(pin, receipt, cold, costs, witness)["typed_readback"])
        for obj, key, new in [(witness, "fresh_reader", False), (costs, "cold_verification_gets", 0),
                              (receipt["reads"], "nonempty_during_load", 0), (receipt["reads"], "failures", 1),
                              (receipt, "ordered_digest", "different"), (receipt["mapping"], "changed_rows", 1),
                              (receipt["mapping"], "transformed_fields", {"severity_text": 1}),
                              (receipt, "arm", "native"), (costs, "physical_attempts", {}),
                              (costs, "settled_local", {}), (costs, "scope_sha256", "c" * 64),
                              (costs, "receipt_sha256", "c" * 64), (receipt, "submitted_batches", 0),
                              (witness, "ram", 2), (witness, "cores", 2), (witness, "load_workers", 2),
                              (receipt, "through_flush_ns", 9), (receipt["transfers"], "partial_confirmed_rows", 1),
                              (cold["observed"], "multiset_digest", "b" * 128)]:
            old, obj[key] = obj[key], new
            with self.subTest(key=key), self.assertRaises(ValueError):
                verify_loader.check(pin, receipt, cold, costs, witness)
            obj[key] = old

    def test_catalog_get_error_body_or_failed_wire_exchange_cannot_prove_delivery(self):
        part = dict(upload(), operation="MULTIPART_PART")
        complete = dict(upload(), operation="MULTIPART_COMPLETE")
        verify_loader.check(*artifacts(observations=[part, complete, attempt()]))
        for rows in [[upload(), attempt(component="catalog")], [upload(), attempt(useful_bytes=0)],
                     [upload(failed=True), attempt()], [upload(component="schema"), attempt()],
                     [part, attempt()], [part, dict(complete, failed=True), attempt()],
                     [upload(), attempt(failed=True), attempt(useful_bytes=0)]]:
            with self.assertRaises(ValueError):
                verify_loader.check(*artifacts(observations=rows))
        for arm in ("embedded", "logger-otlp", "native"):
            args = artifacts(arm)
            self.assertEqual(verify_loader.check(*args)["arm"], arm)
        for arm, operation in (("logger-otlp", "OTLP"), ("native", "NATIVE")):
            failed = attempt(kind="wire", phase="ingest", operation=operation, sent_bytes=8,
                             failed=True, billable_request=False)
            with self.assertRaises(ValueError):
                verify_loader.check(*artifacts(arm, [attempt(), upload(), failed]))
            if arm == "logger-otlp":
                with self.assertRaises(ValueError):
                    verify_loader.check(*artifacts(arm, [attempt(), upload(), failed, dict(failed, failed=False)]))

    def test_unchanged_legacy_hook_requires_exact_allowances_and_preserves_its_boundary(self):
        pin, _, cold, costs, witness = artifacts("legacy-otlp")
        raw = ("S3 settlement elapsed seconds: 0.500000\n"
               "batch limits: 4096 rows, 16777216 Arrow bytes, 16777216 OTLP bytes\n"
               "accepted batches: 1\nbatch acceptance p50 upper ns: 120\n"
               "batch acceptance p95 upper ns: 160\nbatch acceptance p99 upper ns: 180\n"
               "loaded rows: 1000\nload elapsed seconds: 0.100000\nrows per second: 10000.00\n")
        with TemporaryDirectory() as root:
            path = Path(root) / "legacy.txt"
            path.write_text(raw)
            receipt = verify_loader.legacy(path, pin)
            report = verify_loader.check(pin, receipt, cold, costs, witness)
            self.assertEqual(report["policy"]["ack_boundary"], "otlp_acceptance")
            self.assertEqual(report["delivery"]["through_flush_ns"], 500_000_000)
            self.assertEqual(report["delivery"]["p99_upper_ns"], 180)
            path.write_text(raw.replace("16777216 OTLP", "1024 OTLP"))
            with self.assertRaises(ValueError):
                verify_loader.legacy(path, pin)

    def test_witness_binds_exact_ledger_and_baseline_bytes(self):
        with TemporaryDirectory() as root:
            pairs, baseline = Path(root) / "pairs.jsonl", Path(root) / "baseline.json"
            report = verify_loader.check(*artifacts())
            pairs.write_bytes(lines(ledger(report)).getvalue())
            baseline.write_bytes(stream.line(report))
            witness = dict(pairs_sha256=stream.digest(pairs), compare_to_sha256=stream.digest(baseline))
            verify_loader.check_files(witness, pairs=pairs, compare_to=baseline)
            for path in [pairs, baseline]:
                original = path.read_bytes()
                path.write_bytes(original + b"\n")
                with self.assertRaises(ValueError):
                    verify_loader.check_files(witness, pairs=pairs, compare_to=baseline)
                path.write_bytes(original)

    def test_pair_ledger_binds_receipt_and_preserves_both_timings_and_diagnostics(self):
        admission = verify_loader.check(*artifacts())
        rows = ledger(admission)
        rows[1]["cold"] = {"status": "unsupported", "reason": "example"}
        rows[2]["cold"] = {"status": "timeout", "reason": "deadline", "elapsed_ns": 99}
        rows[3]["cold"] = {"status": "different", "reason": "membership", "elapsed_ns": 9,
                           "answer_sha256": "c" * 64}
        summary = verify_loader.pairs(lines(rows), admission)
        self.assertEqual(summary["counts"]["warm_ok"], 92)
        self.assertEqual(summary["verified_pairs"], list(range(4, 93)))
        self.assertEqual(summary["pairs"]["4"]["warm"]["elapsed_ns"], 17)
        self.assertEqual(summary["pairs"]["3"]["cold"], rows[3]["cold"])
        for bad in [rows[1:], rows[:-1], rows + [rows[-1]]]:
            with self.assertRaises(ValueError):
                verify_loader.pairs(lines(bad), admission)
        for key in verify_loader.PAIR_KEYS:
            with self.subTest(key=key), self.assertRaises(ValueError):
                verify_loader.pairs(lines([dict(rows[0], **{key: "other"})] + rows[1:]), admission)
        rows[4]["cold"]["answer_sha256"] = "a" * 64
        with self.assertRaises(ValueError):
            verify_loader.pairs(lines(rows), admission)

    def test_comparisons_require_identical_resources_and_disclose_durability(self):
        run = verify_loader.check(*artifacts())
        baseline = dict(verify_loader.check(*artifacts("native")), run="other", scope_sha256="1" * 64)
        comparison = verify_loader.compare(run, baseline, False)
        self.assertEqual(comparison["policy_differences"], {
            "recovery_journal": [True, False], "memory_policy": ["standalone-balanced", "writer"],
        })
        with self.assertRaises(ValueError):
            verify_loader.compare(run, baseline, True)
        baseline = dict(verify_loader.check(*artifacts("embedded")), run="other", scope_sha256="1" * 64)
        baseline["policy"]["latency_start"] = "protobuf_preparation"
        with self.assertRaises(ValueError):
            verify_loader.compare(run, baseline, True)
        baseline = dict(verify_loader.check(*artifacts("embedded")), run="other", scope_sha256="1" * 64)
        for item in [run, baseline]:
            item["query_outcomes"] = verify_loader.pairs(lines(ledger(item)), item)
        comparison = verify_loader.compare(run, baseline, True)
        self.assertEqual(len(comparison["comparable_pairs"]), 92)
        baseline["delivery"]["submitted_batches"] = 2
        with self.assertRaises(ValueError):
            verify_loader.compare(run, baseline, True)
        baseline["delivery"]["submitted_batches"] = 1
        baseline["query_outcomes"]["pairs"]["7"]["reference_sha256"] = "c" * 64
        with self.assertRaises(ValueError):
            verify_loader.compare(run, baseline, False)
        for key in ("rows", "query_sha256", "manifest_sha256", "resources", "read_interval_ms"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                verify_loader.compare(run, dict(baseline, **{key: "changed"}), False)
