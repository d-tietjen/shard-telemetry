"""Tiny deterministic checks. No Parquet input, receiver, timings or network."""
from io import BytesIO
import json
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


def inventory(observations, minimum):
    rates = {
        "minimum_object_bytes": minimum, "bytes_per_unit": 1000,
        "per_1000": {"GET": "0.001", "PUT": "0.002", "HEAD": "0.001"},
        "per_transfer_unit": "2", "per_storage_unit_month": "1",
    }
    return accounting.fold(lines(observations + [{
        "kind": "end", "run": "fixture", "source_id": "source", "complete": True,
        "records": len(observations),
    }]), rates, 1_000_000)


class LoaderTest(unittest.TestCase):
    def test_literal_pairs_keep_duplicates_and_reject_non_string_values(self):
        raw = [1, 1, None, "", 0, 9, "INFO", "α", "", "", "", "", "", [], [], [("k", "one"), ("k", "two")]]
        self.assertEqual(json.loads(stream.line(stream.checked_row(raw)))[15], [["k", "one"], ["k", "two"]])
        for value in [None, 2, False, []]:
            raw[-1] = [("k", value)]
            with self.assertRaises(ValueError):
                stream.checked_row(raw)
        with self.assertRaises(ValueError):
            stream.line("x" * (1 << 20))

    def test_attempts_include_heads_retries_failures_and_object_minimums(self):
        rows = [attempt(received_bytes=0, useful_bytes=0, billable_transfer_bytes=0, failed=True),
                attempt(retry=True),
                attempt(operation="HEAD", received_bytes=0, useful_bytes=0, billable_transfer_bytes=0),
                attempt(phase="flush", operation="PUT", sent_bytes=7, received_bytes=0,
                        useful_bytes=7, billable_transfer_bytes=0),
                {"kind": "object", "component": "payload", "bytes": 7},
                {"kind": "object", "component": "payload", "bytes": 4}]
        raw = inventory(rows, 0)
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

    def test_missing_or_impossible_observations_are_never_assumed_zero(self):
        for source in (BytesIO(b"{}"), BytesIO(b"x" * 65537 + b"\n")):
            with self.assertRaises(ValueError):
                list(accounting.records(source))
        for row in [attempt(useful_bytes=101), attempt(billable_transfer_bytes=-1),
                    attempt(retry=1), attempt(operation="LIST"), attempt()]:
            with self.assertRaises(ValueError):
                inventory([row], 0)

    def test_gate_requires_independent_cold_service_and_exact_source(self):
        ref = {"rows": 1, "multiset_digest": "a" * 128, "min_timestamp_ns": 1, "max_timestamp_ns": 1}
        pin = {"reference": ref, "ordered_digest": "order", "source_id": "s"}
        cold = {"reference": ref, "observed": dict(ref), "match": True, "arrow_streams": 1}
        settings = dict(run="r", revision="v", tenant="t", region="us", shards=1, partitions=1, s3=True)
        witness = dict(settings, fresh_reader=True, writer_stopped=True)
        receipt = dict(pin, arm="declared", completed=True, eligible_for_cold_verification=True, input_rows=1,
                       acknowledged_rows=1, mapping={"changed_rows": 0}, transfers={"negotiated_envelopes": 0},
                       settings=settings, reads=None)
        costs = dict(cold_verification_gets=1, run="r", source_id="s", rows=1, physical_attempts={
            "s3/flush/payload/PUT": {"attempts": 1, "failures": 0, "sent": 1},
        })
        self.assertTrue(verify_loader.check(pin, receipt, cold, costs, witness)["typed_readback"])
        receipt["reads"] = {"failures": 0, "nonempty": 1, "nonempty_during_load": 1}
        self.assertTrue(verify_loader.check(pin, receipt, cold, costs, witness)["typed_readback"])
        for obj, key, new in [(witness, "fresh_reader", False), (costs, "cold_verification_gets", 0),
                              (receipt["reads"], "nonempty_during_load", 0), (receipt["reads"], "failures", 1),
                              (receipt, "ordered_digest", "different"), (receipt["mapping"], "changed_rows", 1),
                              (receipt, "arm", "native"), (costs, "physical_attempts", {}),
                              (cold["observed"], "multiset_digest", "b" * 128)]:
            old, obj[key] = obj[key], new
            with self.assertRaises(ValueError):
                verify_loader.check(pin, receipt, cold, costs, witness)
            obj[key] = old

    def test_pair_ledger_retains_unsupported_timeout_and_mismatch(self):
        result = {"status": "ok", "elapsed_ns": 1, "answers_verified": True}
        rows = [dict(id=i, cold=result, warm=result) for i in range(1, 93)]
        for row, status in zip(rows, ["unsupported", "timeout", "different"]):
            row["cold"] = {"status": status, "reason": "example"}
        summary = verify_loader.pairs(lines(rows))
        self.assertEqual(summary["counts"]["warm_ok"], 92)
        self.assertEqual(len(summary["exceptions"]), 3)
        for bad in [rows[1:], rows + [rows[-1]]]:
            with self.assertRaises(ValueError):
                verify_loader.pairs(lines(bad))
