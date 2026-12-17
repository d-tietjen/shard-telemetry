"""Deterministic literal fixtures. No corpus, server, cloud, clock or listener."""
from collections import Counter
import hashlib
from io import BytesIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import accounting
from declared_readback import Coverage, DECLARED_COLUMNS, TEMPLATES
import s3_client
import stream
import verify_loader


LEGACY_LOG = ("S3 settlement elapsed seconds: 0.500000\n"
              "batch limits: 4096 rows, 16777216 Arrow bytes, 16777216 OTLP bytes\n"
              "accepted batches: 1\nbatch acceptance p50 upper ns: 120\n"
              "batch acceptance p95 upper ns: 160\nbatch acceptance p99 upper ns: 180\n"
              "loaded rows: 1000\nload elapsed seconds: 0.100000\nrows per second: 10000.00\n")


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


def payload(protocol, **options):
    row = attempt(kind="wire", operation=protocol, phase="ingest", sent_bytes=256, received_bytes=76,
                  useful_bytes=0, billable_request=False, billable_transfer_bytes=0)
    if protocol == "OTLP":
        row.update(request_body_bytes=12, response_body_bytes=0)
    return dict(row, **options)


def inventory(observations, minimum=0, arm="declared", rows=1_000_000, fragment=None, list_rate=None):
    rates = {
        "minimum_object_bytes": minimum, "bytes_per_unit": 1000,
        "per_1000": {"GET": "0.001", "PUT": "0.002", "HEAD": "0.001",
                     "MULTIPART_PART": "0.002", "MULTIPART_COMPLETE": "0.001"},
        "per_transfer_unit": "2", "per_storage_unit_month": "1",
    }
    if list_rate is not None:
        rates["per_1000"]["LIST"] = list_rate
    return accounting.fold(lines(observations + [{
        "kind": "end", "run": "fixture", "source_id": "a" * 64, "complete": True,
        "records": len(observations), "scope_sha256": "b" * 64, "arm": arm, "receipt_sha256": "f" * 64,
    }]), rates, rows, fragment)


def artifacts(arm="declared", observations=None, fragment=None):
    ref = {"rows": 1000, "multiset_digest": "a" * 128, "min_timestamp_ns": 1, "max_timestamp_ns": 1}
    pin = dict(version=1, reference=ref, ordered_digest="c" * 64, source_id="a" * 64, query_sha256="d" * 64,
               batch_rows=4096, arrow_bytes=16 << 20, max_request_bytes=16 << 20,
               null_ids_as_absent={"trace_id": 0, "span_id": 0})
    cold = {"reference": ref, "observed": dict(ref), "match": True, "arrow_streams": 1, "row_order": "ignored",
            "conversion_limits": {"batch_rows": pin["batch_rows"], "arrow_bytes": pin["arrow_bytes"]}}
    settings = dict(run="fixture", revision="a" * 40, tenant="t", region="us", shards=1, partitions=1,
                    ram=1 << 31, cpu_set="0,1", cores=1, profile="writer", linger_micros=250,
                    max_request_bytes=16 << 20, s3=True)
    protocol = verify_loader.PROTOCOL.get(arm)
    witness = dict(settings, arm=arm, fresh_reader=True, writer_stopped=True, load_workers=1, hardware="sample",
                   scope_sha256="b" * 64, manifest_sha256="e" * 64, receipt_sha256="f" * 64,
                   readback_sha256="2" * 64, costs_sha256="3" * 64, recovery_journal=bool(protocol))
    receipt = dict(pin, arm=arm, completed=True, eligible_for_cold_verification=True, input_rows=ref["rows"],
                   acknowledged_rows=ref["rows"], mapping={"changed_rows": 0, "transformed_fields": {}},
                   transfers=dict(negotiated_envelopes=0, partial_confirmed_rows=0,
                                  negotiated_columns=int(arm == "native"),
                                  confirmed_ranges=int(protocol != "OTLP"), native_retries=0, typed_pages=0,
                                  otlp_body_bytes=12 if arm == "logger-otlp" else 0, otlp_response_bytes=0,
                                  attempted_id=None),
                   completed_source_batches=1, submission_error=None, settlement_error=None,
                   submitted_batches=1, settings=settings, reads=None, through_last_ack_ns=10, through_flush_ns=20,
                   ack_boundary="otlp_acceptance" if protocol == "OTLP" else "durable_indexed",
                   ack={"samples": 1, "p50_upper_ns": 4, "p99_upper_ns": 8, "maximum_ns": 8})
    witness["engine_bytes"] = 1 << 30
    if arm != "legacy-otlp":
        receipt["memory"] = dict(engine_bytes=1 << 30, loader_bytes=1 << 30, input_bytes=256 << 20,
                                 logger_bytes=384 << 20, projection_bytes=512 << 20, headroom_bytes=256 << 20)
        receipt["template_input"] = None
        receipt["transfers"].update(
            otlp_peak_body_bytes=12 if arm == "logger-otlp" else None,
            otlp_body_limit_bytes=pin["max_request_bytes"] if arm == "logger-otlp" else None,
            native_frame_limit_bytes=1 << 20 if arm == "native" else None,
        )
    if arm in ("declared", "native"):
        receipt["template_input"] = dict(
            registry=None, registered_templates=0, rows_by_template={}, producer_pool_bytes=4096,
            registry_handle_bytes=0, declared_rows=0, raw_rows=ref["rows"], argument_values=0,
            declared_body_bytes=0, raw_body_bytes=12000,
        )
    if observations is None:
        observations = [attempt(), upload()]
        if protocol:
            observations.extend([payload(protocol), *controls(arm)])
    costs = inventory(observations + [{"kind": "object", "component": "payload", "bytes": 7}],
                      arm=arm, rows=ref["rows"], fragment=fragment)
    costs["settled_local"] = {"log": {"allocated_bytes": 4096}}
    return pin, receipt, cold, costs, witness


def sender(rows):
    evidence, fragment = [], []
    for index, row in enumerate(rows, 1):
        item = dict(row, sender_index=index)
        witness = {k: item.pop(k) for k in ("useful_bytes", "billable_request", "billable_transfer_bytes")}
        evidence.append(dict(witness, kind="sender", sender_index=index))
        fragment.append(item)
    return evidence, fragment


def observed(arm, rows, client, probes=()):
    evidence, fragment = sender(rows)
    raw = lines(fragment)
    args = artifacts(arm, [attempt(), upload(), *evidence, *probes], raw)
    receipt = args[1]
    receipt.update(wire_capture={"client": client, "records": len(rows),
                                 "sha256": hashlib.sha256(raw.getvalue()).hexdigest()}, wire_capture_error=None)
    active = [row for row in rows if row["phase"] == "active_reads"]
    if active:
        receipt["wire_capture"]["active_reads"] = {
            "records": len(active), "sent_bytes": sum(row["sent_bytes"] for row in active),
            "received_bytes": sum(row["received_bytes"] for row in active)}
    if "memory" in receipt:
        receipt["memory"]["headroom_bytes"] -= 512 << 10
        receipt["memory"]["observation_bytes"] = 512 << 10
    return args


def flush():
    return payload("HTTP", phase="flush", component="control", request_body_bytes=0, response_body_bytes=0)


def controls(arm):
    if arm == "native":
        return [payload("NATIVE", phase="startup", component="authentication"),
                payload("NATIVE", phase="startup", component="describe"),
                payload("NATIVE", component="negotiation"), flush()]
    return [flush()]


def reads(**kwargs):
    return dict({"interval_ms": 100, "successes": 1, "failures": 0, "nonempty": 1,
                 "nonempty_during_load": 1, "reads_spanning_an_ack": 1, "first_error": None,
                 "reads_overlapping_ingest": 1, "nonempty_overlapping_ingest": 1,
                 "reads_after_last_ack": 0, "nonempty_overlap_ns": 2,
                 "elapsed_histogram": {"samples": 1, "maximum_ns": 3}}, **kwargs)


def ledger(report):
    header = {"kind": "pairs", **{key: report[key] for key in verify_loader.PAIR_KEYS}}
    result = {"status": "ok", "elapsed_ns": 17, "answers_verified": True, "answer_sha256": "b" * 64}
    return [header] + [dict(id=i, cold=dict(result), warm=dict(result), reference_sha256="b" * 64)
                       for i in range(1, 93)]


GET_PREFIX = dict(kind="s3_client", index=1, operation="GET", retry=False, status=200,
                  body="error", submitted_body_bytes=0, polled_body_bytes=3, outcome="retried")
GET_REMAINDER = dict(GET_PREFIX, index=2, retry=True, status=206, polled_body_bytes=6,
                     body="complete", outcome="ok")
CLIENT_END = dict(kind="s3_client_end", records=2)


def client_summary(raw):
    return s3_client.summarize(BytesIO(raw), hashlib.sha256(raw).hexdigest())


class S3ClientTests(unittest.TestCase):
    def test_catalog_pages_are_metered_separately_from_selected_gets(self):
        first = dict(GET_PREFIX, operation="LIST", component="catalog_control", service_ack=True,
                     status=503, selected_bytes=None, response_length=3)
        retry = dict(first, index=2, retry=True, status=200, body="complete", outcome="ok")
        second = dict(retry, index=3, retry=False)
        report = client_summary(lines([first, retry, second, dict(CLIENT_END, records=3)]).getvalue())
        listings = report["client_attempts"]["LIST"]
        self.assertEqual([listings[k] for k in ("operations", "attempts", "retries", "polled_body_bytes")],
                         [2, 3, 1, 9])
        self.assertEqual(report["selection"]["catalog_control"]["polled_body_bytes"], 9)
        self.assertNotIn("selected_bytes", report["selection"]["catalog_control"])
        for invalid in (dict(first, component="payload"), dict(first, selected_bytes=1)):
            with self.assertRaises(ValueError):
                client_summary(lines([invalid, retry, CLIENT_END]).getvalue())
        usage = [attempt(operation="LIST", component="catalog_control"), attempt(), upload(),
                 {"kind": "object", "component": "payload", "bytes": 7}]
        with self.assertRaises(ValueError):
            inventory(usage)
        billed = inventory(usage, list_rate="0.005")
        self.assertEqual(billed["cold_verification_gets"], 1)
        self.assertEqual(billed["usd_per_million_rows"]["requests"], "0.000008")

    def test_planner_bytes_exclude_gaps_and_unconfirmed_bodies(self):
        first = dict(GET_REMAINDER, index=1, retry=False, component="payload", service_ack=True,
                     selected_bytes=4, response_length=6)
        control = dict(first, index=2, component="catalog_root", selected_bytes=None, status=200)
        report = client_summary(lines([first, control, CLIENT_END]).getvalue())
        self.assertEqual(report["selection"]["payload"]["selected_bytes"], 4)
        self.assertEqual(report["selection"]["payload"]["gap_bytes"], 2)
        self.assertEqual(report["selection"]["catalog_root"]["selected_bytes"], 6)
        self.assertFalse(report["physical_comparison_complete"])
        for partial in (dict(first, body="incomplete", polled_body_bytes=3),
                        dict(first, response_length=None), dict(first, outcome="error", body="error")):
            report = client_summary(lines([partial, control, CLIENT_END]).getvalue())
            self.assertEqual(report["selection"]["payload"]["unresolved_gets"], 1)
            self.assertEqual(report["selection"]["payload"].get("selected_bytes", 0), 0)
        for invalid in (dict(first, selected_bytes=7), dict(first, selected_bytes=False),
                        dict(first, component="bad"), dict(first, response_length=5),
                        dict(first, service_ack=1), dict(first, selected_bytes=-1)):
            with self.assertRaises(ValueError):
                client_summary(lines([invalid, control, CLIENT_END]).getvalue())
        with self.assertRaises(ValueError):
            client_summary(lines([first, dict(GET_REMAINDER, retry=False), CLIENT_END]).getvalue())
        empty = client_summary(lines([dict(first, selected_bytes=0), control, CLIENT_END]).getvalue())
        self.assertEqual(empty["selection"]["payload"]["gap_bytes"], 6)

    def test_stream_resume_does_not_double_count_the_selection(self):
        detail = dict(component="payload", selected_bytes=8, response_length=9, service_ack=True)
        fragment = dict(GET_PREFIX, **detail)
        resume = dict(GET_REMAINDER, **detail)
        resume["response_length"] = 6
        stats = client_summary(lines([fragment, resume, CLIENT_END]).getvalue())["selection"]["payload"]
        self.assertEqual(stats["unresolved_gets"], 2)
        self.assertEqual(stats.get("selected_bytes", 0), 0)
        self.assertEqual(stats["polled_body_bytes"], 9)

    def test_single_and_batched_delete_bodies(self):
        single = dict(GET_REMAINDER, operation="DELETE", index=1, retry=False,
                      status=204, polled_body_bytes=0)
        batch = dict(single, index=2, status=200, submitted_body_bytes=340, polled_body_bytes=509)
        report = client_summary(lines([single, batch, CLIENT_END]).getvalue())
        deletes = report["client_attempts"]["DELETE"]
        self.assertEqual((deletes["operations"], deletes["attempts"], deletes["ok"]), (2, 2, 2))
        self.assertEqual((deletes["submitted_body_bytes"], deletes["polled_body_bytes"]), (340, 509))
        sizes = report["body_counts_by_byte_upper_bound"]
        self.assertEqual(sizes["DELETE/submitted"], {0: 1, 512: 1})
        self.assertEqual(sizes["DELETE/polled"], {0: 1, 512: 1})
        self.assertFalse(report["physical_comparison_complete"])

    def test_bodyless_operations_reject_submitted_bytes(self):
        for operation in ("GET", "HEAD", "LIST", "MULTIPART_ABORT"):
            row = dict(GET_REMAINDER, index=1, retry=False, operation=operation, submitted_body_bytes=1)
            with self.subTest(operation=operation), self.assertRaisesRegex(ValueError, "inconsistent"):
                client_summary(lines([row, dict(CLIENT_END, records=1)]).getvalue())

    def test_interleaved_resume_and_absent_reply(self):
        put = dict(GET_PREFIX, index=2, operation="PUT", submitted_body_bytes=17,
                   polled_body_bytes=0, status=None, body="none", outcome="error")
        witness = lines([GET_PREFIX, put, dict(GET_REMAINDER, index=3), dict(CLIENT_END, records=3)])
        report = client_summary(witness.getvalue())
        self.assertFalse(report["physical_comparison_complete"])
        gets = report["client_attempts"]["GET"]
        self.assertEqual((gets["operations"], gets["http_2xx"]), (1, 2))
        self.assertEqual((gets["attempts"], gets["retries"], gets["polled_body_bytes"]), (2, 1, 9))
        self.assertEqual(report["body_counts_by_byte_upper_bound"]["GET/polled"], {4: 1, 8: 1})
        self.assertEqual(report["body_counts_by_byte_upper_bound"]["PUT/submitted"], {32: 1})
        self.assertEqual(report["client_attempts"]["PUT"]["body_none"], 1)
        self.assertNotIn("physical_attempts", report)
        with self.assertRaisesRegex(ValueError, "cannot establish physical"):
            inventory([GET_PREFIX])

    def test_rejects_gaps_incomplete_or_stale_captures(self):
        raw = lines([GET_PREFIX, GET_REMAINDER, CLIENT_END]).getvalue()
        with self.assertRaises(ValueError):
            s3_client.summarize(BytesIO(raw), "0" * 64)
        for invalid in (raw[:-1], raw + raw, b" " * 512 + raw,
                        lines([GET_PREFIX, GET_REMAINDER]).getvalue(),
                        lines([GET_PREFIX, dict(GET_REMAINDER, index=3), CLIENT_END]).getvalue(),
                        lines([GET_PREFIX, dict(GET_REMAINDER, retry=False), CLIENT_END]).getvalue(),
                        lines([GET_PREFIX, dict(GET_REMAINDER, operation="HEAD"), CLIENT_END]).getvalue(),
                        lines([dict(GET_PREFIX, key="unexpected"), GET_REMAINDER, CLIENT_END]).getvalue(),
                        lines([dict(GET_PREFIX, status=None), GET_REMAINDER, CLIENT_END]).getvalue(),
                        lines([GET_PREFIX, dict(GET_REMAINDER, body="error"), CLIENT_END]).getvalue(),
                        lines([GET_PREFIX, GET_REMAINDER, dict(CLIENT_END, records=3)]).getvalue()):
            with self.assertRaises(ValueError):
                client_summary(invalid)


class LoaderTest(unittest.TestCase):
    def test_source_entries_are_per_batch_and_bounded_by_the_input(self):
        for arm in ("declared", "native", "embedded", "logger-otlp"):
            pin, receipt, *_ = artifacts(arm)
            for value in (0, 1, 1000, 1001):
                receipt["transfers"]["source_entries"] = value
                expected = 1 <= value <= 1000 if arm in ("declared", "native") else value == 0
                with self.subTest(arm=arm, value=value):
                    if expected:
                        verify_loader.request_limits(receipt, pin)
                    else:
                        with self.assertRaisesRegex(ValueError, "source table"):
                            verify_loader.request_limits(receipt, pin)

    def test_one_submission_per_neutral_batch_even_with_interleaved_sources(self):
        for arm in ("declared", "native"):
            pin, receipt, *_ = artifacts(arm)
            receipt["submitted_batches"] = 2
            receipt["ack"]["samples"] = 2
            receipt["transfers"]["confirmed_ranges"] = 2
            if arm == "native":
                receipt["transfers"]["negotiated_columns"] = 2
            with self.subTest(arm=arm), self.assertRaisesRegex(ValueError, "submissions"):
                verify_loader.request_limits(receipt, pin)

    def test_declared_readback_preserves_source_labels_and_all_original_numbers(self):
        body = [{"String": ""}]
        for name, kind, tail in (("prefix", 4, " "), ("value", 2, " "), ("tail", 4, "")):
            body.extend([{"String": name}, {"Integer": kind}, "Empty", "Empty", {"Integer": 0},
                         {"Integer": 0}, {"String": tail}])
        packet = json.dumps({"Array": body})
        args = json.dumps([dict(key=key, key_strindex=0, value=value) for key, value in [
            ("prefix", {"String": "wrote"}), ("value", {"Integer": 12}), ("tail", {"String": "logs"}),
        ]])
        info = "searchbench.words-uint.v1.info"
        evidence = Coverage()
        for number, level in enumerate(["info"] + ["trace"] * 4 + ["debug"] * 4 + ["info"] * 4
                                       + ["warn"] * 4 + ["error"] * 8):
            name = "searchbench.words-uint.v1." + level
            with self.subTest(number=number):
                label = "" if number == 0 else "mixed CASE"
                self.assertEqual(evidence.decode(label, number, "wrote 12 logs", packet, args, name, 0), ())
        for label, number in [("INFO", 13), ("INFO", -1), ("INFO", 25), ("INFO", True), (None, 9)]:
            with self.subTest(label=label, number=number), self.assertRaises(ValueError):
                evidence.decode(label, number, "wrote 12 logs", packet, args, info, 0)
        self.assertEqual(evidence.result()["declared_rows"], 25)

    def test_sender_fragments_need_independent_evidence_for_each_exact_attempt(self):
        evidence, fragment = sender([payload("OTLP"), flush()])
        first, last = evidence
        for extra, raw in [
            ([], fragment), (fragment, None), (evidence, None), (evidence, fragment[:1]),
            ([first], fragment), ([last, first], fragment), ([first, first], fragment),
            ([dict(first, sent_bytes=9), last], fragment),
            ([first, last, payload("OTLP")], fragment),
            (evidence, [dict(fragment[0], billable_transfer_bytes=1), fragment[1]]),
            (evidence, [dict(fragment[0], sender_index=True), fragment[1]]),
            (evidence, [dict(fragment[0], component="unknown"), fragment[1]]),
            (evidence, [fragment[0], dict(fragment[1], request_body_bytes=1)]),
            (evidence, [fragment[0], dict(fragment[1], phase="active_reads")]),
        ]:
            with self.subTest(extra=extra, raw=raw), self.assertRaises(ValueError):
                artifacts("logger-otlp", [attempt(), upload(), *extra], lines(raw) if raw else None)
        with self.assertRaisesRegex(ValueError, "inventory"):
            inventory(evidence, fragment=lines(fragment))
        with self.assertRaisesRegex(ValueError, "publication"):
            verify_loader.check(*artifacts("logger-otlp", evidence, lines(fragment)))

    def test_observed_mapper_binds_exact_file_client_and_observer_memory(self):
        rows = [payload("OTLP"), flush()]
        args = observed("logger-otlp", rows, "hyper-http1")
        _, receipt, _, costs, _ = args
        result = verify_loader.check(*args)
        self.assertEqual(result["delivery"]["wire_capture"], receipt["wire_capture"])
        self.assertEqual(result["policy"]["sender_client"], "hyper-http1")
        original = dict(verify_loader.check(*artifacts("logger-otlp")), run="other", scope_sha256="0" * 64)
        self.assertIn("sender_client", verify_loader.compare(result, original, False)["policy_differences"])
        with self.assertRaisesRegex(ValueError, "protocol-only"):
            verify_loader.compare(result, original, True)
        for item, key, value in [
            (receipt["wire_capture"], "client", "reqwest"),
            (receipt["wire_capture"], "records", 1), (receipt["wire_capture"], "sha256", "4" * 64),
            (receipt, "wire_capture_error", "write failed"), (receipt, "wire_capture", None),
            (costs, "wire_capture", None), (receipt["memory"], "observation_bytes", 0),
        ]:
            saved, item[key] = item[key], value
            with self.subTest(key=key), self.assertRaises(ValueError):
                verify_loader.check(*args)
            item[key] = saved
        with self.assertRaisesRegex(ValueError, "sender client"):
            legacy = observed("legacy-otlp", rows, "hyper-http1")
            legacy[1]["legacy_limits"] = "fixture"
            verify_loader.check(*legacy)

        for arm in ("logger-otlp", "native", "embedded", "declared"):
            plain = artifacts(arm)
            plain[1].update(wire_capture=None, wire_capture_error=None)
            plan = plain[1]["memory"]
            plan["observation_bytes"] = 512 << 10
            plan["headroom_bytes"] -= plan["observation_bytes"]
            self.assertNotIn("sender_client", verify_loader.check(*plain)["policy"])
            plan["headroom_bytes"] += plan.pop("observation_bytes")
            with self.assertRaisesRegex(ValueError, "reservation"):
                verify_loader.check(*plain)

    def test_failed_s3_capture_overrides_stale_success_flags(self):
        for arm in ("embedded", "declared"):
            args = artifacts(arm)
            args[1]["s3_capture_error"] = None
            verify_loader.check(*args)
            args[1]["s3_capture_error"] = "incomplete"
            with self.subTest(arm=arm), self.assertRaisesRegex(ValueError, "S3"):
                verify_loader.check(*args)

    def test_remote_controls_required_without_sender_fragment(self):
        with TemporaryDirectory() as root:
            path = Path(root) / "legacy.txt"
            path.write_text(LEGACY_LOG)
            for arm, protocol in verify_loader.PROTOCOL.items():
                required = controls(arm)

                def admit(events, null_capture=False):
                    args = list(artifacts(arm, [attempt(), upload(), payload(protocol), *events]))
                    if arm == "legacy-otlp":
                        args[1] = verify_loader.legacy(path, args[0])
                    elif null_capture:
                        args[1].update(wire_capture=None, wire_capture_error=None)
                        args[1]["memory"]["observation_bytes"] = 512 << 10
                        args[1]["memory"]["headroom_bytes"] -= 512 << 10
                    return verify_loader.check(*args)

                for capture in ([False] if arm == "legacy-otlp" else [False, True]):
                    self.assertEqual(admit(required, capture)["arm"], arm)
                    for i, event in enumerate(required):
                        for replacement in ([], [dict(event, failed=True)], [dict(event, retry=True)],
                                            [dict(event, received_bytes=0)], [event, event]):
                            with self.subTest(arm=arm, capture=capture, index=i, count=len(replacement)), \
                                    self.assertRaises(ValueError):
                                admit([*required[:i], *replacement, *required[i + 1:]], capture)

    def test_independent_read_probe_needs_its_own_authentication_and_pages(self):
        page = payload("NATIVE", phase="active_reads")
        auth = dict(page, component="authentication")
        for arm, client in (("native", "native+hyper-http1"), ("logger-otlp", "hyper-http1")):
            *setup, settle = controls(arm)
            rows = [*setup, payload(verify_loader.PROTOCOL[arm]), settle]

            def admit(probes, summary):
                args = observed(arm, [*setup, *probes, *rows[-2:]], client)
                args[1]["reads"] = summary
                return verify_loader.check(*args)

            result = admit([auth, page], reads())
            self.assertEqual(result["read_interval_ms"], 100)
            self.assertEqual(result["delivery"]["wire_capture"]["active_reads"],
                             {"records": 2, "sent_bytes": 512, "received_bytes": 152})
            with self.assertRaisesRegex(ValueError, "duplicate or unbound"):
                observed(arm, [*setup, auth, page, *rows[-2:]], client, [page])
            self.assertEqual(admit([auth, page, page], reads(
                successes=2, elapsed_histogram={"samples": 2, "maximum_ns": 3}))["read_interval_ms"], 100)
            for probes in ([], [page], [auth], [auth, auth, page], [auth, page, page],
                           [auth, dict(page, failed=True)], [auth, dict(page, retry=True)],
                           [dict(auth, sent_bytes=0), page], [auth, dict(page, phase="query_cold")],
                           [auth, dict(page, operation="OTLP")]):
                with self.subTest(arm=arm, probes=len(probes)), self.assertRaises(ValueError):
                    admit(probes, reads())
            for summary in (None, reads(nonempty=0), reads(successes=0), reads(nonempty_during_load=2),
                            reads(reads_spanning_an_ack=2), reads(reads_spanning_an_ack=0),
                            reads(first_error="failed"), reads(interval_ms=60001),
                            reads(elapsed_histogram={"samples": 2})):
                with self.subTest(arm=arm, summary=summary), self.assertRaises(ValueError):
                    admit([auth, page], summary)

    def test_capture_cannot_replace_missing_reads_with_an_independent_wire_log(self):
        for arm, client in (("native", "native+hyper-http1"), ("logger-otlp", "hyper-http1")):
            rows = [payload(verify_loader.PROTOCOL[arm]), *controls(arm)]
            page = payload("NATIVE", phase="active_reads")
            with self.subTest(arm=arm), self.assertRaises(ValueError):
                args = observed(arm, rows, client, [dict(page, component="authentication"), page])
                args[1]["reads"] = reads()
                verify_loader.check(*args)

    def test_captured_reader_traffic_does_not_consume_a_pending_retry(self):
        auth, describe, offer, settle = controls("native")
        lost = payload("NATIVE", failed=True, received_bytes=7)
        reader = dict(auth, phase="active_reads", sent_bytes=44, received_bytes=32)
        page = dict(reader, component="payload", sent_bytes=83, received_bytes=400)
        rows = [auth, describe, offer, lost, reader, dict(auth, phase="ingest"), offer, page,
                payload("NATIVE", retry=True), settle]
        args = observed("native", rows, "native+hyper-http1")
        _, receipt, _, costs, _ = args
        receipt["reads"] = reads()
        receipt["transfers"]["native_retries"] = 1
        result = verify_loader.check(*args)
        delivery = result["delivery"]
        self.assertEqual(delivery["wire_capture"]["records"], len(rows))
        self.assertEqual(delivery["wire_capture"]["active_reads"],
                         {"records": 2, "sent_bytes": 127, "received_bytes": 432})
        self.assertEqual(delivery["payload_wire"]["sent"], 512)
        self.assertEqual(delivery["payload_wire"]["received"], 83)
        self.assertEqual(costs["by_phase"]["active_reads"]["counts"]["sent"], 127)
        self.assertEqual(costs["all_phases"]["counts"]["sent"] - costs["ingestion"]["counts"]["sent"], 127)
        for missing in (0, 3, 5, 6):
            with self.subTest(missing=missing), self.assertRaises(ValueError):
                cut = observed("native", rows[:missing]+rows[missing+1:], "native+hyper-http1")
                cut[1]["reads"] = reads()
                cut[1]["transfers"]["native_retries"] = 1
                verify_loader.check(*cut)
        baseline = dict(result, run="other", scope_sha256="1" * 64)
        self.assertEqual(verify_loader.compare(result, baseline, False)["baseline"], "other")
        stale = dict(delivery["wire_capture"], records=len(rows)-2)
        with self.assertRaises(ValueError):
            verify_loader.compare(result, dict(baseline, delivery=dict(delivery, wire_capture=stale)), False)
        for item, key, bad in (
                (receipt["wire_capture"], "records", len(rows)-2),
                (receipt["wire_capture"], "active_reads", None),
                (costs["wire_capture"]["active_reads"], "sent_bytes", 126),
                (receipt["wire_capture"]["active_reads"], "received_bytes", 431),
                (costs["wire_capture"]["active_reads"], "records", 1),
                (costs["physical_attempts"]["wire/active_reads/payload/NATIVE"], "received", 401),
                (costs["wire_capture"], "sha256", "9" * 64)):
            saved, item[key] = item[key], bad
            with self.subTest(key=key), self.assertRaises(ValueError):
                verify_loader.check(*args)
            item[key] = saved

    def test_only_a_nonempty_page_intersecting_delivery_proves_active_reads(self):
        for arm in ("declared", "embedded"):
            args = artifacts(arm)
            receipt = args[1]

            # A read can complete inside the very first call, before any ACK.
            receipt["reads"] = reads(reads_spanning_an_ack=0, nonempty_during_load=0)
            with self.subTest(arm=arm, case="inside first call"):
                active = verify_loader.check(*args)["delivery"]["reads"]
                self.assertEqual(active["nonempty_overlap_ns"], 2)
                self.assertEqual(active["reads_spanning_an_ack"], 0)

            receipt.update(submitted_batches=2, completed_source_batches=2)
            receipt["ack"]["samples"] = receipt["transfers"]["confirmed_ranges"] = 2
            gap = reads(reads_spanning_an_ack=0, reads_overlapping_ingest=0,
                        nonempty_overlapping_ingest=0, nonempty_overlap_ns=0)
            for case, result in (
                    ("between calls", gap),
                    ("only after final ACK", dict(gap, reads_after_last_ack=1, nonempty_during_load=0)),
                    ("empty read overlaps and nonempty page in gap", dict(
                        gap, successes=2, reads_overlapping_ingest=1,
                        elapsed_histogram={"samples": 2, "maximum_ns": 3})),
                    ("ACK crossing alone", dict(gap, reads_spanning_an_ack=1)),
                    ("touching only", reads(nonempty_overlap_ns=0)),
                    ("missing probe maximum", reads(elapsed_histogram={"samples": 1})),
                    ("longer than read", reads(nonempty_overlap_ns=4)),
                    ("longer than call", reads(nonempty_overlap_ns=9,
                                              elapsed_histogram={"samples": 1, "maximum_ns": 12})),
                    ("incompatible settled count", reads(reads_after_last_ack=1)),
                    ("too many overlaps", reads(reads_overlapping_ingest=2)),
                    ("no overlapping page", reads(nonempty_overlapping_ingest=0)),
                    ("old receipt", {k: v for k, v in reads().items() if "overlap" not in k})):
                receipt["reads"] = result
                with self.subTest(arm=arm, case=case), self.assertRaises(ValueError):
                    verify_loader.check(*args)

    def test_saved_control_and_probe_counts_are_checked_on_both_sides(self):
        def report(arm):
            observed_reads = [payload("NATIVE", phase="active_reads", component=kind)
                              for kind in ("authentication", "payload")]
            args = artifacts(arm, [attempt(), upload(), payload(verify_loader.PROTOCOL[arm]),
                                   *controls(arm), *observed_reads])
            args[1]["reads"] = reads()
            return verify_loader.check(*args)

        current = report("native")
        previous = dict(report("logger-otlp"), run="other", scope_sha256="1" * 64)
        self.assertEqual(verify_loader.compare(current, previous, False)["baseline"], "other")
        for item in (current, previous):
            delivery = item["delivery"]
            for data, key in ((delivery, "wire_controls"), (delivery, "reads"),
                              (delivery["wire_controls"], "wire/active_reads/authentication/NATIVE"),
                              (delivery["reads"], "failures"), (delivery["reads"], "nonempty_overlap_ns"),
                              (delivery["reads"], "nonempty_overlapping_ingest"),
                              (delivery["reads"], "reads_after_last_ack")):
                original = data.pop(key)
                with self.subTest(key=key), self.assertRaises(ValueError):
                    verify_loader.compare(current, previous, False)
                data[key] = original
            self.assertEqual(delivery["reads"]["failures"], 0)
            for key, value in (("nonempty_overlap_ns", 0), ("max_read_ns", 1),
                               ("max_ack_ns", 1), ("nonempty_overlapping_ingest", 0)):
                saved = delivery["reads"][key]
                delivery["reads"][key] = value
                with self.subTest(key=key), self.assertRaises(ValueError):
                    verify_loader.compare(current, previous, False)
                delivery["reads"][key] = saved
            self.assertEqual(verify_loader.compare(current, previous, False)["baseline"], "other")

    def test_capture_requires_native_setup_and_reconnect_for_retried_slice(self):
        auth = payload("NATIVE", component="authentication", phase="startup")
        describe = dict(auth, component="describe")
        offer = payload("NATIVE", component="negotiation")
        lost = payload("NATIVE", failed=True, received_bytes=7)
        rows = [auth, describe, offer, lost, dict(auth, phase="ingest"), offer,
                payload("NATIVE", retry=True), flush()]

        def admit(events):
            args = observed("native", events, "native+hyper-http1")
            args[1]["transfers"]["native_retries"] = 1
            return verify_loader.check(*args)

        result = admit(rows)
        self.assertEqual(result["delivery"]["wire_capture"]["records"], 8)
        self.assertEqual(result["delivery"]["payload_wire"]["received"], 83)
        for index in (0, 1, 2, 4, 5, 7):
            for replacement in ([], [rows[index]] * 2, [dict(rows[index], failed=True)],
                                [dict(rows[index], retry=True)], [dict(rows[index], sent_bytes=0)]):
                with self.subTest(index=index, replacement=replacement), self.assertRaises(ValueError):
                    admit([*rows[:index], *replacement, *rows[index + 1:]])

    def test_declared_body_checks_signed_bits_exact_slots_and_source_collisions(self):
        body = {"Array": [
            {"String": ""},
            {"String": "prefix"}, {"Integer": 4}, "Empty", "Empty", {"Integer": 0},
            {"Integer": 0}, {"String": " "},
            {"String": "value"}, {"Integer": 2}, "Empty", "Empty", {"Integer": 0},
            {"Integer": 0}, {"String": " "},
            {"String": "tail"}, {"Integer": 4}, "Empty", "Empty", {"Integer": 0},
            {"Integer": 0}, {"String": ""},
        ]}
        entries = [dict(key=key, key_strindex=0, value=value) for key, value in [
            ("prefix", {"String": "π"}), ("value", {"Integer": -1}), ("tail", {"String": "requests"}),
            ("value", {"String": "original"}), ("value", {"String": "second"}),
        ]]
        text = "π 18446744073709551615 requests"
        event = "searchbench.words-uint.v1.info"
        evidence = Coverage()

        def decode(message=text, identifier=event, attributes=entries, dropped=0):
            return evidence.decode("INFO", 9, message, json.dumps(body),
                                   json.dumps(attributes), identifier, dropped)

        self.assertEqual(decode(), (("value", "original"), ("value", "second")))
        self.assertEqual(evidence.result()["declared_body_bytes"], len(text.encode()))
        self.assertEqual(evidence.result()["argument_values"], 3)
        for options in (dict(message=text + " "), dict(identifier="searchbench.unknown.v1.info"),
                        dict(identifier="searchbench.words-uint.v1.warn"), dict(identifier=""),
                        dict(attributes=entries[:2]), dict(attributes=entries[::-1]), dict(dropped=1)):
            with self.subTest(options=options), self.assertRaises(ValueError):
                decode(**options)
        for cell in ({"Integer": True}, {"Integer": 1 << 63}, {"String": str((1 << 64) - 1)}):
            with self.assertRaises(ValueError):
                decode(attributes=[entries[0], dict(entries[1], value=cell), *entries[2:]])
        body["Array"][5] = {"Integer": False}
        with self.assertRaisesRegex(ValueError, "declaration"):
            decode()
        self.assertEqual(evidence.result()["declared_rows"], 1)

    def test_registry_counts_and_order_bind_reader_to_the_producer(self):
        args = artifacts("native")
        _, receipt, cold, _, witness = args
        witness["declared_templates"] = True
        counts = dict.fromkeys(TEMPLATES, 0)
        self.assertEqual(len(counts), 25)
        counts["searchbench.kv-uint.v1.warn"] = 750
        report = dict(registry="log-body-v1", registered_templates=25, rows_by_template=counts,
                      declared_rows=750, raw_rows=250, declared_body_bytes=4500,
                      raw_body_bytes=1234, argument_values=3000)
        receipt["template_input"] = dict(report, producer_pool_bytes=4096, registry_handle_bytes=256)
        cold.update(template_input=report, source_attribute_order_digest="1" * 128,
                    reader_attribute_order_digest="1" * 128,
                    arrow_columns=list(DECLARED_COLUMNS))
        admitted = verify_loader.check(*args)
        self.assertEqual(admitted["template_input"]["declared_rows"], 750)
        for obj, key, value in [
            (cold, "template_input", None), (cold, "reader_attribute_order_digest", "2" * 128),
            (cold, "arrow_columns", DECLARED_COLUMNS[1:]), (receipt["template_input"], "registry_handle_bytes", 0),
            (witness, "declared_templates", False), (witness, "declared_templates", 1),
            (report, "registry", "unknown"), (report, "declared_rows", 749),
            (report, "raw_rows", 249), (report, "argument_values", 2999),
            (report, "raw_body_bytes", 1235), (report, "declared_body_bytes", 0),
            (report, "rows_by_template", {}), (counts, "searchbench.kv-uint.v1.warn", 750.0),
        ]:
            old, obj[key] = obj[key], value
            with self.subTest(key=key), self.assertRaises(ValueError):
                verify_loader.check(*args)
            obj[key] = old
        raw = dict(verify_loader.check(*artifacts("native")), run="other", scope_sha256="0" * 64)
        for first, second in ((raw, admitted), (admitted, raw)):
            with self.assertRaisesRegex(ValueError, "protocol-only"):
                verify_loader.compare(first, second, True)
        no_matches = Coverage()
        no_matches.raw = 1000
        cold["template_input"] = no_matches.result()
        receipt["template_input"].update(no_matches.result())
        with self.assertRaisesRegex(ValueError, "no independently verified template rows"):
            verify_loader.check(*args)

    def test_older_controls_cannot_qualify_as_a_template_comparison(self):
        for arm in ("native", "declared"):
            args = artifacts(arm)
            _, receipt, cold, _, witness = args
            del receipt["template_input"]
            del receipt["memory"], witness["engine_bytes"]
            for key in ("otlp_peak_body_bytes", "otlp_body_limit_bytes", "native_frame_limit_bytes"):
                del receipt["transfers"][key]
            original = verify_loader.check(*args)
            self.assertNotIn("template_input", original)
            self.assertNotIn("logger_registry", original["policy"])
            newer = dict(verify_loader.check(*artifacts(arm)), run="other", scope_sha256="0" * 64)
            with self.assertRaisesRegex(ValueError, "identical inputs and resources"):
                verify_loader.compare(newer, original, False)
            cold["arrow_columns"] = list(DECLARED_COLUMNS)
            with self.assertRaises(ValueError):
                verify_loader.check(*args)
            witness["declared_templates"] = True
            with self.assertRaises(ValueError):
                verify_loader.check(*args)

    def test_memory_plan_must_match_total_and_effective_engine_cap(self):
        args = artifacts("embedded")
        _, receipt, _, _, witness = args
        self.assertEqual(verify_loader.check(*args)["resources"]["engine_bytes"], 1 << 30)
        for obj, key, bad in ((witness, "engine_bytes", None), (witness, "engine_bytes", 1 << 31),
                              (receipt["memory"], "engine_bytes", 42), (receipt["memory"], "loader_bytes", 0),
                              (receipt["memory"], "input_bytes", 1), (receipt["memory"], "logger_bytes", 1 << 30),
                              (receipt["memory"], "projection_bytes", True), (receipt["memory"], "headroom_bytes", 0)):
            old, obj[key] = obj[key], bad
            with self.subTest(key=key, bad=bad), self.assertRaises(ValueError):
                verify_loader.check(*args)
            obj[key] = old
        args = artifacts("declared")
        args[1]["template_input"]["producer_pool_bytes"] = args[1]["memory"]["logger_bytes"] + 1
        with self.assertRaisesRegex(ValueError, "reservation components"):
            verify_loader.check(*args)

    def test_limits_distinguish_serialized_bodies_and_configured_native_frames(self):
        for arm, field in (("native", "native_frame_limit_bytes"), ("logger-otlp", "otlp_body_limit_bytes")):
            args = artifacts(arm)
            pin, receipt, _, _, witness = args
            transfers = receipt["transfers"]
            pin["max_request_bytes"] = witness["max_request_bytes"] = receipt["settings"]["max_request_bytes"] = 4096
            transfers[field] = 4096
            self.assertEqual(verify_loader.check(*args)["request_limits"][field], 4096)
            for bad in (4095, 4097, True, None):
                transfers[field] = bad
                with self.subTest(arm=arm, bad=bad), self.assertRaises(ValueError):
                    verify_loader.check(*args)
            del transfers[field]
            with self.assertRaises(ValueError):
                verify_loader.check(*args)
        for total, peak in ((0, 0), (12, 11), (11, 12), (12, True), ((16 << 20) + 1, (16 << 20) + 1)):
            args = artifacts("logger-otlp")
            args[1]["transfers"].update(otlp_body_bytes=total, otlp_peak_body_bytes=peak)
            with self.assertRaises(ValueError):
                verify_loader.check(*args)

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

    def test_readback_must_prove_conversions_fit_the_pin(self):
        args = artifacts()
        limits = args[2]["conversion_limits"]
        for key, value in (("batch_rows", 4097), ("batch_rows", True), ("arrow_bytes", 32 << 20),
                           ("arrow_bytes", 0)):
            original, limits[key] = limits[key], value
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                verify_loader.check(*args)
            limits[key] = original
        args[0]["batch_rows"] = 1024
        with self.assertRaisesRegex(ValueError, "exceeds pin"):
            verify_loader.check(*args)
        limits["batch_rows"] = 1024
        run = verify_loader.check(*args)
        saved = dict(run, run="other", scope_sha256="1" * 64)
        self.assertEqual(verify_loader.compare(run, saved, False)["baseline"], "other")
        for bad in (None, dict(limits, batch_rows=1), dict(limits, batch_rows=True)):
            with self.subTest(limits=bad), self.assertRaises(ValueError):
                verify_loader.compare(run, dict(saved, conversion_limits=bad), False)
        del args[2]["conversion_limits"]
        with self.assertRaises(ValueError):
            verify_loader.check(*args)

    def test_gate_requires_independent_cold_service_and_exact_source(self):
        pin, receipt, cold, costs, witness = artifacts()
        self.assertTrue(verify_loader.check(pin, receipt, cold, costs, witness)["typed_readback"])
        receipt["reads"] = reads()
        self.assertTrue(verify_loader.check(pin, receipt, cold, costs, witness)["typed_readback"])
        for obj, key, new in [(witness, "fresh_reader", False), (costs, "cold_verification_gets", 0),
                              (receipt["reads"], "nonempty_overlapping_ingest", 0), (receipt["reads"], "failures", 1),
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

    def test_native_slices_reconcile_the_failed_attempt_and_one_retry_in_order(self):
        good = payload("NATIVE")
        lost = dict(good, failed=True, received_bytes=0, billable_transfer_bytes=120)
        retry = dict(good, retry=True)
        auth, describe, offer, settle = controls("native")
        probe = dict(good, phase="active_reads")

        def load(rows):
            observations = [attempt(), upload(), auth, describe, offer]
            for row in rows:
                if row["retry"]:
                    observations.extend([dict(auth, phase="ingest"), offer])
                observations.append(row)
            args = artifacts("native", [*observations, settle])
            args[1]["transfers"].update(confirmed_ranges=2, typed_pages=1, native_retries=1)
            return args

        args = load([good, lost, dict(probe, component="authentication"), probe, retry])
        args[1]["reads"] = reads()
        result = verify_loader.check(*args)["delivery"]["payload_wire"]
        self.assertEqual(result, {"attempts": 3, "wire_exchanges": 2, "retries": 1, "failures": 1,
                                  "sent": 768, "received": 152, "peak_frame_bytes": 256, "confirmed_ranges": 2})
        disconnected = dict(lost, sent_bytes=0, billable_transfer_bytes=0)
        partial = verify_loader.check(*load([disconnected, retry, good]))
        self.assertEqual(partial["delivery"]["payload_wire"]["sent"], 512)
        self.assertEqual(args[3]["ingestion"]["counts"]["billable_transfer_bytes"], 120)
        self.assertEqual(args[3]["by_phase"]["active_reads"]["counts"]["wire_exchanges"], 2)
        for rows in ([good, good], [good, retry], [good, lost, good], [retry, lost, good],
                     [good, lost, retry, good], [good, dict(lost, retry=True), good],
                     [good, dict(lost, phase="active_reads"), retry], [good, lost, probe],
                     [good, lost, dict(retry, sent_bytes=255)], [good, lost, dict(retry, received_bytes=75)],
                     [good, lost, dict(retry, sent_bytes=(1 << 20) + 1)], [dict(good, sent_bytes=120), lost, retry]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                verify_loader.check(*load(rows))
        for key, bad in (("native_retries", 0), ("native_retries", True), ("typed_pages", 3),
                         ("confirmed_ranges", 1), ("attempted_id", "unconfirmed")):
            args = load([good, lost, retry])
            args[1]["transfers"][key] = bad
            with self.subTest(key=key, bad=bad), self.assertRaises(ValueError):
                verify_loader.check(*args)
        failed = load([good, lost, dict(retry, failed=True)])
        self.assertEqual(failed[3]["ingestion"]["counts"]["failures"], 2)
        with self.assertRaises(ValueError):
            verify_loader.check(*failed)

    def test_payload_counts_must_match_the_sender_even_with_successful_readback(self):
        for arm, op in (("native", "NATIVE"), ("logger-otlp", "OTLP")):
            row = payload(op)
            for extra in (row, dict(row, failed=True), dict(row, retry=True)):
                with self.subTest(arm=arm, extra=extra), self.assertRaises(ValueError):
                    verify_loader.check(*artifacts(arm, [upload(), attempt(), row, extra, *controls(arm)]))
        for arm in ("embedded", "declared", "logger-otlp", "native"):
            args = artifacts(arm)
            args[1]["ack"]["samples"] = 2
            with self.subTest(arm=arm), self.assertRaises(ValueError):
                verify_loader.check(*args)
        args = artifacts("native")
        del args[1]["transfers"]["native_retries"]
        with self.assertRaises(ValueError):
            verify_loader.check(*args)
        for arm in ("embedded", "declared", "native"):
            with self.subTest(arm=arm), self.assertRaises(ValueError):
                verify_loader.check(*artifacts(arm, [upload(), attempt(), payload("OTLP")]))
        baseline = verify_loader.check(*artifacts("native"))
        baseline.update(run="other", scope_sha256="0" * 64)
        baseline["delivery"]["payload_wire"]["wire_exchanges"] += 1
        with self.assertRaisesRegex(ValueError, "physical payload attempts"):
            verify_loader.compare(verify_loader.check(*artifacts()), baseline, False)
        del baseline["delivery"]["payload_wire"]
        with self.assertRaisesRegex(ValueError, "repeat admission"):
            verify_loader.compare(verify_loader.check(*artifacts()), baseline, False)

    def test_otlp_body_sizes_are_measured_apart_from_headers_controls_and_error_bodies(self):
        first, second = payload("OTLP", request_body_bytes=8), payload("OTLP", response_body_bytes=2)

        def load(rows):
            args = artifacts("logger-otlp", [attempt(), upload(), *rows, flush()])
            receipt = args[1]
            receipt.update(completed_source_batches=2, submitted_batches=2)
            receipt["ack"]["samples"] = 2
            receipt["transfers"].update(otlp_body_bytes=20, otlp_response_bytes=2)
            return verify_loader.check(*args)

        measured = load([first, second])["delivery"]["payload_wire"]
        self.assertEqual([measured[k] for k in ("sent", "otlp_body_bytes", "received", "otlp_response_bytes")],
                         [512, 20, 152, 2])
        missing = second.copy()
        del missing["response_body_bytes"]
        for rows in ([first, missing], [first, dict(second, request_body_bytes=11)],
                     [first, dict(second, request_body_bytes=13)], [first, dict(second, response_body_bytes=3)],
                     [dict(first, request_body_bytes=9), dict(second, request_body_bytes=11)],
                     [first, dict(second, sent_bytes=12)], [first, dict(second, received_bytes=2)],
                     [first, dict(second, failed=True)], [first, dict(second, retry=True)]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                load(rows)

    def test_unchanged_legacy_hook_requires_exact_allowances_and_preserves_its_boundary(self):
        pin, _, cold, costs, witness = artifacts("legacy-otlp")
        with TemporaryDirectory() as root:
            path = Path(root) / "legacy.txt"
            path.write_text(LEGACY_LOG)
            receipt = verify_loader.legacy(path, pin)
            report = verify_loader.check(pin, receipt, cold, costs, witness)
            self.assertIsNone(report["read_interval_ms"])
            with self.assertRaisesRegex(ValueError, "legacy hook has no concurrent reader"):
                verify_loader.check(pin, dict(receipt, reads=reads()), cold, costs, witness)
            self.assertEqual(report["policy"]["ack_boundary"], "otlp_acceptance")
            self.assertEqual(report["delivery"]["through_flush_ns"], 500_000_000)
            self.assertEqual(report["delivery"]["p99_upper_ns"], 180)
            self.assertEqual(report["delivery"]["payload_wire"]["otlp_body_bytes"], 12)
            row = payload("OTLP")
            for extra in (row, dict(row, failed=True), dict(row, retry=True)):
                duplicate = artifacts("legacy-otlp", [upload(), attempt(), row, extra, flush()])[3]
                with self.subTest(extra=extra), self.assertRaises(ValueError):
                    verify_loader.check(pin, receipt, cold, duplicate, witness)
            path.write_text(LEGACY_LOG.replace("16777216 OTLP", "1024 OTLP"))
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

    def test_legacy_regrouping_is_visible_even_with_matching_multisets_and_batch_counts(self):
        pin, _, cold, costs, witness = artifacts("legacy-otlp")
        with TemporaryDirectory() as root:
            path = Path(root) / "legacy.txt"
            path.write_text(LEGACY_LOG)
            baseline = verify_loader.check(pin, verify_loader.legacy(path, pin), cold, costs, witness)
        run = dict(verify_loader.check(*artifacts("logger-otlp")), run="other", scope_sha256="1" * 64)
        comparison = verify_loader.compare(run, baseline, False)
        # Even if the timer differences are hidden, regrouping precludes protocol-only comparison.
        for key in ("latency_start", "throughput_start"):
            baseline["policy"][key] = run["policy"][key]
        with self.assertRaisesRegex(ValueError, "protocol-only"):
            verify_loader.compare(run, baseline, True)
        self.assertEqual(baseline["pinned_ordered_digest"], pin["ordered_digest"])
        self.assertEqual(comparison["stored_row_order"], "unverified")
        self.assertEqual(comparison["policy_differences"]["row_order"], [
            {"input": "pin_only", "sender": "resource_then_scope_per_request", "readback": "unordered_multiset"},
            {"input": "digest_checked", "sender": "source_iteration", "readback": "unordered_multiset"},
        ])
        baseline["policy"]["row_order"] = run["policy"]["row_order"]
        with self.assertRaisesRegex(ValueError, "order"):
            verify_loader.compare(run, baseline, False)

    def test_saved_order_evidence_must_match_the_pin_and_sender_on_both_sides(self):
        args = artifacts("embedded")
        run = verify_loader.check(*args)
        baseline = dict(run, run="other", scope_sha256="1" * 64)
        for key, value in (("row_order", None), ("input", "pin_only"), ("sender", "unknown"),
                           ("readback", "ordered"), ("pinned_ordered_digest", None),
                           ("pinned_ordered_digest", "e" * 64)):
            saved = json.loads(stream.line(baseline))
            if key == "row_order":
                saved["policy"].pop(key, None)
            elif key == "pinned_ordered_digest":
                saved[key] = value
            else:
                saved["policy"].setdefault("row_order", {})[key] = value
            for a, b in ((run, saved), (saved, run)):
                with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                    verify_loader.compare(a, b, False)
        for value in (None, "verified"):
            args[2]["row_order"] = value
            with self.assertRaises(ValueError):
                verify_loader.check(*args)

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

    def test_comparison_rebuilds_eligibility_from_each_saved_pair(self):
        run = verify_loader.check(*artifacts())
        baseline = dict(verify_loader.check(*artifacts("embedded")), run="other", scope_sha256="1" * 64)
        for item in (run, baseline):
            item["query_outcomes"] = verify_loader.pairs(lines(ledger(item)), item)
        # Exercise the on-disk representation, where counts are a plain dict.
        saved = json.loads(stream.line(baseline))
        summary = saved["query_outcomes"]
        previous = summary["pairs"]["7"]["warm"]
        for bad in ({"status": "timeout", "reason": "deadline"}, dict(previous, answers_verified=False),
                    dict(previous, answer_sha256="c" * 64), dict(previous, elapsed_ns=0)):
            summary["pairs"]["7"]["warm"] = bad
            with self.subTest(outcome=bad), self.assertRaises(ValueError):
                verify_loader.compare(run, saved, False)
        summary["pairs"]["7"]["warm"] = {"status": "timeout", "reason": "deadline"}
        summary["verified_pairs"].remove(7)
        with self.assertRaises(ValueError):
            verify_loader.compare(run, saved, False)
        summary["counts"].update(warm_ok=91, warm_timeout=1)
        common = verify_loader.compare(run, saved, False)["comparable_pairs"]
        self.assertEqual(common, [i for i in range(1, 93) if i != 7])
        summary["verified_pairs"].append(7)
        with self.assertRaises(ValueError):
            verify_loader.compare(saved, run, False)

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
