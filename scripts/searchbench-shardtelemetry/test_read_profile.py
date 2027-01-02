"""A cancelled first request can outlive a refused repeat."""
import copy
import hashlib
import io
import json
import unittest

import read_profile as profile


def encoded(rows):
    return b"".join(json.dumps(row).encode() + b"\n" for row in rows)


def check(client, trace):
    ledger, events = encoded(client), encoded(trace)
    return profile.summarize(io.BytesIO(ledger), io.BytesIO(events),
                             hashlib.sha256(ledger).hexdigest(), hashlib.sha256(events).hexdigest())


def pair():
    client = []
    trace = []

    def get(q, start, size, **extra):
        i = len(client) + 1
        a = dict(kind="s3_client", operation="GET", index=i, status=200, service_ack=True,
                 component="payload", submitted_body_bytes=0, polled_body_bytes=size,
                 response_length=size, outcome="ok", retry=False, body="complete",
                 selected_bytes=None)
        a.update(extra)
        client.append(a)
        trace.append(dict(kind="attempt", id=q, index=i, queued_ns=start, running_ns=start + 1,
                          issue_ns=start + 2, headers_ns=start + 3, first_ns=start + 4 if size else None,
                          body_end_ns=start + 6 if a["body"] == "complete" else None,
                          end_ns=start + 7, http="1.1", active_gets=1, abandoned_bytes=0))

    get(0, 0, 0, component="catalog_control")
    trace.extend([dict(kind="ready", ns=10), dict(kind="query", id=1, ns=20),
                  dict(kind="status", id=1, ns=23, status=200)])
    get(1, 30, 9, selected_bytes=6)
    get(1, 40, 3, outcome="retried", body="error", response_length=9)
    trace.extend([dict(kind="abandoned", id=1, ns=50, reason="disconnect"),
                  dict(kind="query", id=2, ns=60), dict(kind="status", id=2, status=429, ns=61),
                  dict(kind="settled", id=2, ns=62)])
    get(1, 70, 6, status=206, retry=True)
    trace[-1]["abandoned_bytes"] = 6
    trace.append(dict(kind="work", id=1, thread_clock=True, work=dict.fromkeys(profile.WORK, 0)))
    trace.extend([dict(kind="settled", id=1, ns=80), dict(kind="draining", ns=81)])
    get(0, 90, 7, component="manifest")
    client.append(dict(kind="s3_client_end", records=5))
    trace.extend([dict(kind="shutdown", ns=99), dict(kind="end", records=5)])
    return client, trace


class ReaderTrace(unittest.TestCase):
    def test_preserves_current_and_legacy_frame_counters(self):
        client, trace = pair()
        work = next(r["work"] for r in trace if r["kind"] == "work")
        work.update(slp4=3, frames=3)
        self.assertEqual(check(client, trace)["requests"][1]["work"]["slp4"], 3)
        del work["slp4"]
        self.assertNotIn("slp4", check(client, trace)["requests"][1]["work"])
        del work["slp3"]
        with self.assertRaises(ValueError):
            check(client, trace)

    def test_distinguishes_empty_interrupted_and_resumed_bodies(self):
        result = check(*pair())
        phases = result["phases"]
        self.assertEqual(phases["open"]["counts"]["empty_gets"], 1)
        self.assertNotIn("first_data", phases["open"]["get"])
        self.assertEqual(phases["shutdown"]["counts"]["get_bytes"], 7)
        self.assertEqual(phases["repeat"]["counts"], {})
        self.assertEqual(result["requests"][2]["http_status"], 429)
        self.assertEqual(result["requests"][1]["after_abandonment_ns"], 30)
        first = phases["first"]
        self.assertEqual(first["counts"]["logical_gets"], 2)
        self.assertEqual(first["counts"]["retries"], 1)
        self.assertEqual(first["counts"]["gap_bytes"], 3)
        self.assertEqual(first["counts"]["polled_after_abandonment_bytes"], 6)
        self.assertEqual(first["counts"]["unresolved_transfer_bytes"], 9)
        self.assertEqual(first["get"]["first_data"]["samples"], 3)
        self.assertEqual(first["get"]["remaining_body"], {
            "samples": 2, "p50_ns": 2, "p95_ns": 2, "p99_ns": 2,
        })

    def test_background_request_keeps_its_original_phase_across_shutdown(self):
        client, trace = pair()
        at = next(t for t in trace if t.get("index") == 5)
        at["queued_ns"] = 79
        report = check(client, trace)
        self.assertEqual(report["phases"]["background"]["counts"]["get_bytes"], 7)
        self.assertNotIn("shutdown", report["phases"])

    def test_refuses_invalid_shutdown_and_query_order(self):
        for mark in ("query", "shutdown", "draining"):
            client, trace = pair()
            next(t for t in trace if t["kind"] == mark)["ns"] = 0
            with self.subTest(mark=mark), self.assertRaises(ValueError):
                check(client, trace)

    def test_refuses_out_of_order_missing_extra_and_misattributed_records(self):
        client, trace = pair()
        for key, value in [("first_ns", 2), ("index", 2), ("id", 3),
                           ("abandoned_bytes", 8), ("path", "forbidden")]:
            changed = copy.deepcopy(trace)
            changed[0][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                check(client, changed)
        for shortened in (trace[:-1], trace[1:], trace + [trace[-1]]):
            with self.assertRaises(ValueError):
                check(client, shortened)
        with self.assertRaises(ValueError):
            check(client[1:], trace)
