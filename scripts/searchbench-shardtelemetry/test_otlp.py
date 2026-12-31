"""Synthetic HTTP byte streams and version pages, with no listener or object store."""
from hashlib import sha256
import http.client
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import accounting
import join_otlp
import otlp_wire
import stream
from test_inventory import RATES, SCOPE, page, version
from test_loader import LEGACY_LOG, artifacts, attempt, lines, upload
import verify_loader


class InterruptedReply(BytesIO):
    """Supply a prefix to the HTTP buffer, then fail instead of returning EOF."""

    def __init__(self, prefix, error):
        super().__init__(prefix)
        self.error = error

    def readinto(self, buffer):
        count = super().readinto(buffer)
        if not count:
            raise self.error()
        return count


class Peer:
    """Consume the real HTTP serializer's output a few bytes at a time."""

    def __init__(self, reply, limit=None):
        self.reply = reply
        self.limit = limit
        self.request = bytearray()

    def send(self, data):
        amount = min(17, len(data))
        if self.limit is not None:
            amount = min(amount, self.limit - len(self.request))
        self.request.extend(data[:amount])
        return amount

    def settimeout(self, timeout):
        pass

    def makefile(self, mode, buffering):
        return BytesIO(self.reply) if isinstance(self.reply, bytes) else self.reply

    def close(self):
        pass


def evidence(root, wire, receipt, pin):
    """Independent synthetic inputs. Exercise the stock fold and admission checks."""
    manifest = root / "pin.json"
    manifest.write_bytes(stream.line(pin))
    rates = root / "rates.json"
    rates.write_bytes(stream.line(dict(RATES, per_1000=dict(RATES["per_1000"], LIST="0.003"))))
    versions = root / "versions.jsonl"
    versions.write_bytes(stream.line(page(version())))
    writer = root / "writer"
    writer.mkdir()
    (writer / "FORMAT").write_bytes(b"fixture")
    entries = [
        upload(),
        attempt(operation="LIST", phase="inventory", component="catalog", useful_bytes=0),
        attempt(failed=True, received_bytes=3, useful_bytes=0, useful_ranges=[], billable_transfer_bytes=3),
        attempt(retry=True, useful_ranges=[[0, 13], [40, 100]]),
    ]
    entries.append(dict(kind="end", complete=True, records=len(entries), arm="legacy-otlp", run="fixture",
                        source_id=pin["source_id"], scope_sha256=SCOPE, receipt_sha256=stream.digest(receipt),
                        rates_sha256=stream.digest(rates), versions_sha256=stream.digest(versions)))
    physical = root / "attempts.jsonl"
    physical.write_bytes(lines(entries).getvalue())
    return dict(manifest=manifest, receipt=receipt, wire=wire, physical=physical, rates=rates,
                versions=versions, local_data=writer, output=root / "observations.jsonl")


class JoinTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        wire = root / "wire.jsonl"
        receipt = root / "receipt.txt"
        receipt.write_text(LEGACY_LOG)
        pin, _, self.cold, _, self.witness = artifacts("legacy-otlp")
        identity = dict(source_id=pin["source_id"], scope_sha256=SCOPE,
                        run_sha256=sha256(b"fixture").hexdigest())
        with wire.open("xb") as file:
            recorder = otlp_wire.Wire(file, identity)
            for body in (b"test", None):
                response = b"200 OK" if body else b"204 No Content"
                peer = Peer(b"HTTP/1.1 " + response + b"\r\nContent-Length: 0\r\n\r\n")
                with recorder.exchange("127.0.0.1", 80, 2, len(body) if body else None) as exchange:
                    exchange.sock = peer
                    exchange.request("POST", "/v1/logs" if body else "/flush", body=body)
                    exchange.getresponse().read(100)
            recorder.finish(LEGACY_LOG)
        self.args = evidence(root, wire, receipt, pin)

    def test_inventory_billing_and_retry_pass_stock_checks(self):
        args = self.args
        join_otlp.join(**args)
        self.assertEqual(args["output"].stat().st_mode & 0o777, 0o600)
        with args["output"].open("rb") as source, args["versions"].open("rb") as versions:
            costs = accounting.fold(source, accounting.read_json(args["rates"]), 1000, versions=versions)
        costs["settled_local"] = accounting.local_bytes(args["local_data"])
        self.assertEqual(costs["inventory"]["payload"]["current_bytes"], 7)
        cold = costs["physical_attempts"]["s3/cold_verify/payload/GET"]
        self.assertEqual([cold[k] for k in ("attempts", "failures", "retries", "useful", "overfetch",
                                            "billable_transfer_bytes", "billable_requests")], [2, 1, 1, 73, 30, 103, 2])
        pin = accounting.read_json(args["manifest"])
        self.witness.update(scope_sha256=SCOPE, receipt_sha256=stream.digest(args["receipt"]))
        report = verify_loader.check(pin, verify_loader.legacy(args["receipt"], pin), self.cold, costs, self.witness)
        self.assertEqual(report["delivery"]["payload_wire"]["otlp_body_bytes"], 4)
        with self.assertRaises(FileExistsError):
            join_otlp.join(**args)

    def test_bad_evidence_never_publishes_a_trailer(self):
        for name, index, changes in [
            ("wire", 0, {"sent_bytes": 999}), ("wire", 1, {"failed": True}),
            ("wire", 2, {"receipt_sha256": "f" * 64}), ("wire", 2, None),
            ("physical", 0, {"failed": True}), ("physical", 1, {"failed": True}),
            ("physical", 2, {"kind": "s3_client"}), ("physical", 2, {"billable_request": None}),
            ("physical", 3, {"useful_ranges": [[0, 7], [6, 72]]}),
            ("physical", 3, {"useful_ranges": [[28, 101]]}), ("physical", 3, {"useful_bytes": 1}),
            ("physical", 3, {"failed": True}), ("physical", 4, {"run": "other"}),
            ("physical", 4, {"scope_sha256": "f" * 64}), ("physical", 4, {"source_id": "f" * 64}),
            ("physical", 4, {"rates_sha256": "f" * 64}), ("physical", 4, {"versions_sha256": "f" * 64}),
            ("physical", 4, {"complete": False}), ("physical", 4, None),
        ]:
            with self.subTest(name=name, index=index, changes=changes):
                path = self.args[name]
                raw = path.read_bytes()
                rows = list(accounting.records(BytesIO(raw)))
                if changes is None:
                    del rows[index]
                else:
                    rows[index].update(changes)
                path.write_bytes(lines(rows).getvalue())
                with self.assertRaises(ValueError):
                    join_otlp.join(**self.args)
                self.assertFalse(self.args["output"].exists())
                path.write_bytes(raw)

    def test_null_cannot_hide_data_after_either_trailer(self):
        for name in ("wire", "physical"):
            path = self.args[name]
            raw = path.read_bytes()
            for extra in (b"", raw.splitlines(keepends=True)[0]):
                with self.subTest(name=name, additional_attempt=bool(extra)):
                    path.write_bytes(raw + b"null\n" + extra)
                    output = path.with_suffix(".extra" if extra else ".null")
                    with self.assertRaises(ValueError):
                        join_otlp.join(**dict(self.args, output=output))
                    self.assertFalse(output.exists())
            path.write_bytes(raw)

    def test_interrupted_buffered_reads_count_every_byte(self):
        for error in (TimeoutError, ConnectionResetError):
            for prefix in (b"HTTP/1.1 200 OK\r\nContent-Len",
                           b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nabc",
                           b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nabc"):
                with self.subTest(error=error, prefix=prefix):
                    output = BytesIO()
                    stream_in = InterruptedReply(prefix, error)
                    with self.assertRaises(error):
                        with otlp_wire.Wire(output, {}).exchange("127.0.0.1", 80, 2, 3) as exchange:
                            exchange.sock = Peer(stream_in)
                            exchange.request("POST", "/v1/logs", body=b"abc")
                            exchange.getresponse().read(64 << 10)
                    row, = accounting.records(BytesIO(output.getvalue()))
                    self.assertTrue(row["failed"])
                    self.assertEqual(row["received_bytes"], len(prefix))
                    self.assertTrue(stream_in.closed)

    def test_interrupted_http_retains_partial_counts_only(self):
        for limit, reply, error in [(9, b"", ConnectionError),
                                    (None, b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n", http.client.IncompleteRead)]:
            with self.subTest(limit=limit):
                output = BytesIO()
                peer = Peer(reply, limit)
                with self.assertRaises(error):
                    with otlp_wire.Wire(output, {}).exchange("127.0.0.1", 80, 2, 3) as exchange:
                        exchange.sock = peer
                        exchange.request("POST", "/v1/logs", body=b"abc")
                        exchange.getresponse()
                row, = accounting.records(BytesIO(output.getvalue()))
                self.assertTrue(row["failed"])
                self.assertEqual((row["sent_bytes"], row["received_bytes"]), (len(peer.request), len(reply)))
