"""Local files and synthetic offline pages only. No object store access."""
from contextlib import redirect_stdout
import hashlib
from io import BytesIO, StringIO
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import accounting
from test_loader import artifacts, attempt, lines, upload
import verify_loader


BUCKET, PREFIX = "private-bucket", "private-run/"
SCOPE = hashlib.sha256(BUCKET.encode() + b"\0" + PREFIX[:-1].encode()).hexdigest()
ROOT = "catalog/shard-0/topic-" + "a" * 32 + "/partition-1/"
TX = ROOT + "transactions/" + "b" * 32 + "/"
GROUP = TX + "groups/" + "0" * 20 + "/"
HASH = "c" * 64
PACK = GROUP + "payload-payload.pack-" + HASH
RATES = {"storage_class": "STANDARD", "minimum_object_bytes": 10, "bytes_per_unit": 1000,
         "per_1000": {"GET": "0.001", "PUT": "0.002"},
         "per_transfer_unit": "2", "per_storage_unit_month": "1"}


def version(key=PACK, size=7, identifier="private-latest", current=True):
    return dict(Key=PREFIX + key, VersionId=identifier, IsLatest=current,
                Size=size, StorageClass="STANDARD")


def page(*versions, **fields):
    return dict({"Name": BUCKET, "Prefix": PREFIX, "Versions": list(versions),
                 "IsTruncated": False}, **fields)


def split():
    marker = dict(KeyMarker=PREFIX + PACK, VersionIdMarker="private-latest")
    return [page(version(), IsTruncated=True, NextKeyMarker=marker["KeyMarker"],
                 NextVersionIdMarker=marker["VersionIdMarker"]),
            page(version(size=23, identifier="private-old", current=False),
                 version("private-unknown", size=0, identifier="null"), **marker)]


def ledger(extra=()):
    return lines([attempt(), upload(), *extra, dict(kind="end", records=2 + len(extra),
                 run="fixture", arm="declared", source_id="a" * 64, complete=True,
                 scope_sha256=SCOPE, receipt_sha256="f" * 64)])


def report(pages, rates=RATES, extra=()):
    return accounting.fold(ledger(extra), rates, 1000, versions=lines(pages))


class InventoryTest(unittest.TestCase):
    def test_regular_files_use_fixed_labels_and_measured_blocks(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            for name, label in [("server/stream/private-log", "stream"),
                                ("server/index-journal/private-file", "index_journal"),
                                ("objects/" + PACK, "payload"),
                                ("private-tenant/stream/x", "unknown")]:
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                with path.open("wb") as output:
                    output.write(b"1")
                    output.truncate(9000)
                totals = accounting.local_bytes(root)
                self.assertEqual(totals[label], dict(files=1, apparent_bytes=9000,
                                                      allocated_bytes=512 * path.stat().st_blocks))
                self.assertNotIn("private", json.dumps(totals))
            self.assertEqual(sum(t["files"] for t in totals.values()), 4)

    def test_store_metadata_is_only_recognized_at_the_store_root(self):
        from inventory import local_component

        for name in ("LOCK", "FORMAT"):
            self.assertEqual(local_component((name,)), "store_metadata")
            self.assertEqual(local_component(("server", name)), "store_metadata")
            self.assertEqual(local_component(("private", name)), "unknown")
            self.assertEqual(local_component((name, "other")), "unknown")

    def test_refuse_shared_symlink_or_unmeasured_local_data(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            data = root / "private-writer"
            data.mkdir()
            alias = root / "alias"
            alias.symlink_to(data)
            with self.assertRaises(ValueError):
                accounting.local_bytes(alias)
            member = data / "private-node"
            member.symlink_to(data)
            with self.assertRaises(ValueError):
                accounting.local_bytes(data)
            member.unlink()
            os.mkfifo(member)
            with self.assertRaises(ValueError):
                accounting.local_bytes(data)
            member.unlink()
            member.touch()
            os.link(member, root / "link")
            with self.assertRaises(ValueError):
                accounting.local_bytes(data)

    def test_cli_counts_versions_once_and_redacts_local_and_remote_names(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "pin").write_text(json.dumps(dict(source_id="a" * 64, reference={"rows": 1000})))
            (root / "prices").write_text(json.dumps(RATES))
            (root / "evidence").write_bytes(ledger().read())
            raw = lines(split()).read()
            (root / "pages").write_bytes(raw)
            data = root / "data"
            (data / "private-local").mkdir(parents=True)
            (data / "private-local/file").write_bytes(b"123")
            cmd = ["accounting.py", root / "pin", root / "evidence", root / "prices",
                   "--s3-versions", root / "pages", "--local-data", data]
            output = StringIO()
            with patch.object(sys, "argv", list(map(str, cmd))), redirect_stdout(output):
                accounting.main()
            result = json.loads(output.getvalue())
            self.assertNotIn("private", output.getvalue())
            self.assertNotIn(HASH, output.getvalue())
            self.assertEqual(result["settled_local"]["unknown"]["apparent_bytes"], 3)
            self.assertEqual(result["local_coverage"], {
                "files": 1, "allocated_bytes": 512 * (data / "private-local/file").stat().st_blocks,
                "apparent_bytes": 3, "classification_complete": False,
            })
            coverage = result["inventory_coverage"]
            self.assertEqual(coverage["sha256"], hashlib.sha256(raw).hexdigest())
            self.assertEqual((coverage["pages"], coverage["keys"], coverage["versions"]), (2, 2, 3))
            self.assertEqual((coverage["physical_bytes"], coverage["current_bytes"],
                              coverage["noncurrent_bytes"]), (30, 7, 23))
            self.assertFalse(coverage["classification_complete"])
            self.assertTrue(coverage["pricing_complete"])
            payload = result["inventory"]["payload"]
            self.assertEqual((payload["objects"], payload["physical_bytes"], payload["billed_bytes"]), (2, 30, 33))
            self.assertEqual((payload["current_bytes"], payload["noncurrent_bytes"]), (7, 23))
            self.assertEqual(result["inventory"]["unknown"]["billed_bytes"], 10)
            self.assertEqual(float(result["usd_per_million_rows"]["settled_storage_per_month"]), 43)
            self.assertEqual(result["all_phases"]["counts"]["attempts"], 2)
            pin, receipt, cold, _, witness = artifacts()
            witness["scope_sha256"] = SCOPE
            self.assertTrue(verify_loader.check(pin, receipt, cold, result, witness)["typed_readback"])
            for counts in (None, dict(coverage, delete_markers=1), dict(coverage, unpriced_versions=1),
                           dict(coverage, sha256="bad")):
                with self.assertRaises(ValueError):
                    verify_loader.check(pin, receipt, cold, dict(result, inventory_coverage=counts), witness)

    def test_exact_catalog_roles_and_unknown_keys_keep_whole_objects(self):
        keys = {
            ROOT + "CURRENT": "catalog_control", ROOT + "PENDING": "catalog_control",
            TX + "pages/page-" + "1" * 20 + "-" + HASH + ".json": "catalog_page",
            TX + "roots/root-" + "1" * 20 + "-" + HASH + ".json": "catalog_root",
            GROUP + "manifest-" + HASH + ".bin": "manifest",
            GROUP + "manifest-" + HASH + ".json": "manifest",
            GROUP + "query-index-query-index.sltqix-" + HASH: "query_index",
            GROUP + "dictionary-file-" + HASH: "dictionary",
            GROUP + "dictionary-catalog-map-" + HASH: "dictionary_catalog",
            PACK: "payload", "private/" + PACK: "unknown", GROUP + "payload-short": "unknown",
        }
        result = report([page(*(version(k) for k in sorted(keys)))])
        self.assertEqual({k: c["objects"] for k, c in result["inventory"].items()},
                         {v: list(keys.values()).count(v) for v in set(keys.values())})
        self.assertEqual(sum(c["physical_bytes"] for c in result["inventory"].values()), 7 * len(keys))

    def test_versions_behind_delete_markers_or_unpriced_classes_do_not_establish_cost(self):
        marker = dict(Key=PREFIX + PACK, VersionId="private-marker", IsLatest=True)
        deleted = page(version(current=False), DeleteMarkers=[marker])
        mixed = page(version(), dict(version("unknown"), StorageClass="DIFFERENT"))
        for item in (deleted, mixed, page(dict(version(), StorageClass=None))):
            result = report([item])
            self.assertFalse(result["inventory_coverage"]["pricing_complete"])
            self.assertIsNone(result["usd_per_million_rows"]["settled_storage_per_month"])
            self.assertEqual(result["inventory"]["payload"]["physical_bytes"], 7)
            self.assertIsNone(result["inventory"]["payload"]["billed_bytes"])
            result["settled_local"] = {"stream": {"files": 1}}
            pin, receipt, *_ = artifacts()
            with self.assertRaises(ValueError):
                verify_loader.physical(result, receipt, pin)
        self.assertEqual(report([deleted])["inventory"]["payload"]["noncurrent_bytes"], 7)
        only_marker = report([page(DeleteMarkers=[marker])])
        self.assertEqual(only_marker["inventory_coverage"]["delete_markers"], 1)
        self.assertEqual(only_marker["inventory"], {})
        self.assertIsNone(only_marker["usd_per_million_rows"]["settled_storage_per_month"])
        missing_class = report(split(), {k: v for k, v in RATES.items() if k != "storage_class"})
        self.assertEqual(missing_class["inventory_coverage"]["unpriced_versions"], 3)

    def test_unknown_or_historical_bytes_cannot_prove_a_current_payload(self):
        result = report([page(version("private-unknown"))])
        result["settled_local"] = {"stream": {"files": 1}}
        pin, receipt, *_ = artifacts()
        with self.assertRaisesRegex(ValueError, "current payload"):
            verify_loader.physical(result, receipt, pin)
        historical = report([page(version(size=0), version(identifier="old", current=False))])
        historical["settled_local"] = result["settled_local"]
        with self.assertRaisesRegex(ValueError, "current payload"):
            verify_loader.physical(historical, receipt, pin)

    def test_reject_truncation_replay_scope_drift_and_mixed_sources(self):
        first, last = split()
        for bad in ([], [first], [last], [first, last, last], [page(version(), version())],
                    [first, dict(last, KeyMarker="wrong")], [first, dict(last, Name="different")],
                    [first, dict(last, VersionIdMarker="wrong")], [first, dict(last, Versions=[version()])],
                    [first, dict(last, Versions=[version(current=False)])],
                    [dict(first, NextKeyMarker=[]), last],
                    [first, dict(last, Versions=[version(identifier="private-second")])],
                    [page(version(current=False))], [page(version(), Prefix="private-other/")],
                    [page(dict(version(), Key="outside"))], [page(dict(version(), VersionId=""))],
                    [page(version("x" * 1025))], [page(version(identifier="x" * 1025))],
                    [page(dict(version(), Size=True))], [page(version(), IsTruncated=0)],
                    [page(version(), NextKeyMarker=PREFIX + PACK)],
                    [page(version(), CommonPrefixes=[{"Prefix": "private/"}])],
                    [page(version("z"), version("a"))], [page(version(), MaxKeys=0)],
                    [page(version(), Contents=[version()])]):
            with self.subTest(count=len(bad)), self.assertRaises(ValueError):
                report(bad)
        with self.assertRaises(ValueError):
            report(split(), extra=[dict(kind="object", component="payload", bytes=7)])
        with self.assertRaises(ValueError):
            accounting.fold(ledger(), RATES, 1000, versions=BytesIO(lines(split()).read()[:-1]))

    def test_opaque_version_cursor_and_cache_suffix_must_continue_exactly(self):
        first, last = split()
        tail = first["NextKeyMarker"]
        marked = tail + "[minio_cache:v2,return:]"
        for key in (tail, marked):
            start = dict(first, NextKeyMarker=key, NextVersionIdMarker="opaque")
            end = dict(last, KeyMarker=key, VersionIdMarker="opaque")
            self.assertEqual(report([start, end])["inventory_coverage"]["versions"], 3)
            for bad in (dict(end, KeyMarker=tail + "x"), dict(end, VersionIdMarker="stale")):
                with self.assertRaises(ValueError):
                    report([start, bad])
            again = dict(start, KeyMarker=key, VersionIdMarker="opaque",
                         Versions=[version(identifier="older", current=False)])
            with self.assertRaises(ValueError):
                report([start, again, end])
        for suffix in ("wrong", "[minio_cache:]", "[minio_cache:open", "[minio_cache:ok]extra"):
            with self.assertRaises(ValueError):
                report([dict(first, NextKeyMarker=tail + suffix), dict(last, KeyMarker=tail + suffix)])
        for marker in ("", None, "v" * 1025):
            with self.assertRaises(ValueError):
                report([dict(first, NextVersionIdMarker=marker), dict(last, VersionIdMarker=marker)])

    def test_limits_bound_each_page_and_one_key_even_when_split_across_pages(self):
        with self.assertRaises(ValueError):
            report([page(*(version(str(i).zfill(4)) for i in range(1001)))])
        with self.assertRaises(ValueError):
            accounting.fold(ledger(), RATES, 1000, versions=BytesIO(b"x" * ((4 << 20) + 1) + b"\n"))

    def test_active_key_bound_across_pages(self):
        from inventory import MAX_VERSIONS_PER_KEY, version_rows

        def pages(count):
            marker = {}
            for start in range(0, count, 1000):
                stop = min(start + 1000, count)
                group = (version(identifier=str(i), current=i == 0) for i in range(start, stop))
                current = page(*group, **marker)
                marker = dict(KeyMarker=PREFIX + PACK, VersionIdMarker=str(stop - 1))
                if stop < count:
                    current.update(IsTruncated=True, NextKeyMarker=marker["KeyMarker"],
                                   NextVersionIdMarker=marker["VersionIdMarker"])
                yield current

        def observed(count):
            return sum(1 for _ in version_rows(pages(count), SCOPE, "STANDARD", {}))

        self.assertEqual(observed(MAX_VERSIONS_PER_KEY), MAX_VERSIONS_PER_KEY)
        with self.assertRaisesRegex(ValueError, "too many versions"):
            observed(MAX_VERSIONS_PER_KEY + 1)
