"""Measure settled files and offline version pages without exporting their names."""
from collections import Counter, defaultdict
from hashlib import sha256
from heapq import merge
import os
import re
import stat


MAX_VERSIONS_PER_KEY = 65536
NAMESPACE = re.compile(r"catalog/shard-[0-9]+/topic-[0-9a-f]{32}/partition-[0-9]+/")
TRANSACTION = re.compile(r"transactions/[0-9a-f]{32}/")
GROUP = re.compile(r"groups/[0-9]{20}/")
ARTIFACT = re.compile(r"(payload|query-index|dictionary-catalog|dictionary)-[a-zA-Z0-9_.-]{1,128}-[0-9a-f]{64}")
DIRECTORIES = {
    "stream": "stream", "tier-spool": "spool", "tier-control-cache": "control_cache",
    "tier-payload-cache": "payload_cache", "index-journal": "index_journal",
    "native-append-receipts-v2": "receipts",
}
ROOT_FILES = {
    "LOCK": "store_metadata", "FORMAT": "store_metadata",
    "native-append-receipts-v1.json": "receipts", "delete-catalog-v1.json": "delete_catalog",
    "lifetime-metric-rollups-v1.msgpack": "rollups",
}


def component(key):
    """Match the catalog writer's namespace and whole physical artifacts only."""
    namespace = NAMESPACE.match(key)
    if not namespace:
        return "unknown"
    suffix = key[namespace.end():]
    if suffix in {"CURRENT", "PENDING"}:
        return "catalog_control"
    transaction = TRANSACTION.match(suffix)
    if not transaction:
        return "unknown"
    path = suffix[transaction.end():]
    if re.fullmatch(r"roots/root-[0-9]{20}-[0-9a-f]{64}\.json", path):
        return "catalog_root"
    if re.fullmatch(r"pages/page-[0-9]{20}-[0-9a-f]{64}\.json", path):
        return "catalog_page"
    group = GROUP.match(path)
    if not group:
        return "unknown"
    name = path[group.end():]
    if re.fullmatch(r"manifest-[0-9a-f]{64}\.(bin|json)", name):
        return "manifest"
    artifact = ARTIFACT.fullmatch(name)
    return artifact[1].replace("-", "_") if artifact else "unknown"


def local_component(parts):
    if parts[0] == "objects":
        return component("/".join(parts[1:]))
    if parts[0] == "server" and len(parts) > 1:
        parts = parts[1:]
    labels = ROOT_FILES if len(parts) == 1 else DIRECTORIES
    return labels.get(parts[0], "unknown")


def local_bytes(path):
    """One pass over an offline writer's dedicated data directory."""
    totals = defaultdict(Counter)

    def visit(directory, parts):
        if len(parts) > 64:
            raise ValueError("local directory exceeds depth limit")
        with os.scandir(directory) as entries:
            for entry in entries:
                info = entry.stat(follow_symlinks=False)
                if info.st_dev != root.st_dev:
                    raise ValueError("local inventory crosses a filesystem")
                child = (*parts, entry.name)
                if stat.S_ISDIR(info.st_mode):
                    visit(entry.path, child)
                elif stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
                    totals[local_component(child)].update(
                        files=1, apparent_bytes=info.st_size, allocated_bytes=512 * info.st_blocks)
                else:
                    raise ValueError("shared, linked or unsupported local entry")

    try:
        root = os.lstat(path)
        if not stat.S_ISDIR(root.st_mode):
            raise ValueError("expected a dedicated local directory")
        visit(path, ())
    except OSError:
        raise ValueError("could not inventory all local files") from None
    return dict(totals)


def text(value):
    if not isinstance(value, str) or not 0 < len(value.encode()) <= 1024 or "\0" in value:
        raise ValueError("missing or oversized inventory identity")
    return value


def page_entries(page, scope, cursor):
    """Require a complete, delimiter-free ListObjectVersions response."""
    bucket = text(page.get("Name"))
    prefix = text(page.get("Prefix"))
    if (not prefix.endswith("/") or any(p in ("", ".", "..") for p in prefix[:-1].split("/"))
            or sha256(bucket.encode() + b"\0" + prefix[:-1].encode()).hexdigest() != scope):
        raise ValueError("inventory scope differs from run")
    if (page.get("KeyMarker", ""), page.get("VersionIdMarker", "")) != cursor:
        raise ValueError("missing or reordered inventory page")
    versions, markers = page.get("Versions", []), page.get("DeleteMarkers", [])
    limit = page.get("MaxKeys", 1000)
    if (type(page.get("IsTruncated")) is not bool or type(limit) is not int
            or not isinstance(versions, list) or not isinstance(markers, list)
            or not 0 < len(versions) + len(markers) <= limit <= 1000
            or page.get("CommonPrefixes") or page.get("Delimiter") or page.get("EncodingType")
            or "Contents" in page or "NextToken" in page):
        raise ValueError("expected a bounded, unfiltered version page")
    for row in (*versions, *markers):
        if (not isinstance(row, dict) or not text(row.get("Key")).startswith(prefix)
                or type(row.get("IsLatest")) is not bool):
            raise ValueError("invalid object version or marker")
        text(row.get("VersionId"))
    # Version markers are opaque. MinIO can append a listing-cache token to
    # the tail key. Validate the suffix without stripping it from the cursor.
    following = page.get("NextKeyMarker", ""), page.get("NextVersionIdMarker", "")
    if page["IsTruncated"]:
        tail = max(items[-1]["Key"] for items in (versions, markers) if items)
        key, version = following
        text(version)
        if (not isinstance(key, str) or not key.startswith(tail) or following == cursor
                or (key != tail and not re.fullmatch(
                    r"\[minio_cache:[^\[\]\x00-\x1f]{1,128}\]", key[len(tail):]))):
            raise ValueError("invalid inventory continuation")
    elif following != ("", ""):
        raise ValueError("unexpected continuation on terminal page")
    entries = merge(((v, False) for v in versions), ((m, True) for m in markers),
                    key=lambda entry: entry[0]["Key"])
    return prefix, entries, following if page["IsTruncated"] else None


def version_rows(pages, scope, storage_class, coverage):
    """Stream in key order, keeping only the active key's version and cursor hashes."""
    cursor = ("", "")
    previous = ""
    seen = set()
    cursors = set()
    has_latest = False
    priced = isinstance(storage_class, str) and re.fullmatch(r"[A-Z0-9_]{1,64}", storage_class)
    coverage.update(pages=0, keys=0, versions=0, delete_markers=0, unpriced_versions=0)
    for page in pages:
        if cursor is None or not isinstance(page, dict):
            raise ValueError("invalid or excess inventory page")
        prefix, entries, cursor = page_entries(page, scope, cursor)
        coverage["pages"] += 1
        for row, deleted in entries:
            key = row["Key"]
            if key != previous:
                if key < previous or (previous and not has_latest):
                    raise ValueError("unordered keys or missing current version")
                seen.clear()
                cursors.clear()
                previous, has_latest = key, False
                coverage["keys"] += 1
            version = sha256(row["VersionId"].encode()).digest()
            if len(seen) >= MAX_VERSIONS_PER_KEY or version in seen or (has_latest and row["IsLatest"]):
                raise ValueError("too many versions, duplicate version or multiple current versions")
            seen.add(version)
            has_latest |= row["IsLatest"]
            if deleted:
                coverage["delete_markers"] += 1
                continue
            if not priced or row.get("StorageClass") != storage_class:
                coverage["unpriced_versions"] += 1
            coverage["versions"] += 1
            yield component(key[len(prefix):]), row.get("Size"), row["IsLatest"]
        if not has_latest:
            raise ValueError("missing current version in inventory")
        if cursor is not None:
            marker = sha256(cursor[0].encode() + b"\0" + cursor[1].encode()).digest()
            if marker in cursors:
                raise ValueError("repeated inventory continuation")
            cursors.add(marker)
    if cursor is not None:
        raise ValueError("missing or truncated inventory")
