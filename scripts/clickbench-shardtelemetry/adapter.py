"""Check ClickBench queries on a pinned pair of typed projections."""
import argparse
import ctypes
import datetime as dt
import hashlib
import importlib.metadata
import json
import math
import os
from pathlib import Path
import platform
import re
import resource
import select
import signal
import subprocess
import sys
from tempfile import NamedTemporaryFile, TemporaryDirectory, TemporaryFile
from threading import Timer
import time
import traceback

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "searchbench-shardtelemetry"))
import inventory

REVISION = "f5ce0b18c97a87d4aa82efa76186237fb5a4e396"
DATASET = "https://datasets.clickhouse.com/hits_compatible/hits.parquet"
ROWS = 99_997_497
PINS = {
    "clickhouse/create.sql": "40c3d968ef778a6afaeea0312b2f298e35628c03500601f9ab9bcf8f50c1a96e",
    "clickhouse/queries.sql": "a7d6673357348ee9680443216b6f26f30d1dce9f313b419d38502417b2c2a219",
    "duckdb/create.sql": "8065807651b163ab7006b8e451d820e2f6ddc757a6c6bd033800fe1dbc3f81e7",
    "duckdb/load": "3c0fbb6ccb26a2f30a9594bd3a6ded8705ef10e141ea79908cbca95bf83b67ad",
    "duckdb/queries.sql": "274ffe1c4f83baad2fc177bbb6773bbdab0db779faeb2970de8cc531292a5dc6",
}
UNSUPPORTED = {
    4: "No scalar average over signed 64-bit inputs with a widened sum",
    **{q: "No grouped COUNT DISTINCT" for q in (9, 10, 11, 12, 14)},
    19: "No minute-of-hour grouping expression",
    **{q: "No substring LIKE predicate" for q in (21, 22, 23, 24)},
    28: "No byte length expression or HAVING",
    29: "No regular expression replacement or HAVING",
    40: "No CASE group expression",
    41: "No disjunctive IN predicate",
}


def sha256(path):
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def workload(root):
    for name, pin in PINS.items():
        if sha256(root / name) != pin:
            raise ValueError(f"wrong upstream bytes for {name}")
    queries = (root / "duckdb/queries.sql").read_text().splitlines()
    names = re.findall(r"^ +([a-zA-Z0-9_]+) .+ NOT NULL,$",
                       (root / "clickhouse/create.sql").read_text(), re.M)
    if len(names) != 105 or len(queries) != 43:
        raise ValueError("unexpected workload dimensions")
    return names, queries


def source_value(name, value):
    # The original Parquet carries integer seconds and days, not Arrow timestamps.
    if value is None:
        raise ValueError(f"null in {name}")
    if name in {"EventTime", "ClientEventTime", "LocalEventTime"}:
        if type(value) is not int or not -(1 << 63) <= value * 10**9 < 1 << 63:
            raise ValueError(f"invalid epoch seconds in {name}")
        return value * 10**9
    if name == "EventDate" and (type(value) is not int or not -(1 << 31) <= value < 1 << 31):
        raise ValueError("invalid epoch days")
    return value.decode("utf-8", "strict") if isinstance(value, bytes) else value


def write_source(path, names, sink):
    """Use Arrow, not the reference SQL engine, to feed the measured writer."""
    import pyarrow.parquet as pq

    source = pq.ParquetFile(path)
    if source.metadata.num_rows != ROWS or source.schema_arrow.names != names:
        raise ValueError("wrong input row count or field order")
    for batch in source.iter_batches(batch_size=4096, use_threads=False):
        for raw in zip(*(array.to_pylist() for array in batch.columns), strict=True):
            row = [source_value(name, item) for name, item in zip(names, raw, strict=True)]
            sink.write((json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n").encode())


def reference(path, upstream, scratch, memory_mib, spill_mib):
    """A separate Parquet decoder binds the independently pinned DuckDB DDL by name."""
    import duckdb

    db = duckdb.connect(config={"memory_limit": f"{memory_mib}MiB", "threads": "1",
                                "temp_directory": str(scratch),
                                "max_temp_directory_size": f"{spill_mib}MiB"})
    db.execute("SET TimeZone='UTC'")
    db.execute((upstream / "duckdb/create.sql").read_text())
    fields = [(row[0], row[1]) for row in db.execute("DESCRIBE hits").fetchall()]
    db.execute("DROP TABLE hits")
    if len(fields) != 105:
        raise ValueError("unexpected reference schema")
    escaped = str(path).replace("'", "''")
    parquet = f"read_parquet('{escaped}', binary_as_string=true, file_row_number=true)"
    physical = {r[0]: r[1] for r in db.execute(f"DESCRIBE SELECT * FROM {parquet}").fetchall()}
    integers = {"TINYINT", "SMALLINT", "INTEGER", "BIGINT",
                "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT"}
    select = []
    expected = ["file_row_number"]
    tags = []
    for name, sql in fields:
        ident = f'"{name}"'
        if sql in {"DATE", "TIMESTAMP"} and physical.get(name) not in integers:
            # SQL casts of floats or decimals could round an invalid epoch value.
            db.close()
            raise ValueError(f"expected integer epoch values for {name}")
        if sql == "TIMESTAMP":
            # Follow the pinned duckdb/load independently of the Arrow conversion.
            source = f"epoch_ms(CAST({ident} AS BIGINT) * 1000)"
            expected.append(f"epoch_ns({ident})")
            tags.append("Int64")
        elif sql == "DATE":
            # The day-count overload accepts INTEGER. A strict cast checks
            # wider Parquet integers for overflow before constructing the date.
            source = f"make_date(CAST({ident} AS INTEGER))"
            expected.append(f"date_diff('day', DATE '1970-01-01', {ident})")
            tags.append("Int32")
        else:
            source = ident
            expected.append(ident)
            tags.append({"SMALLINT": "Int32", "INTEGER": "Int32",
                         "BIGINT": "Int64", "VARCHAR": "String"}[sql])
        select.append(f"CAST({source} AS {sql}) AS {ident}")
    db.execute(f"CREATE VIEW hits AS SELECT file_row_number, {', '.join(select)} FROM {parquet}")
    # One file, one reader thread. Verify file_row_number on every row rather
    # than requiring a blocking sort of all 105 fields.
    return db, tags, f"SELECT {', '.join(expected)} FROM hits"


def reference_rows(db, statement):
    # Use a relation here. A DB-API execute result can materialize the full scan.
    with db.sql(statement).to_arrow_reader(4096) as reader:
        for batch in reader:
            yield from zip(*(column.to_pylist() for column in batch.columns), strict=True)


def check_row(ordinal, expected, actual, tags):
    position, cells = actual
    if (type(position) is not int or position != ordinal
            or type(expected[0]) is not int or expected[0] != ordinal
            or len(cells) != len(tags) or len(expected) != len(tags) + 1):
        raise ValueError(f"missing or misaligned row {ordinal}")
    for index, (cell, value, tag) in enumerate(zip(cells, expected[1:], tags, strict=True)):
        if (value is None or not isinstance(cell, dict) or cell != {tag: value}
                or type(cell[tag]) is not type(value)):
            raise ValueError(f"typed mismatch at row {ordinal}, column {index}")


def verify(rows, stream, tags):
    seen = 0
    for expected in rows:
        line = stream.readline()
        if not line:
            raise ValueError("short archive readback")
        check_row(seen, expected, json.loads(line), tags)
        seen += 1
    if seen != ROWS or stream.read(1):
        raise ValueError("wrong reference or archive length")
    return seen


def reference_sql(number, sql):
    # Native ORDER BY is stable. Break ties at the source before LIMIT and OFFSET,
    # including groups first seen in the middle of an input batch.
    if number == 18:
        return sql.replace(" LIMIT ", " ORDER BY min(file_row_number) LIMIT ")
    if number in {8, 13, 15, 16, 17, 31, 32, 33, 34, 35, 36, 37, 38, 39, 42}:
        return sql.replace(" DESC", " DESC, min(file_row_number)")
    if number in {25, 26, 27}:
        return sql.replace(" LIMIT ", ", file_row_number LIMIT ")
    return sql


def canonical(value):
    if type(value) is dt.datetime:
        return (value - dt.datetime(1970, 1, 1)) // dt.timedelta(microseconds=1) * 1000
    if type(value) is dt.date:
        return (value - dt.date(1970, 1, 1)).days
    return value


def outcome(number, status, reason):
    return dict(number=number, status=status, reason=reason, seconds=[None] * 3)


def same_answer(got, expected):
    return (got == expected and
            all(type(x) is type(y) for row, other in zip(got, expected, strict=True)
                for x, y in zip(row, other, strict=True)))


def trials(number, expected, records):
    if len(records) != 3:
        return outcome(number, "failed", "incomplete trial set")
    if any(not same_answer(r["answer"], expected) for r in records):
        return outcome(number, "mismatch", "ordered answer differs from independent SQL")
    for record in records:
        if (type(record.get("peak_rss_kib")) is not int or record["peak_rss_kib"] <= 0
                or any(type(record.get(k)) not in (int, float) or not math.isfinite(record[k])
                       or record[k] < 0 for k in ("seconds", "startup", "cpu_ns"))):
            return outcome(number, "failed", "invalid trial observations")
    return dict(number=number, status="verified", startup=records[0]["startup"],
                cpu_ns=[r["cpu_ns"] for r in records],
                peak_rss_kib=[r["peak_rss_kib"] for r in records],
                seconds=[r["seconds"] for r in records])


def storage(s3, prefix, bucket):
    scope = hashlib.sha256((bucket + "\0" + prefix).encode()).hexdigest()
    def decoded_pages():
        pages = s3.get_paginator("list_object_versions").paginate(Bucket=bucket, Prefix=prefix + "/")
        for page in pages:
            # Botocore automatically requests URL encoding and returns decoded keys
            # when the caller omits EncodingType. The inventory checks decoded pages.
            if page.get("EncodingType") == "url":
                page = {k: v for k, v in page.items() if k != "EncodingType"}
            yield page

    totals = {}
    coverage = {}
    for name, size, latest in inventory.version_rows(decoded_pages(), scope, "STANDARD", coverage):
        if type(size) is not int or size < 0:
            raise ValueError("missing version size")
        counts = totals.setdefault(name, {"all_versions": 0, "current": 0})
        counts["all_versions"] += size
        if latest:
            counts["current"] += size
    if not coverage["versions"]:
        raise ValueError("no settled archive objects")
    return dict(bytes=totals, coverage=coverage, scope=scope)


def query_process(command, timeout):
    """Time startup through readiness, then each request through the full response."""
    start = time.monotonic()
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        timer = Timer(max(0, timeout - (time.monotonic() - start)), proc.kill)
        timer.start()
        try:
            if proc.stdout.readline() != b"ready\n":
                raise RuntimeError("reader startup failed")
            startup = time.monotonic() - start
            records = []
            for _ in range(3):
                begin = time.monotonic()
                proc.stdin.write(b"\x01")
                proc.stdin.flush()
                line = proc.stdout.readline()
                elapsed = time.monotonic() - begin
                if line == b"capacity\n":
                    raise BufferError("native group or query capacity exceeded")
                record = json.loads(line)
                records.append(dict(record, seconds=elapsed, startup=startup))
            if proc.wait() or proc.stdout.read(1):
                raise RuntimeError("native query failed")
            return records
        finally:
            timer.cancel()
            timer.join()
            if proc.poll() is None:
                proc.kill()
                proc.wait()
            if time.monotonic() - start >= timeout:
                raise subprocess.TimeoutExpired(command, timeout)


def final_check(report, path, expected):
    try:
        if sha256(path) != expected:
            raise ValueError("reference input changed")
    except Exception:
        report["queries"] = [outcome(row["number"], "failed", "reference pin lost")
                             if row["status"] == "verified" else row for row in report["queries"]]
        raise


def run(args, report):
    import boto3

    names, sql = workload(args.upstream)
    if not re.fullmatch("[a-f0-9]{64}", args.sha256) or sha256(args.input) != args.sha256:
        raise ValueError("Parquet checksum mismatch")
    bucket, prefix = os.environ["ST_S3_BUCKET"], os.environ["ST_S3_PREFIX"]
    if any(part in {"", ".", ".."} for part in prefix.split("/")):
        raise ValueError("use a fresh dedicated S3 prefix")
    s3 = boto3.client("s3", region_name=os.environ["ST_S3_REGION"])
    existing = s3.list_object_versions(Bucket=bucket, Prefix=prefix + "/", MaxKeys=1)
    if existing.get("Versions") or existing.get("DeleteMarkers"):
        raise ValueError("archive already used")

    def command(directory, *action):
        return [args.binary, "--ddl", args.upstream / "clickhouse/create.sql",
                "--directory", args.output / directory, *action]

    start = time.monotonic()
    with subprocess.Popen(command("writer", "load"), stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE) as writer:
        with writer.stdin:
            write_source(args.input, names, writer.stdin)
        receipt = writer.stdout.read()
        if writer.wait():
            raise RuntimeError("writer did not settle")
    elapsed = time.monotonic() - start
    loaded = json.loads(receipt)
    if (loaded["logical_rows"] != ROWS or loaded["physical_rows"] != 2 * ROWS
            or type(loaded.get("writer_peak_rss_kib")) is not int or loaded["writer_peak_rss_kib"] <= 0):
        raise ValueError("incomplete load receipt")
    report["load"] = dict(loaded, elapsed=elapsed, rows_per_second=ROWS / elapsed,
                          settled_files=inventory.local_bytes(args.output / "writer"))
    report["archive"] = storage(s3, prefix, bucket)
    if sha256(args.input) != args.sha256:
        raise ValueError("input changed during load")
    with TemporaryDirectory(dir=args.output, prefix="reference-") as scratch:
        db, tags, statement = reference(args.input, args.upstream, scratch,
                                        args.reference_memory_mib, args.reference_spill_mib)
        try:
            with TemporaryDirectory(dir=args.output, prefix="readback-") as tmp:
                store = Path(tmp).resolve() / "data"
                start = time.monotonic()
                with subprocess.Popen(command(store, "readback"), stdout=subprocess.PIPE) as reader:
                    seen = verify(reference_rows(db, statement), reader.stdout, tags)
                    if reader.wait():
                        raise RuntimeError("archive reader failed")
                report["verified_rows"] = seen
                report["readback_and_reference_seconds"] = time.monotonic() - start
                report["reader_files"] = inventory.local_bytes(store)
            for index, query in enumerate(sql):
                number = index + 1
                if number in UNSUPPORTED:
                    continue
                with TemporaryDirectory(dir=args.output, prefix="reader-") as tmp:
                    store = Path(tmp).resolve() / "data"
                    try:
                        records = query_process(command(store, "query", str(number)), args.timeout)
                    except subprocess.TimeoutExpired:
                        row = outcome(number, "timeout", "three-trial process exceeded timeout")
                    except BufferError:
                        row = outcome(number, "capacity", "native result or group budget exceeded")
                    except (OSError, ValueError, RuntimeError):
                        row = outcome(number, "failed", "native reader failed, see private stderr")
                    else:
                        try:
                            answer = db.execute(reference_sql(number, query)).fetchall()
                            row = trials(number, [[canonical(v) for v in r] for r in answer], records)
                        except Exception as error:
                            row = outcome(number, "failed", f"reference or result error ({type(error).__name__})")
                    report["queries"][index] = row
        finally:
            db.close()
    final_check(report, args.input, args.sha256)


def worker(candidate, args):
    cap = args.process_address_space_mib << 20
    resource.setrlimit(resource.RLIMIT_AS, (cap, cap))
    os.umask(0o077)
    report = dict(
        upstream=REVISION, pins=PINS, input=DATASET, sha256=args.sha256,
        input_bytes=args.input.stat().st_size, binary_sha256=sha256(args.binary),
        revision=os.environ["ST_REVISION"], engine_ram_bytes=int(os.environ["ST_MAX_RAM_BYTES"]),
        packages={p: importlib.metadata.version(p) for p in ("pyarrow", "duckdb", "boto3")},
        platform=platform.platform(), cpus=sorted(os.sched_getaffinity(0)), timeout=args.timeout,
        cpu_model=next((s.split(":", 1)[1].strip() for s in Path("/proc/cpuinfo").read_text().splitlines()
                        if s.startswith("model name")), None),
        ram_bytes=os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE"),
        engine_ssd_bytes_per_store=int(os.environ["ST_MAX_SSD_BYTES"]),
        process_address_space_mib=args.process_address_space_mib, wall_timeout=args.wall_timeout,
        reference_memory_mib=args.reference_memory_mib, reference_spill_mib=args.reference_spill_mib,
        batch_rows=4096, shards=1, tenant_partitions=1, physical_rows_per_hit=2,
        coverage="partial", score=None, cache="no-cold: fresh reader, OS page cache retained",
        queries=[outcome(n, "unsupported", UNSUPPORTED[n]) if n in UNSUPPORTED else
                 outcome(n, "not_run", "load and readback required") for n in range(1, 44)],
    )
    try:
        run(args, report)
    except Exception as error:
        report["failure"] = type(error).__name__
        raise
    finally:
        for key, who in (("driver", resource.RUSAGE_SELF), ("children", resource.RUSAGE_CHILDREN)):
            usage = resource.getrusage(who)
            report[key] = dict(cpu_seconds=usage.ru_utime + usage.ru_stime,
                               peak_rss_kib=usage.ru_maxrss)
        json.dump(report, candidate, allow_nan=False)
        candidate.flush()


INTERRUPTS = (signal.SIGHUP, signal.SIGINT, signal.SIGTERM)


def guard(lifetime, deadline, job, args):
    """Own a private Linux session and reap any orphaned native children."""
    os.setsid()
    for sig in INTERRUPTS:
        signal.signal(sig, signal.SIG_IGN)
    signal.signal(signal.SIGCHLD, signal.SIG_DFL)
    # PR_SET_CHILD_SUBREAPER. This process has no children outside this run.
    if ctypes.CDLL(None).prctl(36, 1, 0, 0, 0):
        raise RuntimeError("cannot supervise descendants")
    if select.select([lifetime], [], [], 0)[0]:
        return False
    # Do not let the worker spawn anything before its own group and exit
    # notification are established. EOF on this gate denies startup.
    gate, release = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(release)
        os.close(lifetime)
        for sig in INTERRUPTS:
            signal.signal(sig, signal.SIG_DFL)
        if os.read(gate, 1) != b"1":
            os._exit(1)
        os.close(gate)
        job(*args)
        os._exit(0)
    os.close(gate)
    owned = completed = False
    try:
        os.setpgid(pid, pid)
        owned = True
        exit_fd = os.pidfd_open(pid)
        if time.monotonic() < deadline and not select.select([lifetime], [], [], 0)[0]:
            os.write(release, b"1")
            ready = select.select([exit_fd, lifetime], [], [], max(0, deadline - time.monotonic()))[0]
            completed = ready == [exit_fd] and time.monotonic() < deadline
    finally:
        os.close(release)
        # Keep our direct child unreaped until the last group signal. Even a
        # dead leader then pins the group ID, and no other session can join it.
        if owned:
            for sig in (signal.SIGTERM, signal.SIGKILL):
                try:
                    os.killpg(pid, sig)
                except ProcessLookupError:
                    break
                if sig == signal.SIGTERM and not completed:
                    time.sleep(0.2)
        _, status = os.waitpid(pid, 0)
        while True:
            try:
                os.waitpid(-1, 0)
                completed = False  # An uncollected child invalidates the run.
            except ChildProcessError:
                break
    return completed and status == 0


def supervise(timeout, job, *args):
    # Fork before importing threaded Parquet, SQL or SDK libraries. A lifetime
    # pipe also notifies the guardian on abrupt supervisor death, even SIGKILL.
    deadline = time.monotonic() + timeout
    lifetime, writer = os.pipe()
    with os.fdopen(writer, "wb", buffering=0) as owner:
        def interrupt(_sig, _frame):
            owner.close()

        previous = {sig: signal.signal(sig, interrupt) for sig in INTERRUPTS}
        try:
            guardian = os.fork()
            if guardian == 0:
                try:
                    owner.close()
                    ok = guard(lifetime, deadline, job, args)
                    os._exit(0 if ok else 1)
                except BaseException:
                    traceback.print_exc()
                    os._exit(1)
            os.close(lifetime)
            _, status = os.waitpid(guardian, 0)
            return status == 0 and not owner.closed
        finally:
            for sig, action in previous.items():
                signal.signal(sig, action)


def run_and_publish(output, timeout, job, *args):
    # Reserve this invocation's directory before any work. Never adopt a
    # previous report, even when the previous run used the same input pins.
    try:
        output.mkdir(mode=0o700)
    except FileExistsError:
        raise FileExistsError("output already exists, no results belong to this run") from None
    # The worker only writes an unnamed file. Even abrupt supervisor death
    # cannot leave an apparent successful result in the output directory.
    with TemporaryFile(mode="w+", dir=output) as candidate:
        settled = supervise(timeout, job, candidate, *args)
        candidate.seek(0)
        try:
            report = json.load(candidate)
        except ValueError:
            report = {"failure": "missing or incomplete worker output"}
    if not settled or "failure" in report:
        report.setdefault("failure", "worker group failed to settle or run interrupted")
        report["queries"] = [outcome(row["number"], "failed", "run did not finish")
                             if row["status"] == "verified" else row for row in report.get("queries", [])]
        with (output / "failure.json").open("x") as diagnostic:
            json.dump(report, diagnostic, indent=2, allow_nan=False)
        return False
    # Publish a complete file atomically without replacing an existing name.
    with NamedTemporaryFile(mode="w", dir=output, prefix=".publishing-") as ready:
        json.dump(report, ready, indent=2, allow_nan=False)
        ready.flush()
        os.link(ready.name, output / "report.json")
    return True


def main():
    parser = argparse.ArgumentParser()
    for name in ("input", "upstream", "binary", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--timeout", type=int, required=True, help="seconds per three-trial process")
    parser.add_argument("--wall-timeout", type=int, required=True, help="seconds for every phase together")
    parser.add_argument("--process-address-space-mib", type=int, required=True)
    parser.add_argument("--reference-memory-mib", type=int, required=True)
    parser.add_argument("--reference-spill-mib", type=int, required=True)
    args = parser.parse_args()
    if (min(args.timeout, args.wall_timeout, args.process_address_space_mib,
            args.reference_memory_mib, args.reference_spill_mib,
            int(os.getenv("ST_MAX_RAM_BYTES", "0")), int(os.getenv("ST_MAX_SSD_BYTES", "0"))) <= 0
            or args.reference_memory_mib >= args.process_address_space_mib
            or int(os.environ["ST_MAX_RAM_BYTES"]) >= args.process_address_space_mib << 20):
        parser.error("positive engine, storage, wall and reference limits must fit the process budget")
    if not re.fullmatch("[0-9a-f]{40}", os.getenv("ST_REVISION", "")):
        parser.error("set ST_REVISION to the full build commit")
    if not run_and_publish(args.output, args.wall_timeout, worker, args):
        raise SystemExit("run failed or exceeded its deadline; retain the run directory for diagnosis")


if __name__ == "__main__":
    main()
