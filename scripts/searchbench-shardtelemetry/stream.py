"""Pin or stream the original rows without choosing an ingestion protocol."""
import argparse
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import re
import resource
import sys
import time

from accounting import read_json

MIB = 1 << 20
MAX_PARTS = 4096
ORDER_DOMAIN = b"shard-telemetry/input-order/v1\0"


def line(obj):
    result = (json.dumps(obj, ensure_ascii=False, allow_nan=False, separators=(",", ":")) + "\n").encode()
    if len(result) > MIB:
        raise ValueError("source row or manifest exceeds 1 MiB")
    return result


def files_in(path):
    if path.is_file():
        return [path]
    paths = []
    for item in path.glob("part_*.parquet"):
        if len(paths) == MAX_PARTS:
            raise ValueError("too many input files")
        paths.append(item)
    if not paths:
        raise ValueError("no Parquet input")
    return sorted(paths)


def digest(path):
    value = sha256()
    with path.open("rb") as source:
        while block := source.read(MIB):
            value.update(block)
    return value.hexdigest()


def identify(files):
    parts = []
    for path in files:
        parts.append([path.name, path.stat().st_size, digest(path)])
    return parts


def source_identity(parts):
    from blake3 import blake3
    return blake3(line(parts)).hexdigest()


def check_columns(names, expected):
    if Counter(names) != Counter(expected):
        raise ValueError("missing, duplicate or unsupported Parquet source column")


def checked_row(row, absent):
    # Empty ID strings and absent IDs both encode the OTLP absent-ID case.
    row = list(row)
    if len(row) != 16:
        raise ValueError("expected exactly sixteen source fields")
    for i, name, width in ((2, "trace_id", 32), (3, "span_id", 16)):
        if row[i] is None:
            absent[name] += 1
            row[i] = ""
        elif row[i] != "" and (type(row[i]) is not str or len(row[i]) != width
                               or not re.fullmatch("[0-9a-f]+", row[i]) or row[i] == "0" * width):
            raise ValueError(f"unsupported {name}, expected nonzero lowercase hex")
    if any(type(row[i]) is not int for i in (0, 1, 4, 5)):
        raise ValueError("unsupported timestamp, flags or severity number")
    if (not 0 <= row[0] < 1 << 63 or not 0 <= row[1] * 1_000_000 < 1 << 63
            or not 0 <= row[4] < 1 << 32 or not -(1 << 31) <= row[5] < 1 << 31):
        raise ValueError("timestamp, flags or severity exceeds the typed readback range")
    if any(type(row[i]) is not str for i in (2, 3, 6, 7, 8, 9, 10, 11, 12)):
        raise ValueError("unsupported non-string or null text field")
    for pairs in row[13:]:
        if not isinstance(pairs, list) or any(
                type(pair) not in (tuple, list) or len(pair) != 2
                or any(type(value) is not str for value in pair) for pair in pairs):
            raise ValueError("unsupported typed map, expected an ordered list of literal UTF-8 pairs")
    return row


def produce(args, output):
    cpu = time.process_time_ns()
    setup_start = time.monotonic_ns()
    # Use the same pinned PyArrow reader and independent reference code as
    # verify_readback.py. Filtering, grouping or sorting records is forbidden.
    import pyarrow as pa
    import pyarrow.parquet as pq
    from blake3 import blake3
    from verify_readback import SOURCE_COLUMNS, MultisetDigest, batch_rows, source_row

    files = files_in(args.corpus)
    source_files = identify(files)
    source_id = source_identity(source_files)
    pinning = args.command == "pin"
    if pinning:
        limit, count, expected = args.arrow_mib * MIB, args.batch_rows, args.expected_rows
        if not 1 <= args.max_request_bytes <= 16 * MIB:
            raise ValueError("invalid request allowance")
    else:
        pin = read_json(args.manifest)
        if pin["version"] != 1 or pin["source_id"] != source_id or pin["files"] != source_files:
            raise ValueError("Parquet file names, order, bytes or SHA-256 changed")
        limit, count, expected = pin["arrow_bytes"], pin["batch_rows"], pin["reference"]["rows"]
    if not 1 <= count <= 65536 or limit not in (16 * MIB, 32 * MIB, 64 * MIB):
        raise ValueError("invalid Arrow input allowance")
    if expected <= 0 or sum(pq.read_metadata(p).num_rows for p in files) != expected:
        raise ValueError("Parquet row count differs from the requested scale")

    rows = decode_ns = encode_ns = pipe_ns = 0
    absent = Counter(trace_id=0, span_id=0)
    ordered = blake3(ORDER_DOMAIN)
    typed = MultisetDigest()
    setup_ns = time.monotonic_ns() - setup_start
    for path in files:
        with pq.ParquetFile(path) as source:
            check_columns(source.schema_arrow.names, SOURCE_COLUMNS)
            batches = source.iter_batches(batch_size=count, columns=list(SOURCE_COLUMNS), use_threads=True)
            while True:
                start = time.monotonic_ns()
                batch = next(batches, None)
                if batch is None:
                    break
                if batch.nbytes > limit or not 1 <= batch.num_rows <= count:
                    raise ValueError("oversize Arrow batch, reduce the pinned batch row count")
                for name, unit in (("Timestamp", "ns"), ("TimestampTime", "ms")):
                    field = batch.schema.field(name).type
                    if field != pa.timestamp(unit, tz="UTC"):
                        raise ValueError(f"{name} must use the original UTC {unit} timestamps")
                # Avoid expanding an oversized map into Python tuples before
                # enforcing the shared attribute allowance.
                pair_count = 0
                for name in SOURCE_COLUMNS[13:]:
                    column = batch.column(batch.schema.get_field_index(name))
                    if not pa.types.is_map(column.type):
                        raise ValueError(f"{name} must be a Parquet map")
                    pair_count += column.offsets[-1].as_py() - column.offsets[0].as_py()
                if pair_count > 262144:
                    raise ValueError("too many attribute pairs, reduce the pinned batch row count")
                data = batch_rows(batch, SOURCE_COLUMNS, {"Timestamp", "TimestampTime"})
                decode_ns += time.monotonic_ns() - start
                start = time.monotonic_ns()
                frame = bytearray(line({"kind": "batch", "rows": batch.num_rows, "arrow_bytes": batch.nbytes}))
                for incoming in data:
                    row = checked_row(incoming, absent)
                    frame.extend(line(row))
                    if len(frame) > 64 * MIB:
                        raise ValueError("oversize stream batch, reduce the pinned batch row count")
                    if pinning:
                        typed.add(source_row(row))
                    rows += 1
                if pinning:
                    ordered.update(frame)
                encode_ns += time.monotonic_ns() - start
                if not pinning:
                    start = time.monotonic_ns()
                    output.write(frame)
                    pipe_ns += time.monotonic_ns() - start
                del frame, data, batch
    if rows != expected:
        raise ValueError("incomplete Parquet data")
    if pinning:
        output.write(line(dict(version=1, files=source_files, source_id=source_id, batch_rows=count,
                               null_ids_as_absent=absent, query_sha256=digest(args.queries),
                               max_request_bytes=args.max_request_bytes,
                               arrow_bytes=limit, ordered_digest=ordered.hexdigest(), reference=typed.result())))
    else:
        if dict(absent) != pin["null_ids_as_absent"]:
            raise ValueError("source ID null counts differ from pin")
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        output.write(line(dict(kind="end", source_id=source_id, rows=rows,
                               producer=dict(setup_ns=setup_ns, decode_ns=decode_ns, encode_ns=encode_ns, pipe_ns=pipe_ns,
                                             cpu_ns=time.process_time_ns() - cpu,
                                             peak_rss_bytes=peak * (1 if sys.platform == "darwin" else 1024)))))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="command", required=True)
    pin = modes.add_parser("pin")
    pin.add_argument("corpus", type=Path)
    pin.add_argument("--expected-rows", required=True, type=int)
    pin.add_argument("--queries", required=True, type=Path)
    pin.add_argument("--max-request-bytes", type=int, default=16 * MIB)
    pin.add_argument("--batch-rows", type=int, default=4096)
    pin.add_argument("--arrow-mib", type=int, choices=(16, 32, 64), default=16)
    emit = modes.add_parser("emit")
    emit.add_argument("corpus", type=Path)
    emit.add_argument("manifest", type=Path)
    produce(parser.parse_args(), sys.stdout.buffer)


if __name__ == "__main__":
    main()
