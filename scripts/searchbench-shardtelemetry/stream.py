"""Pin or stream the original rows without choosing an ingestion protocol."""
import argparse
from collections import Counter
from hashlib import sha256
from itertools import islice, pairwise
import json
from pathlib import Path
import re
import resource
import sys
import time

from accounting import read_json

MIB = 1 << 20
MAX_PARTS = 4096
EMISSION_ROWS = 1024
ORDER_DOMAIN = b"shard-telemetry/input-order/v1\0"
ENCODE = json.JSONEncoder(ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode


def line(obj):
    result = (ENCODE(obj) + "\n").encode()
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


def checked_scalars(row, absent):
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
    return row


def checked_row(row, absent):
    row = checked_scalars(row, absent)
    for pairs in row[13:]:
        if not isinstance(pairs, list) or any(
                type(pair) not in (tuple, list) or len(pair) != 2
                or any(type(value) is not str for value in pair) for pair in pairs):
            raise ValueError("unsupported typed map, expected an ordered list of literal UTF-8 pairs")
    return row


def batch_text(array):
    """Decode repeated text once per slice, bounding temporary dictionary size."""
    import pyarrow as pa

    if (not len(array) or array.null_count or not pa.types.is_string(array.type)
            or len(array) > 65536 or array.nbytes > MIB):
        return array.to_pylist()
    encoded = array.dictionary_encode()
    ids = encoded.indices
    if not pa.types.is_int32(ids.type):
        return array.to_pylist()
    indices = memoryview(ids.buffers()[1]).cast("i")[ids.offset:ids.offset + len(ids)]
    return map(encoded.dictionary.to_pylist().__getitem__, indices)


def batch_maps(array):
    """Rebuild ordered pairs from the sliced child vectors, including repeated keys."""
    if array.null_count:
        return array.to_pylist()
    offsets = array.offsets.to_pylist()
    start, length = offsets[0], offsets[-1] - offsets[0]
    keys = batch_text(array.keys.slice(start, length))
    values = batch_text(array.items.slice(start, length))
    pairs = zip(keys, values, strict=True)
    return [list(islice(pairs, end - begin)) for begin, end in pairwise(offsets)]


def emission_rows(batch, columns):
    """Materialize one producer slice. Pinning stays independent."""
    import pyarrow as pa

    arrays = []
    for name in columns:
        array = batch.column(name)
        if name in ("Timestamp", "TimestampTime"):
            values = array.cast(pa.int64()).to_pylist()
        elif pa.types.is_map(array.type):
            values = batch_maps(array)
        elif name in ("Body", "TraceId", "SpanId"):
            values = array.to_pylist()
        else:
            values = batch_text(array)
        arrays.append(values)
    return zip(*arrays, strict=True)


def emission_slices(batch):
    """Limit live Python objects independently of the caller's wire batch size."""
    for start in range(0, batch.num_rows, EMISSION_ROWS):
        yield batch.slice(start, EMISSION_ROWS)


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
                literal_maps = not pinning
                for name in SOURCE_COLUMNS[13:]:
                    column = batch.column(batch.schema.get_field_index(name))
                    if not pa.types.is_map(column.type):
                        raise ValueError(f"{name} must be a Parquet map")
                    pair_count += column.offsets[-1].as_py() - column.offsets[0].as_py()
                    # batch_maps builds lists of pairs from these exact vectors.
                    # Non-null UTF-8 vectors prove the pair types for every slice.
                    if literal_maps:
                        literal_maps = column.null_count == 0 and all(
                            pa.types.is_string(child.type) and child.null_count == 0
                            for child in (column.keys, column.items)
                        )
                if pair_count > 262144:
                    raise ValueError("too many attribute pairs, reduce the pinned batch row count")
                decode_ns += time.monotonic_ns() - start
                start = time.monotonic_ns()
                frame = bytearray(line({"kind": "batch", "rows": batch.num_rows, "arrow_bytes": batch.nbytes}))
                encode_ns += time.monotonic_ns() - start
                check = checked_scalars if literal_maps else checked_row
                for part in (batch,) if pinning else emission_slices(batch):
                    start = time.monotonic_ns()
                    if pinning:
                        data = batch_rows(part, SOURCE_COLUMNS, {"Timestamp", "TimestampTime"})
                    else:
                        data = emission_rows(part, SOURCE_COLUMNS)
                    decode_ns += time.monotonic_ns() - start
                    start = time.monotonic_ns()
                    for incoming in data:
                        row = check(incoming, absent)
                        frame.extend(line(row))
                        if len(frame) > 64 * MIB:
                            raise ValueError("oversize stream batch, reduce the pinned batch row count")
                        if pinning:
                            typed.add(source_row(row))
                        rows += 1
                    del data
                    encode_ns += time.monotonic_ns() - start
                if pinning:
                    ordered.update(frame)
                else:
                    start = time.monotonic_ns()
                    output.write(frame)
                    pipe_ns += time.monotonic_ns() - start
                del frame, part, batch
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
