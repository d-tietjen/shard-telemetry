#!/usr/bin/env python3
"""Measure durable log stages with real files and a bounded loopback object service."""

import argparse
import json
import os
from pathlib import Path
import platform
import resource
import runpy
import signal
import subprocess
import sys
import tempfile

# Keep both the arithmetic and the build metadata consistent with the producer suite.
common = runpy.run_path(str(Path(__file__).with_name("bench-producers.py")))
require, write, tails = (common[n] for n in ("require", "write", "percentiles"))
REMOTE = ("archive", "delayed", "retry", "serial", "overlap", "local-overlap")
CASES = ("wal", "pack", "local", "indexed", "pressure", "capacity", "interrupt", "retention", *REMOTE)


def arguments():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--case", choices=CASES, action="append", help="repeat to select cases")
    p.add_argument("--output", type=Path, required=True, help="new directory on the volume to test")
    p.add_argument("--rows", default="513", help="offered rows, comma-separated to sweep")
    p.add_argument("--batch-rows", default="8,16,32,48,64")
    p.add_argument("--slab-kib", type=int, choices=(256, 512, 1024, 2048, 4096), default=256)
    p.add_argument("--delay-ms", type=int, default=20, help="delay the first payload in delayed, serial and overlap")
    p.add_argument("--warmup", type=int, default=1)
    p.add_argument("--repeats", type=int, default=5)
    p.add_argument("--memory-mib", type=int, default=2048, help="per-process address space")
    p.add_argument("--timeout", type=int, default=120, help="seconds per independent sample")
    p.add_argument("--binary", type=Path)
    p.add_argument("--allocation-binary", type=Path)
    args = p.parse_args()
    require(platform.system() == "Linux", "measurements require Linux")
    require(bool(args.binary) == bool(args.allocation_binary), "supply both executables or neither")
    require(1 <= args.warmup <= 10 and 3 <= args.repeats <= 101, "invalid warmup or repeats")
    require(1 <= args.delay_ms <= 250 and 1 <= args.timeout <= 600, "invalid delay or timeout")
    require(256 <= args.memory_mib <= 16384, "invalid memory cap")
    require(all(n == resource.RLIM_INFINITY or n >= args.memory_mib << 20
                for n in resource.getrlimit(resource.RLIMIT_AS)), "requested cap exceeds current limit")
    args.case = args.case or list(CASES)
    require(len(set(args.case)) == len(args.case), "duplicate case")
    grid = {"offered_rows": common["limits"](args.rows, 8192),
            "batch_rows": common["limits"](args.batch_rows, 1024)}
    demand, batches = grid.values()
    require(len(demand) == 1 or len(batches) == 1, "vary one limit at a time")
    require(demand[0] >= 2 and demand[-1] <= 512 * batches[0], "expected 2+ rows in at most 512 batches")
    require(not args.output.exists(), "output directory already exists")
    return args, grid, "offered_rows" if len(demand) > 1 else "batch_rows"


def measure(args, binary, case, rows, batch):
    cmd = [binary, "--case", case, "--rows", str(rows), "--batch-rows", str(batch),
           "--delay-ms", str(args.delay_ms), "--slab-kib", str(args.slab_kib)]
    return isolated(args, cmd, case)


def isolated(args, cmd, case):
    def cap():
        resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
        resource.setrlimit(resource.RLIMIT_AS, (args.memory_mib << 20,) * 2)

    # The benchmarks can start a child for interruption or a loopback client.
    # Give the entire process group one deadline and a disposable directory.
    with tempfile.TemporaryDirectory(dir=args.output.resolve()) as scratch:
        with subprocess.Popen(cmd, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              start_new_session=True, preexec_fn=cap,
                              env={"TMPDIR": scratch, "MALLOC_ARENA_MAX": "2"}) as proc:
            try:
                out, err = proc.communicate(timeout=args.timeout)
            except BaseException:
                if proc.poll() is None:
                    os.killpg(proc.pid, signal.SIGTERM)
                    try:
                        proc.communicate(timeout=3)
                    except subprocess.TimeoutExpired:
                        os.killpg(proc.pid, signal.SIGKILL)
                        proc.communicate()
                raise
        require(proc.returncode == 0, f"{case} exited {proc.returncode}. {err.strip()[-1000:]}")
        require(not any(Path(scratch).iterdir()), "worker left temporary data")
    return json.loads(out)


def shape(case, rows, batch, accepted):
    def chunks(n, b=batch):
        return (n + b - 1) // b

    def repeated(names, n=rows):
        return {s: (chunks(n), n) for s in names}

    if case == "wal":
        return dict(repeated(("envelope", "file-write", "file-sync", "stream-append")),
                    **{"stream-reopen": (1, rows)})
    if case == "pack":
        return {**repeated(("stripe-apply", "stripe-seal")), "file-pack": (1, rows)}
    if case == "interrupt":
        return {**repeated(("admit", "submit-local"), rows - 1), "replay-open": (1, rows - 1),
                "submit-indexed": (1, 1)}
    stages = repeated(("admit", "submit-local" if case == "local" else "submit-indexed"))
    if case == "retention":
        return {**stages, "retention": (1, rows)}
    if case in REMOTE:
        first = rows // 2 if case in ("serial", "overlap", "local-overlap") else 0
        if first:
            stages = {s: (chunks(first) + chunks(rows - first), rows) for s in stages}
            stages["maintenance"] = (1, first)
            if case == "local-overlap":
                stages["submit-indexed"] = (chunks(first), first)
                stages["submit-local"] = (chunks(rows - first), rows - first)
        if case == "archive":
            for key in ("payload-copy", "payload-digest", "provider-upload", "provider-select"):
                stages[key] = (1, rows)
        return {**stages, "publish-drain": (1, rows - first), "selected-open": (1, rows)}
    if case == "pressure":
        stages = repeated(("admit-held", "submit-indexed"), accepted)
        if accepted < rows:
            attempts = chunks(rows - accepted)
            stages["refuse-full"] = (attempts, attempts)
    if case == "capacity":
        tail = min(batch, rows - 1)
        prefix = rows - tail
        stages = {s: (chunks(prefix, 64), prefix) for s in stages}
        stages["submit-probe"] = (1, tail)
    return {**stages, "checkpoint-drain": (1, accepted), "checkpoint-reopen": (1, accepted)}


def validate(r, counted, case, rows, batch, delay, slab_kib):
    require(r["case"] == case and r["rows"] == rows and r["batch_rows"] == batch
            and r["counting"] is counted and r["debug"] is False and r["slab_kib"] == slab_kib
            and r["batches"] == (rows + batch - 1) // batch, "wrong binary or workload")
    accepted = min(rows, 4 * batch) if case == "pressure" else rows
    d = r["details"]
    if case == "capacity":
        tail = min(batch, rows - 1)
        require(d["probe_rows"] == tail and d["prefix"] == rows - tail
                and isinstance(d["probe_accepted"], bool), "invalid capacity probe")
        accepted = rows if d["probe_accepted"] else d["prefix"]
    require(r["verified_rows"] == accepted and r["refused"] == rows - accepted
            and all(r[k] == 0 for k in ("pending", "missing", "duplicates", "dropped")),
            "incomplete reconciliation")
    require(len(r["cpu_ids"]) == 1 and r["process_peak_bytes"] > 0 and r["input_bytes"] > 0,
            "missing resource or input evidence")
    if case != "pack":
        require(d["local_rows"] == accepted, "local receipt mismatch")
    if case == "wal":
        require(d["frames"] == r["batches"] and r["encoded_bytes"] > 0, "empty WAL")
    if case == "pack":
        require(d["blocks"] >= r["batches"] and d["pack_bytes"] == r["encoded_bytes"] > 0,
                "empty payload pack")
    if case in REMOTE:
        w = d["writer"]
        require(d["to_selection_ns"] == d["to_last_ack_ns"] + d["post_ack_wait_ns"]
                + d["drain_to_selection_ns"], "invalid selection timeline")
        prior = rows // 2 if case in ("serial", "overlap", "local-overlap") else 0
        require(d["checked_after_drain"] and d["check_started_ns"] >= d["to_selection_ns"]
                and d["local_check_ns"] > 0, "readback overlapped publication")
        require(d["archive_rows"] == rows and d["selected_before_drain"] == prior
                and d["pending_before_drain"] == rows - prior and d["reader_bytes"] > 0
                and 0 < d["jobs_peak"] <= d["jobs_limit"]
                and 0 < d["payload_peak"] <= d["payload_limit"]
                and 0 < d["handoff_peak"] <= d["handoff_limit"], "archive coverage or queue mismatch")
        require(w["requests"] == w["puts"] + w["gets"] + w["heads"] + w["deletes"]
                and w["put_bytes"] >= w["payload_bytes"] + w["failed_bytes"]
                and w["retries"] == int(case == "retry")
                and (w["failed_bytes"] > 0) == (case == "retry")
                and w["payload_bytes"] == r["encoded_bytes"] > 0
                and w["selections"] == 1 + int(prior > 0), "transfer accounting changed")
        if case == "archive":
            p = d["probe"]
            require(p["payload_bytes"] == w["payload_bytes"] and p["pointer_bytes"] > 0
                    and p["put_bytes"] == p["get_bytes"] == p["payload_bytes"] + p["pointer_bytes"]
                    and p["requests"] >= 4, "incomplete transfer probes")
        if case == "delayed":
            require(d["drain_to_selection_ns"] >= delay * 1_000_000, "delay did not occur")
        if prior:
            require(d["maintenance_ns"] >= delay * 1_000_000 and d["foreground_ns"] > 0,
                    "no measured maintenance")
    if case == "interrupt":
        require(d["replayed_prefix"] == rows - 1 and d["unsubmitted"] == 1, "bad replay")
    if case == "retention":
        require(d["retired_groups"] > 0 and d["expired"] == rows and d["retired_bytes"] > 0,
                "no physical retirement")
    if case == "pressure":
        require(d["peak_fills"] == min(r["batches"], 4)
                and d["refused_fills"] == r["batches"] - d["peak_fills"] and d["failed_fill_check"],
                "slot pressure not demonstrated")
    observed = {k: (s["calls"], s["rows"]) for k, s in r["stages"].items()}
    require(observed == shape(case, rows, batch, accepted), "wrong stage set, rows or calls")
    for sample in r["stages"].values():
        require(all(sample[k] > 0 for k in ("calls", "rows", "cpu_ns", "wall_ns"))
                and (sample["allocations"] is not None) == counted, "incomplete stage")


def collect(args, binaries, case, rows, batch, seen):
    passes = ([], [])
    reference = None
    for index, binary in enumerate(binaries):
        count = 2 if index else args.repeats
        for n in range(count + (0 if index else args.warmup)):
            r = measure(args, binary, case, rows, batch)
            validate(r, bool(index), case, rows, batch, args.delay_ms, args.slab_kib)
            identity = (r["source_digest"], r["input_bytes"])
            require(seen.setdefault(rows, identity) == identity, "logical input changed across cases")
            build = (r["revision_version"], r["cpu_ids"])
            require(seen.setdefault("build", build) == build, "revision or CPU assignment changed")
            shape = (r["encoded_bytes"], {name: (s["calls"], s["rows"]) for name, s in r["stages"].items()})
            if reference is None:
                reference = shape
            require(reference == shape, "stage coverage or encoded length changed across passes")
            if index or n >= args.warmup:
                passes[index].append(r)
    return passes


def summarize(name, timed, counted):
    first = timed[0]
    stage = first["stages"][name]
    # The shared function divides by the row count of this specific stage.
    # A suffix, a checkpoint and the entire input can have different denominators.
    samples = [dict(t["stages"][name], start_skew_ns=0) for t in timed]
    allocs = []
    for r in counted:
        a = r["stages"][name]["allocations"]
        allocs.append({"allocations": dict(a, peak_thread_bytes=a["peak_call_bytes"])})
    one = {"verified_rows": stage["rows"], "source_bytes": first["input_bytes"],
           "output_bytes": first["encoded_bytes"] or 0, "batches": first["batches"]}
    shape = {"batch_rows": first["batch_rows"], "offered_rows": first["rows"], "workers": 1}
    result = common["summarize"](shape, {
        "samples": samples, "process_peak_bytes": max(t["process_peak_bytes"] for t in timed),
        "workers": [one]}, {"samples": allocs})
    result.update({"accepted": first["verified_rows"], "refused": first["refused"],
                   "source_digest": first["source_digest"], "calls": stage["calls"],
                   "caller_cpu_ns": tails([s["caller_ns"] for s in samples]),
                   "encoded_bytes": first["encoded_bytes"]})
    # Allocations are summed over calls on the invoking thread. Peak is per call.
    result["peak_call_bytes"] = result.pop("peak_net_thread_bytes")
    return result


def details(timed):
    first = timed[0]
    result = {k: first[k] for k in ("rows", "verified_rows", "refused", "batch_rows", "batches",
                                     "pending", "missing", "duplicates", "dropped")}
    if first["case"] == "capacity":
        result.update({k: first["details"][k] for k in ("probe_rows", "prefix", "probe_accepted")})
        result["probe_wall_ns"] = tails([r["stages"]["submit-probe"]["wall_ns"] for r in timed])
    if "refuse-full" in first["stages"]:
        result["refused_fills"] = first["details"]["refused_fills"]
        result["refusal_wall_ns"] = tails([r["stages"]["refuse-full"]["wall_ns"] for r in timed])
    if first["case"] in REMOTE:
        for field in ("pending_before_drain", "selected_before_drain", "checked_after_drain"):
            result[field] = first["details"][field]
        for value in ("to_last_ack_ns", "post_ack_wait_ns", "local_check_ns",
                      "drain_to_selection_ns", "to_selection_ns", "check_started_ns",
                      "check_requests", "check_bytes",
                      "maintenance_ns", "foreground_ns", "reader_bytes", "reader_requests",
                      "jobs_peak", "handoff_peak", "payload_peak", "backpressure"):
            if first["details"][value] is not None:
                result[value] = tails([r["details"][value] for r in timed])
        result["writer"] = {key: tails([r["details"]["writer"][key] for r in timed])
                            for key in first["details"]["writer"]}
        result["foreground_rows"] = first["details"]["foreground_rows"]
        result["archive_rows"] = first["details"]["archive_rows"]
    return result


def classify(cells, axis):
    refused = [x[axis] for x in cells if x["refused"]]
    if refused:
        return {"result": "refused", "at": refused}
    # Ignore identical measured work. A ragged tail can have one call
    # regardless of how many nominal batches were offered to the writer.
    unit = "calls" if axis == "batch_rows" else "rows"
    return common["classify"]([dict(c, batches=c[unit]) for c in cells], axis)


def main():
    args, grid, axis = arguments()
    binaries = ((args.binary.resolve(), args.allocation_binary.resolve()) if args.binary else
                common["cargo_binaries"](("durability", "durability-allocations")))
    meta = common["metadata"](args, grid, axis, binaries)
    meta.update(schema=2, cases=args.case, delay_ms=args.delay_ms, slab_kib=args.slab_kib,
                shared_driver_sha256=meta["driver_sha256"],
                driver_sha256=common["sha256"](Path(__file__)),
                rows_per_worker=grid["offered_rows"], managed_bytes=256 << 20,
                object_backend="bounded-loopback", workers=1)
    args.output.mkdir(parents=True)
    write(args.output / "manifest.json", meta)
    measured, stages, seen = {}, {}, {}
    with (args.output / "samples.jsonl").open("x") as output:
        for case in args.case:
            cells = measured[case] = []
            for rows in grid["offered_rows"]:
                for batch in grid["batch_rows"]:
                    try:
                        timed, counted = collect(args, binaries, case, rows, batch, seen)
                        cells.append(details(timed))
                        for name in timed[0]["stages"]:
                            if name not in ("refuse-full", "submit-probe"):
                                key = f"{case}/{name}"
                                stages.setdefault(key, []).append(summarize(name, timed, counted))
                        record = {"case": case, "rows": rows, "batch_rows": batch,
                                  "timing": timed, "allocations": counted}
                        print(json.dumps(record, allow_nan=False), file=output, flush=True)
                        print(case, rows, batch, cells[-1]["verified_rows"], "verified",
                              cells[-1]["refused"], "refused", flush=True)
                    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
                        failure = dict.fromkeys(("verified_rows", "refused", "pending",
                                                "dropped", "duplicates", "missing"))
                        write(args.output / "incomplete.json", dict(failure, case=case, rows=rows,
                                                                   batch_rows=batch, reason=str(exc)))
                        raise
    summary = {}
    for name, cells in stages.items():
        summary[name] = {"cells": cells, **classify(cells, axis)}
    write(args.output / "delivery.json", measured)
    write(args.output / "summary.json", summary)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        sys.exit(str(exc))
