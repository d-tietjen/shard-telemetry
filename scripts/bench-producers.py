#!/usr/bin/env python3
"""Sweep one limit at a time on verified producer batches. Requires Linux and Python 3.10+."""

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import resource
import statistics
import subprocess
import sys
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
FEATURES = "fast-telemetry,eden-logger,declared-log-packs"
AXES = ("batch_rows", "batch_bytes", "workers")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def limits(raw, maximum):
    values = [int(v) for v in raw.split(",")]
    require(1 <= len(values) <= 16 and values == sorted(set(values)),
            "use up to 16 distinct increasing values per axis")
    require(0 < min(values) and max(values) <= maximum, f"limit must be in 1..{maximum}")
    return values


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", action="append", help="repeat to select more stages, default all")
    parser.add_argument("--output", required=True, type=Path, help="new directory")
    parser.add_argument("--rows", type=int, default=4099, help="input rows per worker")
    parser.add_argument("--batch-rows", default="32,128,512,2048,4096")
    parser.add_argument("--batch-bytes", default="1048576")
    parser.add_argument("--workers", default="1")
    parser.add_argument("--warmup", type=int, default=2)
    parser.add_argument("--repeats", type=int, default=11)
    parser.add_argument("--memory-mib", type=int, default=2048,
                        help="virtual memory cap per measured process")
    parser.add_argument("--timeout", type=int, default=120, help="seconds per measured process")
    parser.add_argument("--binary", type=Path, help="prebuilt uninstrumented release executable")
    parser.add_argument("--allocation-binary", type=Path, help="prebuilt allocation executable")
    args = parser.parse_args()
    require(platform.system() == "Linux", "timing requires Linux")
    require(bool(args.binary) == bool(args.allocation_binary), "supply both binaries or neither")
    require(1 <= args.rows <= 16384 and 1 <= args.warmup <= 100 and 3 <= args.repeats <= 1024,
            "invalid rows, warmup or repeats")
    require(64 <= args.memory_mib <= 65536 and 1 <= args.timeout <= 3600,
            "invalid memory or time limit")
    grid = {key: limits(getattr(args, key), cap)
            for key, cap in zip(AXES, (8192, 8 << 20, 32))}
    varying = [k for k in AXES if len(grid[k]) > 1]
    require(len(varying) <= 1, "sweep only one of batch rows, batch bytes or workers per run")
    return args, grid, varying[0] if varying else "batch_rows"


def cargo_binaries(names=("producers", "producer-allocations"), features=FEATURES):
    cmd = ["cargo", "build", "--release", "--locked", "--bench", names[0], "--bench", names[1],
           "--message-format=json-render-diagnostics", "--features", features]
    artifacts = {}
    with subprocess.Popen(cmd, cwd=ROOT, stdout=subprocess.PIPE, text=True) as proc:
        for line in proc.stdout:
            record = json.loads(line)
            target = record.get("target", {})
            if (record.get("reason") == "compiler-artifact" and target.get("name") in names
                    and "bench" in target["kind"] and record.get("executable")):
                artifacts[target["name"]] = Path(record["executable"])
        require(proc.wait() == 0 and len(artifacts) == 2, f"{names[0]} build failed")
    return tuple(artifacts[n] for n in names)


def sha256(path):
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for data in iter(lambda: stream.read(1 << 20), b""):
            h.update(data)
    return h.hexdigest()


def metadata(args, grid, axis, binaries):
    def read(*cmd):
        return subprocess.check_output(cmd, cwd=ROOT, text=True).strip()

    def hierarchy(name):
        # A parent cgroup can impose a lower cap. Keep the visible limits
        # from the current group to the mount root without storing host paths.
        root = Path("/sys/fs/cgroup")
        caps = []
        for line in Path("/proc/self/cgroup").read_text().splitlines():
            if line.startswith("0::"):
                group = root / line[3:].lstrip("/")
                if ".." in group.parts or not group.is_dir():
                    group = root
                while group.is_relative_to(root):
                    path = group / name
                    if path.is_file():
                        caps.append(path.read_text().strip())
                    group = group.parent
        return caps

    model = next((line.split(":", 1)[1].strip() for line in Path("/proc/cpuinfo").read_text()
                  .splitlines() if line.startswith("model name")), platform.machine())
    hashes = [sha256(p) for p in binaries]
    require(hashes[0] != hashes[1], "timing and allocation executables must differ")
    return {
        "schema": 1, "started": datetime.now(timezone.utc).isoformat(),
        "revision": read("git", "rev-parse", "HEAD"),
        "dirty": bool(read("git", "status", "--porcelain")),
        "cargo_lock_sha256": sha256(ROOT / "Cargo.lock"),
        "driver_sha256": sha256(Path(__file__)),
        "features": FEATURES,
        "binary_sha256": dict(zip(("timing", "allocation"), hashes)),
        "prebuilt": bool(args.binary), "host_rustc": read("rustc", "-Vv"),
        "kernel": platform.release(), "cpu_model": model,
        "permitted_cpus": sorted(os.sched_getaffinity(0)),
        "cgroup_cpu_max": hierarchy("cpu.max"), "cgroup_memory_max": hierarchy("memory.max"),
        "address_space_bytes": args.memory_mib << 20, "timeout_s": args.timeout,
        "grid": grid, "axis": axis, "rows_per_worker": args.rows,
        "warmup": args.warmup, "repeats": args.repeats, "allocation_repeats": 2,
    }


def invoke(args, binary, options):
    def cap():
        ceiling = args.memory_mib << 20
        resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
        resource.setrlimit(resource.RLIMIT_AS, (ceiling, ceiling))

    result = subprocess.run([binary, *options], text=True, capture_output=True,
                            timeout=args.timeout, preexec_fn=cap, check=False)
    if result.returncode:
        detail = result.stderr.strip()[-1000:]
        raise ValueError(f"producer process exited {result.returncode}. {detail}")
    return json.loads(result.stdout)


def run_pair(args, stage, shape, binaries, expected):
    cells = []
    for counting, binary in enumerate(binaries):
        repeats = 2 if counting else args.repeats
        cmd = ["--stage", stage, "--rows", str(args.rows), "--warmup", str(args.warmup),
               "--repeats", str(repeats)]
        for key, value in shape.items():
            cmd.extend(["--" + key.replace("_", "-"), str(value)])
        cell = invoke(args, binary, cmd)
        require(cell["stage"] == stage and cell["counting"] is bool(counting)
                and cell["debug"] is False, "wrong stage, instrumentation or build profile")
        cpus = cell["cpu_ids"]
        require(len(set(cpus)) == len(cpus) == len(cell["workers"]) == shape["workers"],
                "worker or CPU count mismatch")
        require(set(cpus) <= os.sched_getaffinity(0), "unexpected CPU placement")
        require(len(cell["samples"]) == repeats and cell["process_peak_bytes"] > 0,
                "missing samples or peak memory")
        for sample in cell["samples"]:
            require(0 <= sample["start_skew_ns"] < sample["wall_ns"] and sample["cpu_ns"] > 0
                    and 0 < sample["active_ns"] <= sample["wall_ns"] * shape["workers"],
                    "empty or invalid sample")
            require((sample["allocations"] is not None) == counting, "wrong allocation mode")
        for index, worker in enumerate(cell["workers"]):
            digest = worker["logical_blake3"]
            require(len(digest) == 64 and len(bytes.fromhex(digest)) == 32, "invalid digest")
            key = (digest, worker["source_bytes"], cpus[index])
            require(expected.setdefault(index, key) == key, "input, order or placement changed")
            require(worker["verified_rows"] == args.rows and worker["source_bytes"] > 0
                    and 1 <= worker["batches"] <= args.rows
                    and 1 <= worker["last_rows"] <= min(shape["batch_rows"], args.rows),
                    "unverified work or invalid batching")
        cells.append(cell)
    timed, counted = cells
    for key in ("revision_version", "cpu_ids", "workers"):
        require(timed[key] == counted[key], f"allocation pass changed {key}")
    return timed, counted


def percentiles(values):
    ordered = sorted(values)
    return {f"p{p}": ordered[math.ceil(p * len(ordered) / 100) - 1] for p in (50, 95, 99)}


def summarize(shape, timed, counted):
    samples = timed["samples"]
    clocks = [s["wall_ns"] for s in samples]
    allocs = [s["allocations"] for s in counted["samples"]]
    workers = timed["workers"]
    rows = sum(w["verified_rows"] for w in workers)
    # A sample only reaches this point after complete ordered reconciliation.
    # Rejected trials carry unknown counts in the separate failure record.
    return {
        **shape, "rows": rows, "verified_rows": rows,
        "refused": 0, "pending": 0, "dropped": 0, "duplicates": 0, "missing": 0,
        "input_bytes": sum(w["source_bytes"] for w in workers),
        "encoded_bytes": sum(w["output_bytes"] for w in workers),
        "batches": sum(w["batches"] for w in workers),
        **sample_stats(samples, clocks, allocs, rows, len(workers)),
        "start_skew_fraction": statistics.median(s["start_skew_ns"] / s["wall_ns"] for s in samples),
        "peak_rss_bytes": timed["process_peak_bytes"],
    }


def sample_stats(samples, clocks, allocs, rows, cores):
    throughput = [rows * 1e9 / ns for ns in clocks]
    return {
        "stream_wall_ns": percentiles(clocks),
        "stream_cpu_ns": percentiles([s["cpu_ns"] for s in samples]),
        "cpu_avg_cores": statistics.median(s["cpu_ns"] / s["wall_ns"] for s in samples),
        "stream_variance_ns2": statistics.variance(clocks),
        "rate_cv": statistics.stdev(throughput) / statistics.mean(throughput),
        "rows_s": statistics.median(throughput),
        "rows_s_core": statistics.median(throughput) / cores,
        "cpu_ns_row": statistics.median(s["cpu_ns"] for s in samples) / rows,
        "core_fraction": statistics.median(s["cpu_ns"] / s["wall_ns"] for s in samples)
                         / cores,
        "allocations_row": statistics.median(a["count"] for a in allocs) / rows,
        "allocated_bytes_row": statistics.median(a["requested_bytes"] for a in allocs) / rows,
        "peak_net_thread_bytes": max(a["peak_thread_bytes"] for a in allocs),
    }


def classify(rows, axis):
    # A tighter byte or row cap can generate exactly the same batches. Do not
    # count that as an independent observation. A noisy sweep stays inconclusive.
    best = max(item["rows_s"] for item in rows)
    candidates = []
    for item in rows:
        if axis != "workers" and candidates and candidates[-1]["batches"] == item["batches"]:
            continue
        candidates.append(item)
        window = candidates[-3:]
        if len(window) < 3:
            continue
        rates = [c["rows_s"] for c in window]
        if (best <= 1.05 * min(rates)
                and all(c["rate_cv"] <= 0.10 and c["start_skew_fraction"] <= 0.05 for c in window)):
            return {"result": "observed_plateau", "first": window[0][axis],
                    "through": window[-1][axis]}
    return {"result": "sweep_limit", "last": rows[-1][axis]}


def write(path, data):
    path.write_text(json.dumps(data, indent=2, allow_nan=False) + "\n")


def main():
    args, grid, axis = arguments()
    require(not args.output.exists(), "output directory already exists")
    soft, hard = resource.getrlimit(resource.RLIMIT_AS)
    require(all(limit == resource.RLIM_INFINITY or limit >= args.memory_mib << 20
                for limit in (soft, hard)), "requested cap exceeds the current address space limit")
    if args.binary:
        binaries = (args.binary.resolve(), args.allocation_binary.resolve())
    else:
        binaries = cargo_binaries()
    stages, counted = [invoke(args, exe, ["--list"]) for exe in binaries]
    require(stages == counted and stages and len(set(stages)) == len(stages),
            "inconsistent stage registry")
    selected = args.stage or stages
    require(len(selected) == len(set(selected)) and set(selected) <= set(stages),
            f"select one or more of {', '.join(stages)}")
    run = metadata(args, grid, axis, binaries)
    args.output.mkdir(mode=0o700, parents=True, exist_ok=False)
    write(args.output / "manifest.json", {**run, "stages": selected})
    summary = {}
    span_inputs = {}
    envelope_sizes = {}
    with (args.output / "samples.jsonl").open("x") as log:
        for stage in selected:
            skewed = stage.endswith("-skewed")
            expected = span_inputs.setdefault(skewed, {}) if stage.startswith("span-") else {}
            results = []
            for value in grid[axis]:
                shape = {k: v[0] for k, v in grid.items()}
                shape[axis] = value
                try:
                    timed, counts = run_pair(args, stage, shape, binaries, expected)
                    if stage.startswith(("span-prepared-encode", "span-build-encode")):
                        sizes = tuple(w["output_bytes"] for w in timed["workers"])
                        require(all(x > 0 for x in sizes)
                                and envelope_sizes.setdefault((skewed, value), sizes) == sizes,
                                "empty or different envelope sizes for the same spans")
                    result = summarize(shape, timed, counts)
                except (ValueError, OSError, KeyError, TypeError, subprocess.TimeoutExpired) as error:
                    write(args.output / "incomplete.json", {
                        "stage": stage, "shape": shape, "reason": str(error),
                        "requested_rows_per_stream": args.rows * shape["workers"],
                        "verified_rows": None, "refused": None, "dropped": None,
                        "pending": None, "duplicates": None, "missing": None,
                    })
                    raise
                print(json.dumps({"shape": shape, "timing": timed, "allocation": counts},
                                 allow_nan=False), file=log, flush=True)
                print(stage, value, round(result["rows_s_core"]), "rows/s/core", flush=True)
                results.append(result)
            summary[stage] = {"cells": results, **classify(results, axis)}
    write(args.output / "summary.json", summary)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.SubprocessError) as exc:
        sys.exit(str(exc))
