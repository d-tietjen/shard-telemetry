#!/usr/bin/env python3
"""Measure a bounded reader, its component costs and competing writes offline."""

import argparse
import json
import os
from pathlib import Path
import platform
import resource
import runpy
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.dont_write_bytecode = True
sys.path.insert(0, str(HERE / "searchbench-shardtelemetry"))
import read_profile

durable = runpy.run_path(str(HERE / "bench-durability.py"))
common = durable["common"]
require, write, tails = (common[k] for k in ("require", "write", "percentiles"))
FEATURES = common["FEATURES"] + ",s3-read-observations"
READS = ("dense", "sparse", "window", "count", "group")
COMPETE = ("writer", "mixed")
CASES = (*READS, "view", "cache", "index", "cancel", *COMPETE)
TRACE = (*READS, "cancel")


def arguments():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--case", action="append", choices=CASES, help="repeat for selected scenarios")
    p.add_argument("--output", required=True, type=Path, help="new result directory")
    p.add_argument("--clients", default="1,2,3,4", help="ordered comma-separated concurrency ramp")
    p.add_argument("--slots", type=int, choices=range(1, 5), default=2, help="48 MiB per admitted read")
    p.add_argument("--cores", type=int, choices=range(1, 5), default=1)
    p.add_argument("--rows", type=int, default=1025)
    p.add_argument("--memory-mib", type=int, default=2048, help="per-process address space")
    p.add_argument("--timeout", type=int, default=120)
    p.add_argument("--warmup", type=int, default=1)
    p.add_argument("--repeats", type=int, default=5)
    p.add_argument("--profile", action="store_true", help="also record a separate single-client pair")
    p.add_argument("--binary", type=Path)
    p.add_argument("--allocation-binary", type=Path)
    a = p.parse_args()
    require(platform.system() == "Linux", "measurements require Linux")
    require(bool(a.binary) == bool(a.allocation_binary), "supply both executables or neither")
    require(1 <= a.timeout <= 600 and 1 <= a.warmup <= 10 and 3 <= a.repeats <= 101,
            "invalid deadline, warmup or repeats")
    require(128 <= a.rows <= 8192, "expected 128 to 8192 source rows")
    require(1024 <= a.memory_mib <= 16384 and all(
        x == resource.RLIM_INFINITY or x >= a.memory_mib << 20
        for x in resource.getrlimit(resource.RLIMIT_AS)), "invalid process memory cap")
    a.case = a.case or list(CASES)
    require(len(set(a.case)) == len(a.case), "duplicate scenario")
    if "mixed" in a.case and "writer" not in a.case:
        a.case.insert(0, "writer")
    a.clients = common["limits"](a.clients, 16)
    require(not a.profile or any(c in TRACE for c in a.case), "select a detached scan for profiling")
    require(not a.output.exists(), "use a new output directory")
    return a


def shape(case, clients, n):
    if case in COMPETE:
        return {"writer-indexed": 128, "writer-wave": 1}
    stages = {"catalog-open": 1}
    if case in READS:
        units = {"sparse": (n + 1023) // 1024, "window": n - n * 7 // 8,
                 "count": n // 4}.get(case, n)
        direct = {"group": "group-direct", "count": "count-direct"}.get(case, "filter-direct")
        stages.update({"first": clients, "repeat": clients, direct: units})
    elif case == "cancel":
        stages.update({"cancel": 1, "after-cancel": 1})
    elif case == "view":
        rows = sum(i % 8 >= 5 for i in range(n))
        stages.update({"view-open": 1, "view-first": rows, "view-repeat": rows})
    elif case == "cache":
        stages.update(dict.fromkeys(("range-get", "cache-fill", "cache-ram", "cache-reopen")))
    elif case == "index":
        stages["index-decode"] = None
        for kind in ("dense", "sparse"):
            for op in ("plan", "postings", "inflate", "decode", "filter"):
                stages[f"{kind}-{op}"] = None
    return stages


def validate(row, args, case, clients, counted, tracing):
    n = args.rows
    require(row["case"] == case and row["rows"] == n and row["clients"] == clients
            and row["slots"] == args.slots and row["counting"] is counted
            and row["observed"] is tracing and row["debug"] is False, "wrong executable or scenario")
    require(len(set(row["cpu_ids"])) == len(row["cpu_ids"]) == args.cores
            and set(row["cpu_ids"]) <= os.sched_getaffinity(0)
            and row["engine_limit_bytes"] == 256 << 20 and row["read_slot_bytes"] == 48 << 20
            and 0 < row["process_peak_bytes"] <= args.memory_mib << 20, "resource mismatch")
    require(row["verified_rows"] == n + (128 if case in COMPETE else 0)
            and row["input_bytes"] > 0 and row["seed"]["payload_bytes"] > 0
            and all(row[k] == 0 for k in ("pending", "missing", "duplicates", "dropped")),
            "failed source reconciliation")
    stages = row["stages"]
    admitted = min(clients, args.slots)
    expected = shape(case, clients, n)
    require(set(stages) == set(expected), "wrong stage set")
    for k, s in stages.items():
        require(all(s[f] > 0 for f in ("wall_ns", "cpu_ns", "rows", "calls"))
                and (expected[k] is None or expected[k] == s["rows"])
                and (s["allocations"] is not None) == counted, f"invalid work in {k}")
    for io in row["traffic"].values():
        require(io["requests"] == io["heads"] + io["gets"] + io["puts"] + io["deletes"]
                and 0 <= io["ranges"] <= io["gets"], "object counts disagree")
    d = row["details"]
    for key in ("first", "repeat", "cancel", "after-cancel", "writer-wave"):
        if key in stages:
            a = d[key]
            offered = 0 if case == "writer" else clients
            accepted = offered - a["refused"]
            cancelled = int(key == "cancel")
            require(a["settled"] == a["offered"] == offered
                    and min(offered, args.slots) <= accepted <= offered
                    and 0 <= a["completed"] <= min(accepted, args.slots)
                    and (a["completed"] > 0) == (accepted > cancelled)
                    and a["completed"] + a.get("stripe_busy", 0) == accepted - cancelled
                    and a["cancelled"] == cancelled,
                    "query receipts failed to reconcile")
            if cancelled:
                require(0 < a["drop_to_lease_release_ns"] <= a["drop_to_idle_ns"]
                        <= stages[key]["wall_ns"], "invalid cancellation clocks")
            else:
                require(len(a["latency_ns"]) == a["completed"]
                        and all(0 < delay <= stages[key]["wall_ns"] for delay in a["latency_ns"])
                        and (a["response_bytes"] > 0) == bool(accepted), "invalid response lifetimes")
    if case in (*READS, "mixed", "writer", "cancel"):
        require(d["recovery"]["verified"] == sum(v.get("stripe_busy", 0) for v in d.values()),
                "failed to recover after overload")
    if case in COMPETE:
        w = d["writer-indexed"]
        require(d["writer-wave"]["completed"] <= w["leases_after"] <= w["leases"]
                <= (admitted if case == "mixed" else 0)
                and 0 <= w["delivery_overlap_ns"] <= min(stages["writer-indexed"]["wall_ns"],
                                                        d["writer-wave"]["delivery_ns"])
                and (case == "mixed" or w["delivery_overlap_ns"] == 0)
                and row["final"]["selections"] > row["seed"]["selections"], "write was not proved")
    else:
        require(row["traffic"]["catalog-open"]["get_bytes"] > 0
                and row["final"]["puts"] == row["seed"]["puts"]
                and row["final"]["deletes"] == row["seed"]["deletes"], "unverified reader")
    if case == "index":
        require(d["dense-plan"]["matched"] == n and d["sparse-plan"]["matched"] == (n + 1023) // 1024,
                "invalid packed results")
    if case == "cache":
        require(d["cache-ram"]["memory_hits"] and d["cache-reopen"]["hits"]
                and all(row["traffic"][k]["get_bytes"] == 1024
                        and row["traffic"][k]["ranges"] == row["traffic"][k]["requests"] == 1
                        for k in ("range-get", "cache-fill"))
                and all(row["traffic"][k]["requests"] == 0 for k in ("cache-ram", "cache-reopen")),
                "cache never served the repeated data")


def unit_for(k):
    if k in ("first", "repeat", "after-cancel"):
        return "offered_queries"
    if k == "writer-wave":
        return "waves"
    if k == "cancel":
        return "cancelled_queries"
    if k.endswith("-open"):
        return "snapshots"
    if k.endswith(("-plan", "-postings")):
        return "blocks"
    if k in ("index-decode", "range-get") or k.startswith("cache-") or k.endswith("-inflate"):
        return "bytes"
    return "rows"


def summarize(args, k, timed, counted):
    samples = [r["stages"][k] for r in timed]
    a = [r["stages"][k]["allocations"] for r in counted]
    units = samples[0]["rows"]
    calls = samples[0]["calls"]
    require(all((r["stages"][k]["rows"], r["stages"][k]["calls"]) == (units, calls)
                for r in timed + counted), f"unstable volume for {k}")
    clocks = [s["wall_ns"] for s in samples]
    stats = common["sample_stats"](samples, clocks,
                                   [dict(s, peak_thread_bytes=s["peak_call_bytes"]) for s in a],
                                   units, args.cores)
    for key in list(stats):
        if "row" in key:
            stats[key.replace("row", "unit")] = stats.pop(key)
    stats.update(unit=unit_for(k), units=units, calls=calls,
                 caller_cpu_ns=tails([s["caller_ns"] for s in samples]),
                 caller_off_cpu_ns=tails([max(0, s["wall_ns"] - s["caller_ns"]) for s in samples]))
    if k in timed[0]["traffic"]:
        stats["io"] = {name: tails([r["traffic"][k][name] for r in timed])
                       for name in timed[0]["traffic"][k]}
    if k in timed[0]["details"]:
        detail = [r["details"][k] for r in timed]
        for field in detail[0]:
            if field == "latency_ns":
                latencies = [n for d in detail for n in d[field]]
                if latencies:
                    stats["latency_ns"] = tails(latencies)
            elif field in ("completed", "stripe_busy", "leases", "leases_after", "refused"):
                values = [d[field] for d in detail]
                stats[field + "_total"] = sum(values)
                stats[field + "_per_wave"] = tails(values)
                if field == "completed" and all(values):
                    rates = [n * 1e9 / t for n, t in zip(values, clocks)]
                    stats["completed_s"] = tails(rates)
                    stats["completed_s_core"] = tails([rate / args.cores for rate in rates])
                    stats["cpu_ns_completed"] = tails(
                        [s["cpu_ns"] / n for s, n in zip(samples, values)])
                    stats["offered_total"] = sum(d["offered"] for d in detail)
            elif field.endswith(("_ns", "_bytes")):
                stats[field] = tails([d[field] for d in detail])
                if field == "delivery_overlap_ns":
                    stats["overlapping_waves"] = sum(d[field] > 0 for d in detail)
            else:
                require(all(d[field] == detail[0][field] for d in detail), f"{k} changed {field}")
                stats[field] = detail[0][field]
    return stats


def run(args, binary, case, clients, expected, counted=False, dest=None):
    cmd = [binary, "--case", case, "--rows", str(args.rows), "--clients", str(clients),
           "--slots", str(args.slots), "--cores", str(args.cores)]
    if dest:
        cmd += ["--observe", dest.resolve()]
    row = durable["isolated"](args, cmd, case)
    validate(row, args, case, clients, counted, bool(dest))
    for field in ("cpu_ids", "revision_version"):
        require(expected.setdefault(field, row[field]) == row[field], f"changed {field}")
    digest = row["source_digest"]
    require(len(digest) == 64 and len(bytes.fromhex(digest)) == 32, "invalid source digest")
    source = (row["input_bytes"], digest)
    n = row["verified_rows"]
    require(expected.setdefault(n, source) == source, "verified data changed")
    return row


def cell(args, binaries, case, clients, expected, raw):
    samples = {"timing": [], "allocations": []}
    for mode, binary, count in (("warmup", binaries[0], args.warmup),
                                ("timing", binaries[0], args.repeats),
                                ("allocations", binaries[1], 2)):
        for i in range(count):
            row = run(args, binary, case, clients, expected, mode == "allocations")
            print(json.dumps(dict(row, mode=mode, repetition=i)), file=raw, flush=True)
            if mode in samples:
                samples[mode].append(row)
    timed, counted = samples.values()
    first = timed[0]
    stages = {k: summarize(args, k, timed, counted) for k in first["stages"]}
    return {"case": case, "clients": clients, "slots": args.slots, "cores": args.cores,
            "cpu_ids": first["cpu_ids"], "input_bytes": first["input_bytes"],
            "source_digest": first["source_digest"], "verified_rows": first["verified_rows"],
            "peak_rss_bytes": max(r["process_peak_bytes"] for r in timed),
            "verified_replays": sum(r["details"].get("recovery", {}).get("verified", 0)
                                    for r in timed),
            "missing": 0, "pending": 0, "duplicates": 0, "dropped": 0, "stages": stages}


def profile(args, binary, case, expected):
    dest = args.output / f"profile-{case}"
    row = run(args, binary, case, 1, expected, dest=dest)
    write(dest / "sample.json", row)
    client, trace = dest / "client.jsonl", dest / "reads.jsonl"
    with client.open("rb") as a, trace.open("rb") as b:
        p = read_profile.summarize(a, b, common["sha256"](client), common["sha256"](trace))
    require(set(p["requests"]) == {1, 2}, "profile missing a query")
    for i, request in p["requests"].items():
        if case == "cancel" and i == 1:
            require(request.get("reason") == "disconnect", "missing disconnect observation")
        else:
            require(request.get("http_status") == 200 and "abandoned" not in request,
                    "incomplete profile")
        # The predicate timer runs within exact evaluation. Never sum nested clocks.
        parts = {k: v for k, v in request["work"].items() if k.endswith("_cpu_ns")}
        if "exact_cpu_ns" in parts:
            parts["exact_other_cpu_ns"] = parts.pop("exact_cpu_ns") - parts["predicate_cpu_ns"]
        request["measured_cpu_desc_ns"] = sorted(parts.items(), key=lambda kv: -kv[1])
    write(dest / "observations.json", p)
    return p


def results(cells, profiles):
    limits = {}
    for case in (*READS, "mixed"):
        series = [r for r in cells if r["case"] == case]
        if not series:
            continue
        k = "writer-wave" if case == "mixed" else "first"
        # Refusals are an explicit admission boundary, distinct from CPU saturation.
        waves = (k,) if case == "mixed" else ("first", "repeat")
        refused = [r["clients"] for r in series if any(r["stages"][p]["refused_total"] for p in waves)]
        busy = [r["clients"] for r in series if any(r["stages"][p]["stripe_busy_total"] for p in waves)]
        limits[case] = {"result": "observed_refusal" if busy or refused else "sweep_limit",
                        "first_http_refused": min(refused, default=None),
                        "first_stripe_busy": min(busy, default=None), "last": series[-1]["clients"]}
    baseline = next((r["stages"]["writer-indexed"]["units_s"]
                     for r in cells if r["case"] == "writer"), None)
    if baseline:
        for r in cells:
            if r["case"] == "mixed":
                r["writer_rate_ratio"] = r["stages"]["writer-indexed"]["units_s"] / baseline
    return {"cells": cells, "boundaries": limits, "profiles": profiles}


def main():
    a = arguments()
    if a.binary:
        binaries = tuple(p.resolve(strict=True) for p in (a.binary, a.allocation_binary))
    else:
        binaries = common["cargo_binaries"](("readers", "reader-allocations"), FEATURES)
    info = common["metadata"](a, {"clients": a.clients}, "clients", binaries)
    info.update(features=FEATURES, cases=a.case, cores=a.cores, slots=a.slots, profile=a.profile,
                seed_rows=info.pop("rows_per_worker"), shared_sha256=info["driver_sha256"],
                driver_sha256=common["sha256"](Path(__file__)),
                isolated_sha256=common["sha256"](HERE / "bench-durability.py"),
                reader_limit_bytes=48 * a.slots << 20, engine_limit_bytes=256 << 20)
    a.output.mkdir(parents=True)
    write(a.output / "metadata.json", info)
    expected, cells, profiles = {}, [], {}
    try:
        with (a.output / "samples.jsonl").open("x") as raw:
            for case in a.case:
                ramp = a.clients if case in (*READS, "mixed") else [1]
                for clients in ramp:
                    r = cell(a, binaries, case, clients, expected, raw)
                    cells.append(r)
                    print(case, clients, r["verified_rows"], "verified", flush=True)
        if a.profile:
            clients = 1
            for case in a.case:
                if case in TRACE:
                    profiles[case] = profile(a, binaries[0], case, expected)
        write(a.output / "summary.json", results(cells, profiles))
    except ERRORS as exc:
        failed = dict.fromkeys(("pending", "missing", "dropped", "refused", "duplicates"))
        write(a.output / "incomplete.json", dict(failed, case=case, clients=clients, reason=str(exc)))
        raise


ERRORS = (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError)
if __name__ == "__main__":
    try:
        main()
    except ERRORS as error:
        sys.exit(str(error))
