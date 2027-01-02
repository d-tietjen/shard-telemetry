"""Join a fresh bounded reader's phase trace and S3 ledger, with fixed memory limits."""
import argparse
from array import array
from collections import Counter, defaultdict
from hashlib import sha256
import json
from pathlib import Path

from accounting import flag, natural, records
import s3_client


# One independent first/repeat pair. Keep at most two extra uint64 copies
# of each GET sample (phase and component) outside the measured process.
MAX_ATTEMPTS = 100_000
ATTEMPT = set("""kind index id queued_ns running_ns issue_ns headers_ns first_ns
                 body_end_ns end_ns http active_gets abandoned_bytes""".split())
WORK = set("""index_cpu_ns selection_cpu_ns checksum_cpu_ns decompression_cpu_ns
              exact_cpu_ns predicate_cpu_ns predicates frames rows summaries count_eligible
              fully_resolved partially_resolved proven_rows selected_frames candidate_rows
              unresolved_bytes slp2 slp3 slp4 other""".split())
QUERY = {"query", "status", "abandoned", "settled"}
BOUNDARIES = {"ready", "draining", "shutdown"}


def require(condition):
    if not condition:
        raise ValueError("inconsistent read observations")


def percentiles(values):
    ordered = sorted(values)
    return dict(samples=len(ordered), **{
        f"p{p}_ns": ordered[(len(ordered) * p + 99) // 100 - 1] for p in (50, 95, 99)
    })


class Reads:
    def __init__(self):
        self.counts = Counter()
        self.timings = defaultdict(lambda: array("Q"))

    def add(self, t, a):
        issue, headers, first, body_end = (t[k] for k in (
            "issue_ns", "headers_ns", "first_ns", "body_end_ns"))
        op = a["operation"]
        c = self.counts
        c["attempts"] += 1
        c["operations"] += int(not a["retry"])
        c["retries"] += int(a["retry"])
        c[op] += 1
        c["polled_bytes"] += a["polled_body_bytes"]
        c["polled_after_abandonment_bytes"] += t["abandoned_bytes"]
        if t["http"]:
            c["http_" + t["http"]] += 1
        if op != "GET":
            return
        # This is the store-wide number observed at issue, including any
        # unsettled work from another request. Do not sum component peaks.
        c["peak_active_gets"] = max(c["peak_active_gets"], t["active_gets"])
        c["logical_gets"] += int(not a["retry"])
        c["empty_gets"] += int(first is None and a["body"] == "complete")
        c["incomplete_gets"] += int(a["body"] != "complete")
        c["get_bytes"] += a["polled_body_bytes"]
        if not a["retry"]:
            self.timings["queue"].append(t["running_ns"] - t["queued_ns"])
        if headers is not None:
            self.timings["headers"].append(headers - issue)
        if first is not None:
            self.timings["first_data"].append(first - issue)
            if body_end is not None:
                self.timings["remaining_body"].append(body_end - first)
        self.timings["through_settlement"].append(t["end_ns"] - issue)
        if (a["outcome"] == "ok" and not a["retry"] and a["body"] == "complete"
                and a["status"] in (200, 206) and a["polled_body_bytes"] == a["response_length"]):
            selected = a["selected_bytes"]
            useful = a["polled_body_bytes"] if selected is None else selected
            c["selected_bytes"] += useful
            c["gap_bytes"] += a["polled_body_bytes"] - useful
        else:
            c["unresolved_transfer_bytes"] += a["polled_body_bytes"]

    def report(self):
        return {"counts": self.counts,
                "get": {k: percentiles(v) for k, v in self.timings.items()}}


def check_attempt(t, a, index):
    require(set(t) == ATTEMPT and natural(t["index"]) == index == a["index"])
    require(a["operation"] in {"GET", "HEAD", "LIST"})
    require(t["http"] in (None, "1.1", "2", "3", "other"))
    require((t["http"] is None) == (t["headers_ns"] is None) == (a["status"] is None))
    require((t["first_ns"] is not None) == bool(a["polled_body_bytes"]))
    require((t["body_end_ns"] is not None) == (a["body"] == "complete"))
    require((natural(t["active_gets"]) > 0) == (a["operation"] == "GET"))
    require(natural(t["abandoned_bytes"]) <= a["polled_body_bytes"])
    times = [natural(t[k]) for k in ("queued_ns", "running_ns", "issue_ns")]
    times.extend(natural(t[k]) for k in ("headers_ns", "first_ns", "body_end_ns")
                 if t[k] is not None)
    times.append(natural(t["end_ns"]))
    require(times == sorted(times))


def summarize(client, trace, client_sha, trace_sha):
    # Validate the original contract, including retries and the client trailer.
    ledger = s3_client.summarize(client, client_sha)
    require(ledger["records"] <= MAX_ATTEMPTS and "selection" in ledger)
    client.seek(0)
    match = sha256()
    attempts = records(client, match, limit=512)
    phases = defaultdict(Reads)
    components = defaultdict(Reads)
    boundaries, requests = {}, {}
    digest, closed, index = sha256(), False, 0
    for row in records(trace, digest, limit=2048):
        require(not closed and type(row) is dict)
        kind = row["kind"]
        if kind == "end":
            require(set(row) == {"kind", "records"})
            require(natural(row["records"]) == index == ledger["records"])
            closed = True
            continue
        if kind in BOUNDARIES:
            require(set(row) == {"kind", "ns"} and kind not in boundaries)
            ns = natural(row["ns"])
            if kind == "ready":
                require(not boundaries)
            else:
                require("ready" in boundaries and "shutdown" not in boundaries)
                require(ns >= max(boundaries.values()))
            boundaries[kind] = ns
            continue
        q = natural(row["id"])
        # This reducer intentionally accepts only the one- or two-query harness.
        require(q in (0, 1, 2))
        if kind == "query":
            require(q and q not in requests and set(row) == {"kind", "id", "ns"})
            start = natural(row["ns"])
            require(set(boundaries) == {"ready"} and q == len(requests) + 1)
            require(start >= (boundaries["ready"] if q == 1 else requests[1]["query"]))
            requests[q] = {"query": start, "work": Counter()}
            continue
        require(not q or q in requests)
        if kind in QUERY:
            require(q != 0)
            request = requests[q]
            require(kind not in request and natural(row["ns"]) >= request["query"])
            expected = {"kind", "id", "ns"}
            if kind == "status":
                expected.add("status")
                code = natural(row["status"])
                require(100 <= code <= 599)
                request["http_status"] = code
            elif kind == "abandoned":
                expected.add("reason")
                require(row["reason"] in ("disconnect", "deadline", "error"))
                request["reason"] = row["reason"]
            require(set(row) == expected)
            request[kind] = row["ns"]
            continue
        if kind == "work":
            require(q and set(row) == {"kind", "id", "thread_clock", "work"})
            request = requests[q]
            available = flag(row["thread_clock"])
            require(request.setdefault("thread_clock", available) == available)
            w = row["work"]
            # Traces written before SLP4 lack exactly this counter.
            require(set(w) in (WORK, WORK - {"slp4"}) and all(natural(n) >= 0 for n in w.values()))
            require(w["proven_rows"] <= w["rows"])
            require(w["count_eligible"] <= w["summaries"] <= w["frames"])
            require(w["fully_resolved"] + w["partially_resolved"] <= w["frames"])
            require(w["predicate_cpu_ns"] <= w["exact_cpu_ns"])
            request["work"].update(w)
            continue
        require(kind == "attempt")
        index += 1
        a = next(attempts, None)
        require(a and index <= ledger["records"])
        check_attempt(row, a, index)
        if q:
            phase = "first" if q == 1 else "repeat"
            request = requests[q]
            require(row["queued_ns"] >= request["query"])
            request["last_end_ns"] = max(request.get("last_end_ns", 0), row["end_ns"])
            if row["abandoned_bytes"]:
                request["abandoned_bytes"] = request.get("abandoned_bytes", 0) + row["abandoned_bytes"]
        elif "ready" not in boundaries or row["queued_ns"] < boundaries["ready"]:
            phase = "open"
        elif row["queued_ns"] >= boundaries.get("draining", boundaries.get("shutdown", 1 << 64)):
            phase = "shutdown"
        else:
            phase = "background"
        phases[phase].add(row, a)
        components[phase, a["component"]].add(row, a)

    require(closed and set(requests) in ({1}, {1, 2}) and "ready" in boundaries and "shutdown" in boundaries)
    require(next(attempts, None) == {"kind": "s3_client_end", "records": index})
    require(next(attempts, None) is None and match.hexdigest() == client_sha and digest.hexdigest() == trace_sha)
    for q, r in requests.items():
        require("settled" in r and ("status" in r or "abandoned" in r))
        require(r["settled"] >= max(r.get(k, 0) for k in ("last_end_ns", "abandoned", "status")))
        require(not r.get("abandoned_bytes") or "abandoned" in r)
        r["through_settlement_ns"] = r["settled"] - r["query"]
        if "abandoned" in r:
            r["after_abandonment_ns"] = r["settled"] - r["abandoned"]
        name = "first" if q == 1 else "repeat"
        phases.setdefault(name, Reads())  # Include a refusal with no service calls.
    return {"client_sha256": client_sha, "trace_sha256": trace_sha,
            "attempts": index, "boundaries": boundaries, "requests": requests,
            "phases": {k: v.report() for k, v in phases.items()},
            "components": {f"{k}/{c}": v.report() for (k, c), v in components.items()}}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("client", type=Path)
    parser.add_argument("trace", type=Path)
    parser.add_argument("--client-sha256", required=True)
    parser.add_argument("--trace-sha256", required=True)
    args = parser.parse_args()
    try:
        with args.client.open("rb") as client, args.trace.open("rb") as trace:
            report = summarize(client, trace, args.client_sha256, args.trace_sha256)
        print(json.dumps(report, sort_keys=True))
    except (OSError, ValueError, TypeError, KeyError):
        parser.error("invalid or unavailable S3 read trace")
