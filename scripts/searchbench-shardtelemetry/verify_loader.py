"""Admit a run only after exact typed readback from an independent cold reader."""
import argparse
from collections import Counter
from decimal import Decimal
import json
from pathlib import Path
import re

from accounting import CAPTURE_PHASES, INGESTION_PHASES, MIB, NATIVE_ACK_BYTES, flag, natural, read_json, records
from declared_readback import DECLARED_COLUMNS, checked_coverage
from fresh_reader import MAX_FLUSH_SECONDS, verify_capture
from pair_answers import check_collection
from stream import digest, files_in, identify, source_identity


PROTOCOL = {"legacy-otlp": "OTLP", "logger-otlp": "OTLP", "native": "NATIVE"}
ARMS = {*PROTOCOL, "embedded", "declared"}
SETTINGS = ("run", "revision", "tenant", "region", "shards", "partitions", "ram", "cpu_set", "cores",
            "linger_micros", "max_request_bytes")
PAIR_KEYS = ("run", "arm", "source_id", "rows", "manifest_sha256", "receipt_sha256",
             "scope_sha256", "readback_sha256", "query_sha256")


def hex_digest(value, length=64):
    if not isinstance(value, str) or len(value) != length or not re.fullmatch("[0-9a-f]+", value):
        raise ValueError("invalid canonical digest")
    return value


def seconds_to_ns(value):
    if not re.fullmatch(r"[0-9]{1,10}\.[0-9]{6}", value):
        raise ValueError("invalid legacy elapsed seconds")
    return int(Decimal(value) * 1_000_000_000)


def legacy(log, pin):
    """Read the original load hook's output without changing its hot path."""
    text = {}
    with log.open("rb") as source:
        while raw := source.readline(65537):
            if len(raw) > 65536:
                raise ValueError("oversize legacy output")
            name, _, value = raw.decode().strip().partition(": ")
            if name in {"loaded rows", "S3 settlement elapsed seconds", "batch limits", "accepted batches",
                        "batch acceptance p50 upper ns", "batch acceptance p99 upper ns", "load elapsed seconds"}:
                if name in text:
                    raise ValueError("multiple legacy loads in receipt")
                text[name] = value
    limits = re.fullmatch(r"(\d+) rows, (\d+) Arrow bytes, (\d+) OTLP bytes", text["batch limits"])
    if not limits or list(map(int, limits.groups())) != [
            pin["batch_rows"], pin["arrow_bytes"], pin["max_request_bytes"]]:
        raise ValueError("legacy input allowance differs")
    if int(text["loaded rows"]) != pin["reference"]["rows"]:
        raise ValueError("legacy load incomplete")
    return {
        "arm": "legacy-otlp", "legacy_limits": text["batch limits"],
        "submitted_batches": int(text["accepted batches"]),
        "through_last_ack_ns": seconds_to_ns(text["load elapsed seconds"]),
        "through_flush_ns": seconds_to_ns(text["S3 settlement elapsed seconds"]),
        "ack_boundary": "otlp_acceptance",
        "ack": {f"p{p}_upper_ns": int(text[f"batch acceptance p{p} upper ns"]) for p in (50, 99)},
    }


def row_order_policy(arm):
    """Describe sender iteration separately from any partition's visible offsets."""
    if arm not in ARMS:
        raise ValueError("unknown sender order policy")
    legacy = arm == "legacy-otlp"
    return {"input": "pin_only" if legacy else "digest_checked",
            "sender": "resource_then_scope_per_request" if legacy else "source_iteration",
            "readback": "unordered_multiset"}


def deployment(witness, receipt, pin):
    """Bind the actual launch evidence, including settings absent from legacy stdout."""
    arm = receipt["arm"]
    if arm not in ARMS or arm != witness["arm"]:
        raise ValueError("unexpected ingestion path")
    for key in ("run", "tenant", "region", "cpu_set", "hardware"):
        if not isinstance(witness[key], str) or not 0 < len(witness[key].strip()) <= 256:
            raise ValueError("missing launch identity")
    for key in ("cores", "shards", "partitions", "ram", "max_request_bytes"):
        if not natural(witness[key]):
            raise ValueError("invalid resource or topology setting")
    natural(witness["linger_micros"])
    hex_digest(witness["revision"], 40)
    hex_digest(witness["scope_sha256"])
    if witness["max_request_bytes"] != pin["max_request_bytes"] or natural(witness["load_workers"]) != 1:
        raise ValueError("input allowance or sender concurrency differs")
    journal = flag(witness["recovery_journal"])
    if arm in PROTOCOL:
        profile = "standalone-balanced"
    else:
        profile = receipt["settings"]["profile"]
        if profile not in {"reader", "writer"} or journal:
            raise ValueError("embedded launch policy differs from loader")
    if arm == "legacy-otlp":
        if not receipt.get("legacy_limits"):
            raise ValueError("missing original OTLP output")
    else:
        settings = receipt["settings"]
        if settings["s3"] is not True or any(
                type(settings[k]) is not type(witness[k]) or settings[k] != witness[k] for k in SETTINGS):
            raise ValueError("cold reader or resource identity differs from the writer")
    boundary = "otlp_acceptance" if PROTOCOL.get(arm) == "OTLP" else "durable_indexed"
    if receipt["ack_boundary"] != boundary:
        raise ValueError("incorrect acknowledgement boundary")
    # The original control starts its timer after metadata and includes
    # protobuf construction in latency. Rust times each submission after
    # conversion, and its throughput clock includes neutral stream input.
    legacy_timer = arm == "legacy-otlp"
    return {"memory_policy": profile, "recovery_journal": journal, "ack_boundary": boundary,
            "row_order": row_order_policy(arm),
            "throughput_start": "parquet_iteration" if legacy_timer else "neutral_stream_wait",
            "latency_start": "protobuf_preparation" if legacy_timer else "submission"}


def resources(witness, receipt):
    result = {k: witness[k] for k in (*SETTINGS[1:], "hardware", "load_workers")}
    legacy = receipt["arm"] == "legacy-otlp"
    current = "template_input" in receipt
    if not current and "engine_bytes" not in witness and "memory" not in receipt:
        return result  # Historical controls compare only with each other.
    engine = natural(witness.get("engine_bytes"))
    if not 0 < engine < witness["ram"]:
        raise ValueError("invalid engine cap within total memory")
    if not legacy:
        plan = receipt.get("memory")
        if (not current or type(plan) is not dict or natural(plan.get("engine_bytes")) != engine
                or natural(plan.get("loader_bytes")) + engine != witness["ram"]):
            raise ValueError("loader and engine reservations differ from the witnessed budget")
        input_bytes = natural(plan.get("input_bytes"))
        logger = natural(plan.get("logger_bytes"))
        projection = natural(plan.get("projection_bytes"))
        reserve = natural(plan.get("headroom_bytes"))
        observer = natural(plan.get("observation_bytes", 0))
        if observer != (512 << 10 if "wire_capture" in receipt else 0):
            raise ValueError("unexpected or missing sender observation reservation")
        producer = receipt["template_input"] or {}
        fixed = producer.get("producer_pool_bytes", 0) + producer.get("registry_handle_bytes", 0)
        if (not input_bytes or not projection or logger <= fixed
                or input_bytes + max(logger, projection) + reserve + observer != plan["loader_bytes"]):
            raise ValueError("inconsistent loader reservation components")
    result["engine_bytes"] = engine
    return result


def request_limits(receipt, pin):
    """Check load observations separately from network requests and storage."""
    if receipt.get("s3_capture_error") is not None:
        raise ValueError("failed S3 client observation")
    arm, transfers = receipt["arm"], receipt["transfers"]
    limit = pin["max_request_bytes"]
    batches = natural(receipt["submitted_batches"])
    source = natural(receipt.get("completed_source_batches"))
    rows = pin["reference"]["rows"]
    # A submission may span several wire frames and durable ranges. It still
    # covers one complete producer batch regardless of source transitions.
    if (not source == batches <= rows <= source * pin["batch_rows"]
            or natural(receipt["ack"].get("samples")) != batches
            or transfers.get("attempted_id") is not None or receipt.get("submission_error") is not None
            or receipt.get("settlement_error") is not None):
        raise ValueError("incomplete submissions or inconsistent acknowledgements")
    ranges = natural(transfers.get("confirmed_ranges"))
    if "source_entries" in transfers:
        entries = natural(transfers["source_entries"])
        if arm in {"declared", "native"}:
            if not batches <= entries <= rows:
                raise ValueError("inconsistent source table size")
        elif entries:
            raise ValueError("unexpected source table")
    if arm == "logger-otlp":
        if ranges:
            raise ValueError("OTLP does not confirm durable ranges")
    elif not batches <= ranges <= rows:
        raise ValueError("confirmed ranges cannot cover the submitted batches")
    if arm != "native" and any(natural(transfers.get(field)) for field in (
            "native_retries", "negotiated_columns", "typed_pages")):
        raise ValueError("unexpected native transfer counters")
    fields = {"otlp_peak_body_bytes", "otlp_body_limit_bytes", "native_frame_limit_bytes"}
    current = "template_input" in receipt
    if fields.intersection(transfers) != (fields if current else set()):
        raise ValueError("incomplete or mixed transfer receipt")
    if arm == "logger-otlp":
        total = natural(transfers.get("otlp_body_bytes"))
        if not batches <= total <= batches * limit:
            raise ValueError("impossible OTLP body total")
        if current:
            peak = natural(transfers["otlp_peak_body_bytes"])
            if (natural(transfers["otlp_body_limit_bytes"]) != limit or not 0 < peak <= limit
                    or not peak + batches - 1 <= total <= peak * batches):
                raise ValueError("inconsistent OTLP body limit or maximum")
    elif (natural(transfers.get("otlp_body_bytes")) or natural(transfers.get("otlp_response_bytes"))
          or transfers.get("otlp_peak_body_bytes") is not None
          or transfers.get("otlp_body_limit_bytes") is not None):
        raise ValueError("unexpected OTLP transfer observation")
    if arm == "native" and current:
        if natural(transfers["native_frame_limit_bytes"]) != min(limit, MIB):
            raise ValueError("native sender frame limit differs")
    elif transfers.get("native_frame_limit_bytes") is not None:
        raise ValueError("unexpected native transfer observation")
    return {k: transfers[k] for k in fields if transfers.get(k) is not None}


def check_payload_counts(arm, wire, batches, rows):
    """Apply the same count constraints to current and saved admissions."""
    if not wire:
        raise ValueError("repeat admission with reconciled physical payload observations")
    expected, retries = batches, 0
    if arm == "native":
        expected = natural(wire.get("confirmed_ranges"))
        retries = natural(wire.get("retries"))
        # One STB2 slice covers 1..8192 rows, with at most one retry.
        if not batches <= expected <= rows <= expected * 8192 or retries > expected:
            raise ValueError("impossible native slice or retry count")
    if (natural(wire.get("wire_exchanges")) != expected or natural(wire.get("attempts")) != expected + retries
            or natural(wire.get("retries")) != retries or natural(wire.get("failures")) != retries):
        raise ValueError("physical payload attempts differ from successful delivery")


def payload_wire(attempts, receipt, pin, batches):
    """Bind successful delivery to this sender's physical ingestion attempts."""
    protocol = PROTOCOL.get(receipt["arm"])
    payloads = {key for key in attempts if key.startswith("wire/ingest/payload/")}
    key = f"wire/ingest/payload/{protocol}"
    if payloads != ({key} if protocol else set()):
        raise ValueError("missing or unexpected ingestion payload transport")
    if not protocol:
        return None

    wire = attempts[key]
    sent = natural(wire.get("sent"))
    received = natural(wire.get("received"))
    successful = natural(wire.get("wire_successful_sent"))
    if protocol == "NATIVE":
        transfers = receipt["transfers"]
        expected = natural(transfers["confirmed_ranges"])
        retries = natural(transfers.get("native_retries"))
        # Each request includes STNP and STB2 headers, tenant and compressed data.
        header = 32 + 88 + len(receipt["settings"]["tenant"].encode())
        smallest = natural(wire.get("smallest_frame_bytes"))
        peak = natural(wire.get("peak_frame_bytes"))
        if (natural(wire.get("retries")) != retries or natural(transfers.get("typed_pages")) > expected
                or natural(wire.get("retry_mismatches"))
                or not header < smallest <= peak <= min(MIB, pin["max_request_bytes"])
                or not smallest * expected <= successful <= peak * expected
                or not successful <= sent <= successful + retries * peak or received < NATIVE_ACK_BYTES * expected):
            raise ValueError("inconsistent native slices or retransmissions")
        detail = {"confirmed_ranges": expected, "peak_frame_bytes": peak}
    else:
        body = natural(wire.get("otlp_body_bytes"))
        response = natural(wire.get("otlp_response_bytes"))
        peak = natural(wire.get("otlp_peak_body_bytes"))
        if (not 0 < peak <= pin["max_request_bytes"] or not peak + batches - 1 <= body <= peak * batches
                or sent != successful or sent < body + batches or received < response + batches):
            raise ValueError("inconsistent OTLP body or exchange sizes")
        if receipt["arm"] == "logger-otlp":
            transfers = receipt["transfers"]
            if (body != transfers["otlp_body_bytes"] or response != natural(transfers.get("otlp_response_bytes"))
                    or ("template_input" in receipt and peak != transfers["otlp_peak_body_bytes"])):
                raise ValueError("OTLP body observations differ from the loader")
        detail = {"otlp_body_bytes": body, "otlp_response_bytes": response, "otlp_peak_body_bytes": peak}
    result = {"sent": sent, "received": received, **detail,
              **{k: wire.get(k) for k in ("attempts", "wire_exchanges", "failures", "retries")}}
    check_payload_counts(receipt["arm"], result, batches, pin["reference"]["rows"])
    return result


def read_summary(probe, batches, through_ack, ack=None):
    """Require a positive call intersection on a successful nonempty page."""
    if not isinstance(probe, dict):
        raise ValueError("missing read probe counters")
    counts = {key: natural(probe.get(key)) for key in (
        "interval_ms", "successes", "failures", "nonempty", "nonempty_during_load", "reads_spanning_an_ack",
        "reads_overlapping_ingest", "nonempty_overlapping_ingest", "reads_after_last_ack", "nonempty_overlap_ns")}
    successes = counts["successes"]
    nonempty = counts["nonempty"]
    during = counts["nonempty_during_load"]
    spanning = counts["reads_spanning_an_ack"]
    overlapping = counts["reads_overlapping_ingest"]
    active = counts["nonempty_overlapping_ingest"]
    if (counts["failures"] or probe.get("first_error") is not None
            or not 1 <= counts["interval_ms"] <= 60_000
            or not during <= nonempty <= successes or spanning > batches
            or max(overlapping, spanning, during) + counts["reads_after_last_ack"] > successes
            or not 0 < active <= min(nonempty, overlapping)
            or overlapping - active > successes - nonempty
            or spanning > during + successes - nonempty
            or (batches == 1 and during > spanning)):
        raise ValueError("invalid concurrent read counters or read failures observed")
    if ack is not None:
        histogram = probe.get("elapsed_histogram")
        if not isinstance(histogram, dict) or natural(histogram.get("samples")) != successes:
            raise ValueError("read timing samples differ from successful pages")
        counts["max_read_ns"] = natural(histogram.get("maximum_ns"))
        counts["max_ack_ns"] = natural(ack.get("maximum_ns"))
    else:
        # Saved admissions retain these bounds without the full histograms.
        for key in ("max_read_ns", "max_ack_ns"):
            counts[key] = natural(probe.get(key))
    if (not 0 < counts["nonempty_overlap_ns"] <= min(counts["max_read_ns"], counts["max_ack_ns"])
            or counts["max_ack_ns"] > natural(through_ack)):
        raise ValueError("probe overlap outside measured read or submission")
    return counts


def control_counts(arm, batches, payload, probe):
    """Successful sender controls and the independent probe's native exchanges."""
    if arm not in PROTOCOL:
        return {}
    controls = {"wire/flush/control/HTTP": 1}
    if arm == "native":
        retries = payload["retries"]
        controls["wire/startup/authentication/NATIVE"] = 1
        controls["wire/startup/describe/NATIVE"] = 1
        controls["wire/ingest/negotiation/NATIVE"] = batches + retries
        if retries:
            controls["wire/ingest/authentication/NATIVE"] = retries
    if probe is not None:
        if arm == "legacy-otlp":
            raise ValueError("legacy hook has no concurrent reader")
        # reads.rs opens its own single-connection native client on both remote arms.
        controls["wire/active_reads/authentication/NATIVE"] = 1
        controls["wire/active_reads/payload/NATIVE"] = probe["successes"]
    return controls


def wire_controls(attempts, arm, controls):
    expected = set(controls)
    if arm in PROTOCOL:
        expected.add(f"wire/ingest/payload/{PROTOCOL[arm]}")
    if {k for k in attempts if k.startswith("wire/") and k.split("/")[1] in CAPTURE_PHASES} != expected:
        raise ValueError("unexpected or missing sender controls or probe traffic")
    for key, required in controls.items():
        series = attempts[key]
        if (natural(series.get("attempts")) != required or natural(series.get("wire_exchanges")) != required
                or natural(series.get("retries")) or natural(series.get("failures"))):
            raise ValueError("incomplete sender control or read probe")


def capture_totals(summary, controls, payload_attempts):
    """Bind the complete ordered file and separate the probe's share."""
    if not isinstance(summary, dict) or natural(summary.get("records")) != sum(controls.values()) + payload_attempts:
        raise ValueError("capture count differs from sender and reader exchanges")
    result = {"records": summary["records"], "sha256": hex_digest(summary.get("sha256"))}
    expected = sum(n for k, n in controls.items() if k.startswith("wire/active_reads/"))
    if expected or "active_reads" in summary:
        reads = summary.get("active_reads")
        if (not expected or not isinstance(reads, dict) or natural(reads.get("records")) != expected
                or min(natural(reads.get("sent_bytes")), natural(reads.get("received_bytes"))) < expected):
            raise ValueError("missing or inconsistent captured read traffic")
        result["active_reads"] = {k: reads[k] for k in ("records", "sent_bytes", "received_bytes")}
    return result


def sender_capture(costs, receipt, controls, payload_attempts):
    """Reconcile both clients against the same bounded fragment."""
    capture = receipt.get("wire_capture")
    if receipt.get("wire_capture_error") is not None:
        raise ValueError("failed sender observation")
    if capture is None:
        if "wire_capture" in costs:
            raise ValueError("unexpected sender fragment")
        return None
    arm = receipt["arm"]
    clients = {"native": "native+hyper-http1", "logger-otlp": "hyper-http1"}
    if (arm not in clients or not isinstance(capture, dict) or capture.get("client") != clients[arm]
            or "template_input" not in receipt):
        raise ValueError("unexpected sender client")
    totals = capture_totals(capture, controls, payload_attempts)
    if totals != capture_totals(costs.get("wire_capture"), controls, payload_attempts):
        raise ValueError("sender fragment differs from the loader receipt")
    if "active_reads" in totals:
        for direction in ("sent", "received"):
            measured = sum(natural(costs["physical_attempts"][k].get(direction))
                           for k in controls if k.startswith("wire/active_reads/"))
            if totals["active_reads"][direction + "_bytes"] != measured:
                raise ValueError("captured read bytes differ from physical attempts")
    return {"client": clients[arm], **totals}


def physical(costs, receipt, pin):
    """An error body, catalog refresh or unrelated query is not a payload transfer."""
    attempts = costs["physical_attempts"]

    def successes(op, field):
        return sum(natural(attempts.get(f"s3/{phase}/payload/{op}", {}).get(field, 0))
                   for phase in INGESTION_PHASES)

    uploaded = successes("PUT", "successful_uploads") or (
        successes("MULTIPART_PART", "successful_uploads")
        and successes("MULTIPART_COMPLETE", "attempts") > successes("MULTIPART_COMPLETE", "failures"))
    gets = attempts.get("s3/cold_verify/payload/GET", {}).get("useful_gets", 0)
    payload = costs["inventory"].get("payload", {})
    if "inventory_coverage" in costs or "current_bytes" in payload:
        coverage = costs.get("inventory_coverage")
        if (not isinstance(coverage, dict) or coverage.get("pricing_complete") is not True
                or natural(coverage.get("delete_markers")) or natural(coverage.get("unpriced_versions"))
                or costs["usd_per_million_rows"].get("settled_storage_per_month") is None
                or not 0 < natural(payload.get("current_bytes", 0)) <= natural(payload.get("physical_bytes", 0))):
            raise ValueError("incomplete storage pricing or missing current payload")
        hex_digest(coverage.get("sha256"))
    if (not uploaded or not natural(gets) or gets != natural(costs["cold_verification_gets"])
            or not natural(payload.get("physical_bytes", 0)) or not costs.get("settled_local")):
        raise ValueError("missing writer publication, settled storage or cold payload evidence")
    batches = natural(receipt["submitted_batches"])
    if not batches <= costs["rows"] <= batches * pin["batch_rows"]:
        raise ValueError("submitted batches cannot cover the pinned source")
    return payload_wire(attempts, receipt, pin, batches)


def readback_limits(report):
    conversion = report.get("conversion_limits")
    if (not isinstance(conversion, dict) or set(conversion) != {"batch_rows", "arrow_bytes"}
            or not 1 <= natural(conversion["batch_rows"]) <= 4096
            or natural(conversion["arrow_bytes"]) not in (16 * MIB, 32 * MIB, 64 * MIB)):
        raise ValueError("missing or invalid readback conversion limits")
    return conversion


def check(pin, receipt, cold, costs, witness):
    ref = pin["reference"]
    hex_digest(ref["multiset_digest"], 128)
    hex_digest(pin["source_id"])
    hex_digest(pin["ordered_digest"])
    hex_digest(pin["query_sha256"])
    if (pin["version"] != 1 or not natural(ref["rows"])
            or not 1 <= natural(pin["batch_rows"]) <= 65536
            or not 1 <= natural(pin["max_request_bytes"]) <= 16 * MIB
            or pin["arrow_bytes"] not in (16 * MIB, 32 * MIB, 64 * MIB)
            or any(natural(pin["null_ids_as_absent"][k]) > ref["rows"] for k in ("trace_id", "span_id"))
            or natural(ref["max_timestamp_ns"]) < natural(ref["min_timestamp_ns"])):
        raise ValueError("invalid typed reference")
    if (cold["match"] is not True or cold["reference"] != ref or cold["observed"] != ref
            or cold.get("row_order") != "ignored" or not natural(cold["arrow_streams"])):
        raise ValueError("independent typed readback differs")
    conversion = readback_limits(cold)
    if any(conversion[key] > pin[key] for key in conversion):
        raise ValueError("readback conversion exceeds pin")
    arm = receipt["arm"]
    policy = deployment(witness, receipt, pin)
    requested = flag(witness.get("declared_templates", False))
    templates = checked_coverage(arm, receipt, cold, ref["rows"], requested)
    if requested:
        expected = hex_digest(cold.get("source_attribute_order_digest"), 128)
        if (cold.get("reader_attribute_order_digest") != expected
                or cold.get("arrow_columns") != DECLARED_COLUMNS):
            raise ValueError("missing declared columns or changed source attribute order")
        policy["logger_registry"] = templates["registry"]
    if (witness["fresh_reader"] is not True or witness["writer_stopped"] is not True
            or costs["source_id"] != pin["source_id"] or costs["arm"] != arm
            or costs["scope_sha256"] != witness["scope_sha256"]
            or costs["receipt_sha256"] != witness["receipt_sha256"]
            or natural(costs["rows"]) != ref["rows"] or costs["run"] != witness["run"]):
        raise ValueError("independent cold reader evidence is incomplete")
    probe = None
    limits = {}
    if arm != "legacy-otlp":
        if (receipt["completed"] is not True or receipt["eligible_for_cold_verification"] is not True
                or receipt["source_id"] != pin["source_id"] or receipt["reference"] != ref
                or receipt["ordered_digest"] != pin["ordered_digest"]
                or natural(receipt["input_rows"]) != ref["rows"]
                or natural(receipt["acknowledged_rows"]) != ref["rows"]
                or natural(receipt["mapping"]["changed_rows"]) or receipt["mapping"]["transformed_fields"]
                or natural(receipt["transfers"]["negotiated_envelopes"])
                or natural(receipt["transfers"]["partial_confirmed_rows"])):
            raise ValueError("partial, transformed or fallback load")
        limits = request_limits(receipt, pin)
        if arm == "native" and natural(receipt["transfers"]["negotiated_columns"]) != receipt["submitted_batches"]:
            raise ValueError("unconfirmed native column transfer")
        if receipt["reads"] is not None:
            probe = read_summary(receipt["reads"], receipt["submitted_batches"],
                                 receipt["through_last_ack_ns"], receipt["ack"])
    elif receipt.get("reads") is not None:
        raise ValueError("legacy hook has no concurrent reader")
    wire = physical(costs, receipt, pin)
    controls = control_counts(arm, receipt["submitted_batches"], wire, probe)
    wire_controls(costs["physical_attempts"], arm, controls)
    capture = sender_capture(costs, receipt, controls, wire["attempts"] if wire else 0)
    if capture:
        policy["sender_client"] = capture["client"]
    ack_ns = natural(receipt["through_last_ack_ns"])
    settled_ns = natural(receipt["through_flush_ns"])
    p50, p99 = (natural(receipt["ack"][f"p{p}_upper_ns"]) for p in (50, 99))
    if not 0 < ack_ns <= settled_ns or not 0 < p50 <= p99:
        raise ValueError("missing or inconsistent delivery timings")
    return {
        "arm": arm, "source_id": pin["source_id"], "rows": ref["rows"], "run": costs["run"],
        "pinned_ordered_digest": pin["ordered_digest"],
        "manifest_sha256": hex_digest(witness["manifest_sha256"]),
        "readback_sha256": hex_digest(witness["readback_sha256"]),
        "costs_sha256": hex_digest(witness["costs_sha256"]),
        "receipt_sha256": hex_digest(witness["receipt_sha256"]), "query_sha256": pin["query_sha256"],
        "scope_sha256": witness["scope_sha256"], "null_ids_as_absent": pin["null_ids_as_absent"],
        "resources": resources(witness, receipt),
        "policy": policy, "read_interval_ms": None if probe is None else probe["interval_ms"],
        "delivery": {"through_last_ack_ns": ack_ns, "through_flush_ns": settled_ns,
                     "p50_upper_ns": p50, "p99_upper_ns": p99, "submitted_batches": receipt["submitted_batches"],
                     **({"payload_wire": wire, "wire_controls": controls} if wire is not None else {}),
                     **({"reads": probe} if probe is not None else {}),
                     **({"wire_capture": capture} if capture else {})},
        "typed_readback": True, "ready_for_query_checks": True, "conversion_limits": conversion,
        **({"template_input": templates} if templates is not None else {}),
        **({"request_limits": limits} if limits else {}),
    }


def pairs(source, admission):
    """Bind one first/repeat ledger to its exact run and retain canonical answer evidence."""
    lines = records(source)
    header = next(lines, None)
    reader = None
    if isinstance(header, dict) and "reader_binary_sha256" in header:
        reader = hex_digest(header.pop("reader_binary_sha256"))
    collection = None
    if isinstance(header, dict) and "collection" in header:
        collection = header.pop("collection")
        if not isinstance(collection, dict):
            raise ValueError("invalid collector evidence")
    if header != {"kind": "pairs", **{k: admission[k] for k in PAIR_KEYS}}:
        raise ValueError("query ledger belongs to a different run, corpus, receipt or query set")
    return pair_summary(((row.get("id") if isinstance(row, dict) else None, row) for row in lines),
                        reader, collection)


def pairs_file(path, admission, references=None):
    """Reopen the saved input, answer and process observations at admission."""
    with path.open("rb") as source:
        summary = pairs(source, admission)
    if ("collection" in summary) != (references is not None):
        raise ValueError("supply --references exactly for collected query pairs")
    if references is not None:
        check_collection(path.parent, admission, summary, references)
    if "reader_binary_sha256" in summary:
        for query, row in summary["pairs"].items():
            verify_capture(path.parent / f"Q{int(query):02d}.s3.jsonl", row["reader"]["s3_sha256"])
    return summary


def checked_reader_policy(policy):
    """Validate both freshly collected and replayed query limits."""
    keys = {"deadlines_seconds", "runtime_workers", "reader_grace_seconds", "flush_timeout_seconds"}
    if not isinstance(policy, dict) or set(policy) != keys:
        raise ValueError("missing or invalid reader policy")
    deadlines = policy["deadlines_seconds"]
    if (not isinstance(deadlines, dict) or set(deadlines) != {"cold", "warm"}
            or any(not 1 <= natural(n) <= 99999 for n in deadlines.values())
            or not natural(policy["runtime_workers"])
            or not 1 <= natural(policy["flush_timeout_seconds"]) <= MAX_FLUSH_SECONDS
            or natural(policy["reader_grace_seconds"]) <= max(deadlines.values()) + 5):
        raise ValueError("invalid reader limits or grace shorter than the server requires")
    return policy


def pair_summary(rows, reader_binary_sha256=None, collection=None):
    if reader_binary_sha256 is not None and collection is None:
        raise ValueError("fresh readers require collector evidence")
    outcomes = {}
    totals = Counter()
    comparable = []
    for key, row in rows:
        index = natural(key)
        if not 1 <= index <= 92 or str(index) in outcomes:
            raise ValueError("unexpected or duplicate query ID")
        pair = {}
        if not isinstance(row, dict) or ("reader" in row) != (reader_binary_sha256 is not None):
            raise ValueError("inconsistent reader lifecycle across query pairs")
        if reader_binary_sha256 is not None:
            reader = row["reader"]
            if (not isinstance(reader, dict) or not natural(reader.get("ready_ns"))
                    or not natural(reader.get("shutdown_ns"))):
                raise ValueError("missing fresh reader timing")
            pair["reader"] = {"ready_ns": reader["ready_ns"], "shutdown_ns": reader["shutdown_ns"],
                              "s3_sha256": hex_digest(reader.get("s3_sha256"))}
        for phase in ("cold", "warm"):
            result = row.get(phase) if isinstance(row, dict) else None
            if not isinstance(result, dict):
                raise ValueError("missing query outcome")
            status = result.get("status")
            if status not in ("ok", "unsupported", "timeout", "failed", "different"):
                raise ValueError("invalid query status")
            outcome = {"status": status}
            if collection is not None:
                outcome["raw_sha256"] = hex_digest(result.get("raw_sha256"))
            elif "raw_sha256" in result:
                raise ValueError("captured answers require collector evidence")
            if status in ("ok", "different") or "elapsed_ns" in result:
                outcome["elapsed_ns"] = natural(result.get("elapsed_ns"))
                if not outcome["elapsed_ns"]:
                    raise ValueError("missing query timing")
            if status in ("ok", "different"):
                expected = hex_digest(row.get("reference_sha256"))
                actual = hex_digest(result.get("answer_sha256"))
                if ((actual == expected) != (status == "ok")
                        or (status == "ok" and result.get("answers_verified") is not True)):
                    raise ValueError("unchecked or inconsistent canonical answer")
                pair["reference_sha256"] = expected
                outcome["answer_sha256"] = actual
                if status == "ok":
                    outcome["answers_verified"] = True
            if status != "ok":
                reason = result.get("reason")
                if not isinstance(reason, str) or not reason.strip() or len(reason) > 512:
                    raise ValueError("missing or oversize query diagnostic")
                outcome["reason"] = reason
            pair[phase] = outcome
            totals[f"{phase}_{status}"] += 1
        if pair["cold"]["status"] == pair["warm"]["status"] == "ok":
            comparable.append(index)
        outcomes[str(index)] = pair
    if len(outcomes) != 92:
        raise ValueError("missing query pair")
    results = {"counts": totals, "pairs": outcomes, "verified_pairs": sorted(comparable)}
    if reader_binary_sha256 is not None:
        results["reader_binary_sha256"] = hex_digest(reader_binary_sha256)
    if collection is not None:
        if (not isinstance(collection, dict)
                or set(collection) != {"references_sha256", "inputs_sha256", "reader_policy"}):
            raise ValueError("invalid collector evidence")
        results["collection"] = {"references_sha256": hex_digest(collection["references_sha256"]),
                                 "inputs_sha256": hex_digest(collection["inputs_sha256"]),
                                 "reader_policy": checked_reader_policy(collection["reader_policy"])}
    return results


def checked_pairs(summary):
    """Revalidate both phases of every saved pair before trusting any aggregate."""
    outcomes = summary.get("pairs") if isinstance(summary, dict) else None
    if not isinstance(outcomes, dict) or set(outcomes) != {str(i) for i in range(1, 93)}:
        raise ValueError("missing or unexpected saved query pair")
    checked = pair_summary(((int(key), row) for key, row in outcomes.items()),
                           summary.get("reader_binary_sha256"), summary.get("collection"))
    verified, counts = summary.get("verified_pairs"), summary.get("counts")
    if (not isinstance(verified, list) or [natural(i) for i in verified] != checked["verified_pairs"]
            or not isinstance(counts, dict) or {k: natural(v) for k, v in counts.items()} != dict(checked["counts"])):
        raise ValueError("saved query aggregates disagree with the pair results")
    return checked


def compare(run, baseline, protocol_only):
    """Keep differing deployment policies visible. Do not rank incompatible runs."""
    for item in (run, baseline):
        hex_digest(item.get("pinned_ordered_digest"))
        policy = item.get("policy")
        if not isinstance(policy, dict) or policy.get("row_order") != row_order_policy(item["arm"]):
            raise ValueError("repeat admission with the sender's row order policy")
        delivery = item["delivery"]
        batches = natural(delivery["submitted_batches"])
        probe = None
        if item["read_interval_ms"] is not None or "reads" in delivery:
            probe = read_summary(delivery.get("reads"), batches, delivery["through_last_ack_ns"])
            if natural(item["read_interval_ms"]) != probe["interval_ms"]:
                raise ValueError("saved probe interval differs")
        if item["arm"] in PROTOCOL:
            payload = delivery.get("payload_wire")
            check_payload_counts(item["arm"], payload, batches, natural(item["rows"]))
            controls = delivery.get("wire_controls")
            if (not isinstance(controls, dict) or {k: natural(v) for k, v in controls.items()}
                    != control_counts(item["arm"], batches, payload, probe)):
                raise ValueError("repeat admission with reconciled sender controls and probe traffic")
            if "wire_capture" in delivery or "sender_client" in item["policy"]:
                capture_totals(delivery.get("wire_capture"), controls, payload["attempts"])
    if (baseline["typed_readback"] is not True or baseline["ready_for_query_checks"] is not True
            or baseline["run"] == run["run"] or baseline["scope_sha256"] == run["scope_sha256"]
            or any(baseline[key] != run[key] for key in (
                "manifest_sha256", "source_id", "pinned_ordered_digest", "rows", "query_sha256",
                "resources", "read_interval_ms"))
            or readback_limits(baseline) != readback_limits(run)):
        raise ValueError("comparison requires isolated runs with identical inputs and resources")
    prior, current = baseline["policy"], run["policy"]
    differences = {k: [prior.get(k), current.get(k)] for k in prior.keys() | current.keys()
                   if prior.get(k) != current.get(k)}
    if prior.get("logger_registry") and prior.get("logger_registry") == current.get("logger_registry"):
        for field in ("rows_by_template", "declared_body_bytes", "raw_body_bytes"):
            values = [item["template_input"][field] for item in (baseline, run)]
            if values[0] != values[1]:
                differences[field] = values
    submissions = [item["delivery"]["submitted_batches"] for item in (baseline, run)]
    if submissions[0] != submissions[1]:
        differences["submitted_batches"] = submissions
    if protocol_only and differences:
        raise ValueError("protocol-only comparison requires matched durability, memory policy, sender order, "
                         "batching and timing")
    result = {"baseline": baseline["run"], "baseline_arm": baseline["arm"],
              "policy_differences": differences, "protocol_only": protocol_only, "stored_row_order": "unverified"}
    if "query_outcomes" in run or "query_outcomes" in baseline:
        if "query_outcomes" not in baseline or "query_outcomes" not in run:
            raise ValueError("both admissions must carry query outcomes")
        previous = checked_pairs(baseline["query_outcomes"])
        current = checked_pairs(run["query_outcomes"])
        if previous.get("reader_binary_sha256") != current.get("reader_binary_sha256"):
            raise ValueError("query reader lifecycle or binary differs")
        if previous.get("collection") != current.get("collection"):
            raise ValueError("query reader settings, plan or reference manifest differ")
        common = set(previous["verified_pairs"]) & set(current["verified_pairs"])
        for i in common:
            if previous["pairs"][str(i)]["reference_sha256"] != current["pairs"][str(i)]["reference_sha256"]:
                raise ValueError("query reference answers differ")
        result["comparable_pairs"] = sorted(common)
    return result


def check_files(witness, **paths):
    for key, path in paths.items():
        if path and digest(path) != witness[key + "_sha256"]:
            raise ValueError("evidence digest mismatch for " + key)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for item in ("corpus", "manifest", "receipt", "readback", "costs", "witness"):
        parser.add_argument(item, type=Path)
    parser.add_argument("--queries", type=Path, required=True)
    parser.add_argument("--legacy", action="store_true")
    parser.add_argument("--pairs", type=Path)
    parser.add_argument("--references", type=Path, help="original manifest for an automatic pair collection")
    parser.add_argument("--compare-to", type=Path)
    parser.add_argument("--protocol-only", action="store_true")
    args = parser.parse_args()
    if args.protocol_only and not args.compare_to:
        parser.error("--protocol-only needs a baseline admission with --compare-to")
    if args.references and not args.pairs:
        parser.error("--references requires a ledger with --pairs")
    pin, witness = read_json(args.manifest), read_json(args.witness)
    files = identify(files_in(args.corpus))
    if files != pin["files"] or source_identity(files) != pin["source_id"] or digest(args.queries) != pin["query_sha256"]:
        raise ValueError("corpus, part order, source identity or queries differ from pin")
    check_files(witness, manifest=args.manifest, receipt=args.receipt, readback=args.readback,
                costs=args.costs, pairs=args.pairs, compare_to=args.compare_to)
    receipt = legacy(args.receipt, pin) if args.legacy else read_json(args.receipt)
    if not args.legacy and receipt["arm"] == "legacy-otlp":
        raise ValueError("use the original legacy load output")
    report = check(pin, receipt, read_json(args.readback), read_json(args.costs, 16 * MIB), witness)
    if args.pairs:
        report["query_outcomes"] = pairs_file(args.pairs, report, args.references)
        report["pairs_sha256"] = witness["pairs_sha256"]
    if args.compare_to:
        report["comparison"] = compare(report, read_json(args.compare_to), args.protocol_only)
        report["comparison"]["baseline_sha256"] = witness["compare_to_sha256"]
    print(json.dumps(report, sort_keys=True, ensure_ascii=False))


if __name__ == "__main__":
    main()
