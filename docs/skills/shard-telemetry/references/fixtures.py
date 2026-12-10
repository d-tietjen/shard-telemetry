"""Generate one timestamped OTLP JSON export per signal for a local smoke run."""

import json
from pathlib import Path
import secrets
import sys
import time

work = Path(sys.argv[1])
second = int(time.time())
timestamp = second * 1_000_000_000
suffix = secrets.token_hex(6)
marker = f"shard-telemetry-smoke-{suffix}"
metric = f"shard_telemetry_smoke_{suffix}"
trace_id = secrets.token_hex(16)
span_id = secrets.token_hex(8)
resource = {"attributes": [{
    "key": "service.name", "value": {"stringValue": "shard-telemetry-smoke"}
}]}


def export(signal, group, field, record):
    """Wrap one record in its OTLP resource and scope message."""
    payload = {f"resource{group}": [{
        "resource": resource,
        f"scope{group}": [{field: [record]}],
    }]}
    (work / f"{signal}.json").write_text(json.dumps(payload) + "\n")


export("logs", "Logs", "logRecords", {
    "timeUnixNano": str(timestamp),
    "body": {"stringValue": marker},
    "traceId": trace_id,
    "spanId": span_id,
})
export("metrics", "Metrics", "metrics", {
    "name": metric,
    "gauge": {"dataPoints": [{"timeUnixNano": str(timestamp), "asDouble": 42}]},
})
export("traces", "Spans", "spans", {
    "traceId": trace_id,
    "spanId": span_id,
    "name": marker,
    "kind": 1,
    "startTimeUnixNano": str(timestamp),
    "endTimeUnixNano": str(timestamp + 1_000_000),
})

print(marker, metric, trace_id, span_id, timestamp, timestamp - 1, timestamp + 1, second + 1)
