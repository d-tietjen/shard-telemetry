#!/usr/bin/env bash
# Smoke-test an installed ShardTelemetry 0.2.0 binary on a disposable local store.
set -euo pipefail
umask 077

if [[ $# != 1 || ! -x $1 ]]; then
    printf '%s\n' 'Usage: bash smoke-standalone.sh /path/to/shard-telemetry-server' >&2
    exit 2
fi
server=$1
if [[ $server != */* ]]; then
    server=./$server
fi
base=${SHARD_TELEMETRY_SMOKE_PORT_BASE:-23100}
if [[ ! $base =~ ^[1-9][0-9]{3,4}$ ]] || (( base < 1024 || base > 65532 )); then
    printf '%s\n' 'SHARD_TELEMETRY_SMOKE_PORT_BASE must be in 1024..65532' >&2
    exit 2
fi
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
work=$(mktemp -d)
server_pid=

cleanup() {
    local status=$?
    trap - EXIT
    if [[ -n $server_pid ]]; then
        kill -TERM "$server_pid" 2>/dev/null || true
        wait "$server_pid" || status=1
    fi
    if (( status != 0 )) && [[ -f $work/server.log ]]; then
        tail -40 "$work/server.log" >&2
    fi
    rm -r -- "$work"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

python3 -I -B - "$base" <<'PY'
from contextlib import ExitStack
import socket
import sys

base = int(sys.argv[1])
with ExitStack() as stack:
    for port in range(base, base + 4):
        listener = stack.enter_context(socket.socket())
        listener.bind(("127.0.0.1", port))
PY

python3 -I -B "$here/fixtures.py" "$work" >"$work/inputs"
read -r marker metric trace_id span_id timestamp log_start log_end query_time <"$work/inputs"
query="http://127.0.0.1:$base"
otlp="http://127.0.0.1:$((base + 3))"
http=(curl --disable --noproxy '*' --connect-timeout 2 --max-time 60 --fail --silent --show-error)

"$server" --insecure-development-mode \
    --listen "127.0.0.1:$base" --native-listen "127.0.0.1:$((base + 1))" \
    --otlp-grpc-listen "127.0.0.1:$((base + 2))" --otlp-http-listen "127.0.0.1:$((base + 3))" \
    --shards 1 --tenant-partitions 16 --data-directory "$work/data" \
    --indexed-ack-timeout-seconds 30 --flush-timeout-seconds 20 >"$work/server.log" 2>&1 &
server_pid=$!

ready=0
for attempt in {1..60}; do
    kill -0 "$server_pid"
    if "${http[@]}" --max-time 2 "$query/ready" 2>/dev/null; then
        ready=1
        break
    fi
    sleep 1
done
(( ready == 1 ))
kill -0 "$server_pid"
"${http[@]}" "$query/loki/api/v1/status/buildinfo" |
    jq -ce 'select(.version == "0.2.0") | {version, revision}'

for signal in logs metrics traces; do
    "${http[@]}" -H 'Content-Type: application/json' \
        --data-binary "@$work/$signal.json" "$otlp/v1/$signal" >"$work/$signal.ack"
done

"${http[@]}" -G "$query/loki/api/v1/query_range" \
    --data-urlencode "query={} |= \"$marker\"" \
    --data-urlencode "start=$log_start" --data-urlencode "end=$log_end" |
    jq -ce --arg marker "$marker" --arg ns "$timestamp" '
        select(.status == "success")
        | [.data.result[].values[] | select(.[0] == $ns and .[1] == $marker)]
        | select(length == 1) | {log: .[0]}
    '
"${http[@]}" -G "$query/api/v1/query" \
    --data-urlencode "query=$metric" --data-urlencode "time=$query_time" |
    jq -ce --arg metric "$metric" '
        select(.status == "success")
        | [.data.result[] | select(.metric.__name__ == $metric and .value[1] == "42")]
        | select(length == 1) | {metric: .[0]}
    '
"${http[@]}" -H 'Accept: application/json' "$query/api/v2/traces/$trace_id" |
    jq -ce --arg trace "$trace_id" --arg span "$span_id" --arg name "$marker" '
        [.batches[].scopeSpans[].spans[]
          | select(.traceId == $trace and .spanId == $span and .name == $name)]
        | select(length == 1) | {span: .[0] | {traceId, spanId, name}}
    '
