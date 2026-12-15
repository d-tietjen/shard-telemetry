#!/usr/bin/env bash
set -euo pipefail
shopt -u patsub_replacement 2>/dev/null || true

if [[ -z ${SHARD_TELEMETRY_CLICKHOUSE_TOKEN:-} ]]; then
    : "${SHARD_TELEMETRY_CLICKHOUSE_TOKEN_FILE:?set SHARD_TELEMETRY_CLICKHOUSE_TOKEN or SHARD_TELEMETRY_CLICKHOUSE_TOKEN_FILE}"
    [[ -f $SHARD_TELEMETRY_CLICKHOUSE_TOKEN_FILE ]] || {
        echo "token file does not exist: $SHARD_TELEMETRY_CLICKHOUSE_TOKEN_FILE" >&2
        exit 2
    }
    SHARD_TELEMETRY_CLICKHOUSE_TOKEN=$(<"$SHARD_TELEMETRY_CLICKHOUSE_TOKEN_FILE")
fi
[[ -n $SHARD_TELEMETRY_CLICKHOUSE_TOKEN ]] || {
    echo "ShardTelemetry ClickHouse token must not be empty" >&2
    exit 2
}

CLICKHOUSE_BIN=${CLICKHOUSE_BIN:-clickhouse}
CLICKHOUSE_IMAGE=${CLICKHOUSE_IMAGE:-}
CLICKHOUSE_NETWORK=${CLICKHOUSE_NETWORK:-host}
SHARD_TELEMETRY_URL=${SHARD_TELEMETRY_URL:-http://127.0.0.1:3100/shardtelemetry/api/v1/clickhouse/scan}
SHARD_TELEMETRY_TENANT=${SHARD_TELEMETRY_TENANT:-fake}
EXPECTED_CLICKHOUSE_VERSION=${EXPECTED_CLICKHOUSE_VERSION:-26.3.17.56}
STRICT_CLICKHOUSE_VERSION=${STRICT_CLICKHOUSE_VERSION:-1}

if [[ -n $CLICKHOUSE_IMAGE ]]; then
    command -v docker >/dev/null || {
        echo "CLICKHOUSE_IMAGE requires docker" >&2
        exit 2
    }
else
    command -v "$CLICKHOUSE_BIN" >/dev/null || {
        echo "missing ClickHouse binary: $CLICKHOUSE_BIN" >&2
        exit 2
    }
fi

run_clickhouse() {
    if [[ -n $CLICKHOUSE_IMAGE ]]; then
        docker run --rm --network "$CLICKHOUSE_NETWORK" -i "$CLICKHOUSE_IMAGE" clickhouse "$@"
    else
        "$CLICKHOUSE_BIN" "$@"
    fi
}

OBSERVED_CLICKHOUSE_VERSION=$(
    run_clickhouse local --version |
        awk '{ for (field = 1; field <= NF; field++) if ($field == "version") print $(field + 1) }'
)
# Locally built ClickHouse binaries end the version sentence immediately after
# the numeric version, so the extracted field carries the final period.
OBSERVED_CLICKHOUSE_VERSION=${OBSERVED_CLICKHOUSE_VERSION%.}
if [[ $STRICT_CLICKHOUSE_VERSION -eq 1 && $OBSERVED_CLICKHOUSE_VERSION != "$EXPECTED_CLICKHOUSE_VERSION" ]]; then
    echo "ClickHouse version mismatch: expected $EXPECTED_CLICKHOUSE_VERSION, observed $OBSERVED_CLICKHOUSE_VERSION" >&2
    exit 2
fi

escape_sql() {
    local value=$1
    value=${value//\\/\\\\}
    value=${value//\'/\'\'}
    printf '%s' "$value"
}

URL_SQL=$(escape_sql "$SHARD_TELEMETRY_URL")
TOKEN_SQL=$(escape_sql "$SHARD_TELEMETRY_CLICKHOUSE_TOKEN")
TENANT_SQL=$(escape_sql "$SHARD_TELEMETRY_TENANT")
STRUCTURE="tenant String, signal String, timestamp DateTime64(9, 'UTC'), observed_timestamp Nullable(DateTime64(9, 'UTC')), partition UInt32, offset UInt64, resource_id Nullable(String), scope_id Nullable(String), trace_id Nullable(String), span_id Nullable(String), message Nullable(String), score Nullable(Float64), body_json Nullable(String), severity_number Nullable(Int32), severity_text Nullable(String), event_name Nullable(String), flags Nullable(UInt32), dropped_attributes_count Nullable(UInt32), labels Map(String, String), metadata Map(String, String), attributes Map(String, String), resource_attributes Map(String, String), scope_attributes Map(String, String), attribute_ids Map(String, String), resource_attribute_ids Map(String, String), scope_attribute_ids Map(String, String), attributes_json Nullable(String), resource_attributes_json Nullable(String), scope_attributes_json Nullable(String)"
STRUCTURE_SQL=$(escape_sql "$STRUCTURE")
ROWBINARY_SEPARATOR='?'
[[ $URL_SQL == *\?* ]] && ROWBINARY_SEPARATOR='&'
ROWBINARY_URL_SQL="${URL_SQL}${ROWBINARY_SEPARATOR}wire=rowbinary"
SOURCE="url('$ROWBINARY_URL_SQL', 'RowBinary', '$STRUCTURE_SQL', headers('Authorization' = 'Bearer $TOKEN_SQL', 'X-Scope-OrgID' = '$TENANT_SQL'))"

RESULT_DIR=$(mktemp -d "${TMPDIR:-/tmp}/shard-telemetry-clickhouse-compat.XXXXXX")
cleanup() {
    rm -rf -- "$RESULT_DIR"
}
trap cleanup EXIT INT TERM

# JSONCompactEachRow prints a space after each separator. Match entire
# quoted strings first so embedded commas and escapes remain byte-exact.
compact_json_rows() {
    sed -E 's/("([^"\\]|\\.)*"|,)[[:blank:]]*/\1/g'
}

# The Rust object-store contract consumes the same SELECTs and expected rows.
PROJECTION_CONTROL=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../tests/data/named-projections" && pwd)
sed '/^SELECT /s/;$/ FORMAT JSONCompactEachRow;/' "$PROJECTION_CONTROL/control.sql" |
    run_clickhouse local --multiquery | compact_json_rows >"$RESULT_DIR/named-projections.jsonl"
diff -u "$PROJECTION_CONTROL/expected.jsonl" "$RESULT_DIR/named-projections.jsonl"
echo "PASS named-projections"

# Drive actual insert blocks into stock tables. The bounded native fixture
# executes the same DDL, VALUES and SELECT statements against its typed inputs.
VIEW_CONTROL=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../tests/data/materialized" && pwd)
sed '/^SELECT /s/;$/ FORMAT JSONCompactEachRow;/' "$VIEW_CONTROL/control.sql" |
    run_clickhouse local --multiquery | compact_json_rows >"$RESULT_DIR/materialized.jsonl"
diff -u "$VIEW_CONTROL/expected.jsonl" "$RESULT_DIR/materialized.jsonl"

# A constraint injects a destination failure on stock ClickHouse. Assert the
# failure category separately, so a parser or startup failure cannot pass.
if run_clickhouse local --multiquery <"$VIEW_CONTROL/failure.sql" >"$RESULT_DIR/view-strict.out" 2>"$RESULT_DIR/view-strict.err"; then
    echo "expected a failed materialized view INSERT" >&2
    exit 1
fi
grep -Eq 'VIOLATED_CONSTRAINT|Constraint .*refuse_block' "$RESULT_DIR/view-strict.err" || {
    cat "$RESULT_DIR/view-strict.err" >&2
    exit 1
}
sed -e 's/materialized_views_ignore_errors=0/materialized_views_ignore_errors=1/' \
    -e '/^SELECT /s/;$/ FORMAT JSONCompactEachRow;/' "$VIEW_CONTROL/failure.sql" |
    run_clickhouse local --multiquery | compact_json_rows >"$RESULT_DIR/view-ignore.jsonl"
diff -u "$VIEW_CONTROL/failure.jsonl" "$RESULT_DIR/view-ignore.jsonl"
echo "PASS incremental-materialized-views"

# An Atomic database persists the detached definition for short ATTACH.
HISTORY_CONTROL=$(cd -- "$VIEW_CONTROL/../history" && pwd)
sed '/^SELECT /s/;$/ FORMAT JSONCompactEachRow;/' "$HISTORY_CONTROL/control.sql" |
    run_clickhouse local --multiquery | compact_json_rows >"$RESULT_DIR/history.jsonl"
diff -u "$HISTORY_CONTROL/expected.jsonl" "$RESULT_DIR/history.jsonl"
while IFS= read -r invalid; do
    if {
        sed -n '1,6p' "$HISTORY_CONTROL/control.sql"
        printf '%s\n' "$invalid"
    } | run_clickhouse local --multiquery 2>"$RESULT_DIR/history.err" |
        compact_json_rows >"$RESULT_DIR/history.out"; then
        echo "expected rejection of $invalid" >&2
        exit 1
    fi
    case "$invalid" in
        CREATE*) category="can't declare both .*TO .*POPULATE" ;;
        ALTER*) category="NO_SUCH_COLUMN_IN_TABLE|Column missing does not exist" ;;
        *) exit 1 ;;
    esac
    grep -Eq "$category" "$RESULT_DIR/history.err" || {
        cat "$RESULT_DIR/history.err" >&2
        exit 1
    }
done <"$HISTORY_CONTROL/invalid.sql"
echo "PASS historical-materialized-views"

# Consolidate the real owned tables between late and duplicate input blocks.
SUMMING_CONTROL=$(cd -- "$VIEW_CONTROL/../summing" && pwd)
sed '/^SELECT /s/;$/ FORMAT JSONCompactEachRow;/' "$SUMMING_CONTROL/control.sql" |
    run_clickhouse local --multiquery --output_format_json_quote_64bit_integers=1 |
    compact_json_rows >"$RESULT_DIR/summing.jsonl"
diff -u "$SUMMING_CONTROL/expected.jsonl" "$RESULT_DIR/summing.jsonl"
echo "PASS summing-materialized-views"

# Compare final scalars, including empty global reductions. The state bytes
# are engine-specific and never appear in the expected output.
AGGREGATING_CONTROL=$(cd -- "$VIEW_CONTROL/../aggregating" && pwd)
sed '/^SELECT /s/;$/ FORMAT JSONCompactEachRow;/' "$AGGREGATING_CONTROL/control.sql" |
    run_clickhouse local --multiquery --output_format_json_quote_64bit_integers=1 --output_format_json_quote_denormals=0 |
    compact_json_rows >"$RESULT_DIR/aggregating.jsonl"
diff -u "$AGGREGATING_CONTROL/expected.jsonl" "$RESULT_DIR/aggregating.jsonl"
sed '/^SELECT /s/;$/ FORMAT JSONCompactEachRow;/' "$AGGREGATING_CONTROL/order.sql" |
    run_clickhouse local --multiquery --output_format_json_quote_denormals=0 |
    compact_json_rows >"$RESULT_DIR/aggregate-order.jsonl"
diff -u "$AGGREGATING_CONTROL/order.jsonl" "$RESULT_DIR/aggregate-order.jsonl"
echo "PASS aggregating-materialized-views"

# A changed dimension cannot invoke a trigger. The dependent table receives
# just the selected parent inserts. Check a second-stage failure separately.
JOIN_CONTROL=$(cd -- "$VIEW_CONTROL/../joins" && pwd)
sed '/^SELECT /s/;$/ FORMAT JSONCompactEachRow;/' "$JOIN_CONTROL/control.sql" |
    run_clickhouse local --multiquery | compact_json_rows >"$RESULT_DIR/joins.jsonl"
diff -u "$JOIN_CONTROL/expected.jsonl" "$RESULT_DIR/joins.jsonl"
if run_clickhouse local --multiquery <"$JOIN_CONTROL/failure.sql" >"$RESULT_DIR/child-strict.out" 2>"$RESULT_DIR/child-strict.err"; then
    echo "expected a failed child view INSERT" >&2
    exit 1
fi
grep -Eq 'VIOLATED_CONSTRAINT|Constraint .*refuse_child' "$RESULT_DIR/child-strict.err" || {
    cat "$RESULT_DIR/child-strict.err" >&2
    exit 1
}
sed -e 's/materialized_views_ignore_errors=0/materialized_views_ignore_errors=1/' \
    -e '/^SELECT /s/;$/ FORMAT JSONCompactEachRow;/' "$JOIN_CONTROL/failure.sql" |
    run_clickhouse local --multiquery | compact_json_rows >"$RESULT_DIR/child-ignore.jsonl"
diff -u "$JOIN_CONTROL/failure.jsonl" "$RESULT_DIR/child-ignore.jsonl"
# Use the same typed scalar rows emitted by real span and metric batches.
sed '/^SELECT /s/;$/ FORMAT JSONCompactEachRow;/' "$JOIN_CONTROL/nested.sql" |
    run_clickhouse local --multiquery --output_format_json_quote_64bit_integers=1 | compact_json_rows >"$RESULT_DIR/nested.jsonl"
diff -u "$JOIN_CONTROL/nested.jsonl" "$RESULT_DIR/nested.jsonl"
echo "PASS joined-and-chained-materialized-views"

# Exercise initial and manual replacement, EMPTY, a self-read and a corrected
# source. An Atomic database permits ClickHouse to exchange whole results.
REFRESH_CONTROL=$(cd -- "$VIEW_CONTROL/../refresh" && pwd)
# ClickHouse resolves the self-read during CREATE. Give the previous result
# a table before binding the view. Keep every SELECT and the target schema.
sed -E -e 's/^CREATE MATERIALIZED VIEW toggles (REFRESH EVERY [^()]+) (.*) AS SELECT /CREATE TABLE toggles \2; CREATE MATERIALIZED VIEW refresh_toggles \1 TO toggles AS SELECT /' \
    -e 's/^(SYSTEM (WAIT|REFRESH) VIEW) toggles;$/\1 refresh_toggles;/' \
    -e '/^SELECT /s/;$/ FORMAT JSONCompactEachRow;/' "$REFRESH_CONTROL/control.sql" |
    run_clickhouse local --multiquery | compact_json_rows >"$RESULT_DIR/refresh.jsonl"
diff -u "$REFRESH_CONTROL/expected.jsonl" "$RESULT_DIR/refresh.jsonl"
echo "PASS refreshable-materialized-views"

# Equal snapshots and late rows must appear again with APPEND. Compare
# their multiplicities with a replacement view over the identical inputs.
HISTORY_REFRESH_CONTROL=$(cd -- "$VIEW_CONTROL/../refresh-history" && pwd)
sed '/^SELECT /s/;$/ FORMAT JSONCompactEachRow;/' "$HISTORY_REFRESH_CONTROL/control.sql" |
    run_clickhouse local --multiquery | compact_json_rows >"$RESULT_DIR/refresh-history.jsonl"
diff -u "$HISTORY_REFRESH_CONTROL/expected.jsonl" "$RESULT_DIR/refresh-history.jsonl"
echo "PASS refresh-history"

# Parse the pinned server's executable contract. The documentation mentions
# AFTER dependencies and altering APPEND, both rejected by this release.
CONTROL_REFRESH=$(cd -- "$VIEW_CONTROL/../refresh-controls" && pwd)
sed '/^SELECT /s/;$/ FORMAT JSONCompactEachRow;/' "$CONTROL_REFRESH/control.sql" |
    run_clickhouse local --multiquery --output_format_json_quote_64bit_integers=0 |
    compact_json_rows >"$RESULT_DIR/refresh-controls.jsonl"
diff -u "$CONTROL_REFRESH/expected.jsonl" "$RESULT_DIR/refresh-controls.jsonl"
while IFS= read -r invalid; do
    if {
        sed -n '1,11p' "$CONTROL_REFRESH/control.sql"
        printf '%s\n' "$invalid"
    } | run_clickhouse local --multiquery >"$RESULT_DIR/refresh-invalid.out" 2>"$RESULT_DIR/refresh-invalid.err"; then
        echo "expected rejection of $invalid" >&2
        exit 1
    fi
    case "$invalid" in
        CREATE*) category='DEPENDS ON is allowed only for REFRESH EVERY' ;;
        ALTER*) category='Adding or removing APPEND is not supported' ;;
        *) exit 1 ;;
    esac
    grep -Fq "$category" "$RESULT_DIR/refresh-invalid.err" || {
        cat "$RESULT_DIR/refresh-invalid.err" >&2
        exit 1
    }
done <"$CONTROL_REFRESH/invalid.sql"
echo "PASS dependent-refresh-controls"

queries=(
    "row-count|SELECT count() AS rows FROM __TABLE__"
    "group-map|SELECT labels['app'] AS app, count() AS rows FROM __TABLE__ GROUP BY app ORDER BY app"
    "aggregates|SELECT countIf(positionCaseInsensitive(message, 'error') > 0) AS errors, uniqExact(partition) AS partitions, quantileExact(lengthUTF8(message)) AS median_message FROM __TABLE__"
    "window|SELECT timestamp, partition, offset, row_number() OVER (PARTITION BY labels['app'] ORDER BY timestamp, partition, offset) AS row_number FROM __TABLE__ ORDER BY timestamp, partition, offset"
    "cte-array|WITH parsed AS (SELECT labels['app'] AS app, metadata['code'] AS code FROM __TABLE__) SELECT app, arraySort(groupArray(code)) AS codes FROM parsed GROUP BY app ORDER BY app"
    "self-join|SELECT count() AS matching_rows FROM __TABLE__ AS left_logs INNER JOIN __TABLE__ AS right_logs ON left_logs.partition = right_logs.partition AND left_logs.offset = right_logs.offset"
    "timestamp-map-filter|SELECT partition, offset, message FROM __TABLE__ WHERE timestamp >= toDateTime64(0, 9, 'UTC') AND timestamp < toDateTime64(4102444800, 9, 'UTC') AND labels['app'] = 'api' AND metadata['code'] = '500' ORDER BY partition, offset"
    "ordered-limit|SELECT timestamp, partition, offset, message FROM __TABLE__ ORDER BY timestamp DESC LIMIT 1"
    "ordered-map-limit|SELECT timestamp, partition, offset, message FROM __TABLE__ WHERE metadata['code'] = '500' ORDER BY timestamp DESC LIMIT 1"
    "ordered-residual-limit|SELECT timestamp, partition, offset, message FROM __TABLE__ WHERE positionCaseInsensitive(ifNull(message, ''), 'error') > 0 ORDER BY timestamp DESC LIMIT 1"
    "ordered-token-limit|SELECT timestamp, partition, offset, message FROM __TABLE__ WHERE hasToken(ifNull(message, ''), 'error') ORDER BY timestamp DESC LIMIT 1"
    "ordered-token-ci-limit|SELECT timestamp, partition, offset, message FROM __TABLE__ WHERE hasTokenCaseInsensitive(ifNull(message, ''), 'ERROR') ORDER BY timestamp DESC LIMIT 1"
    "mixed-residual|SELECT partition, offset FROM __TABLE__ WHERE labels['app'] = 'api' AND positionCaseInsensitive(message, 'error') > 0 ORDER BY partition, offset"
    "disjunction|SELECT partition, offset FROM __TABLE__ WHERE labels['app'] = 'api' OR metadata['code'] = '200' ORDER BY partition, offset"
    "missing-map-key|SELECT labels['missing'] AS missing, count() AS rows FROM __TABLE__ GROUP BY missing ORDER BY missing"
    "missing-map-equality|SELECT count() AS rows FROM __TABLE__ WHERE labels['missing'] = ''"
    "alias-subquery|SELECT app, count() AS rows FROM (SELECT labels['app'] AS app, offset FROM __TABLE__ WHERE timestamp >= toDateTime64(0, 9, 'UTC')) GROUP BY app ORDER BY app"
    "aggregate-combinators|SELECT countIf(metadata['code'] = '500') AS failures, uniqExactIf(offset, labels['app'] = 'api') AS api_offsets FROM __TABLE__"
)

for entry in "${queries[@]}"; do
    name=${entry%%|*}
    query=${entry#*|}
    external_query=${query//__TABLE__/$SOURCE}
    reference_query=${query//__TABLE__/reference}
    external_output=$RESULT_DIR/$name.external
    reference_output=$RESULT_DIR/$name.reference

    {
        printf '%s FORMAT JSONCompactEachRow\n' "$external_query"
    } | run_clickhouse local --multiquery >"$external_output"

    {
        printf '%s\n' "CREATE TABLE reference ($STRUCTURE) ENGINE = Memory;"
        printf '%s\n' "INSERT INTO reference SELECT * FROM $SOURCE;"
        printf '%s FORMAT JSONCompactEachRow\n' "$reference_query"
    } | run_clickhouse local --multiquery >"$reference_output"

    if ! cmp -s "$external_output" "$reference_output"; then
        echo "compatibility mismatch: $name" >&2
        diff -u "$reference_output" "$external_output" >&2 || true
        exit 1
    fi
    echo "PASS $name"
done

echo "Stock ClickHouse URL/RowBinary compatibility smoke passed with $OBSERVED_CLICKHOUSE_VERSION"
