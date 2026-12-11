#!/usr/bin/env bash
set -euo pipefail

: "${HOST:?HOST is required (host only, without a scheme or port)}"
: "${PASS:?PASS is required}"

DB="${DB:-prometheus}"
TABLE="${TABLE:-metrics}"

if [[ ! "$HOST" =~ ^[A-Za-z0-9.-]+$ ]]; then
  echo "ERROR: HOST must contain only a hostname, without a scheme or port" >&2
  exit 2
fi

if [[ ! "$DB" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
  echo "ERROR: DB must be an unquoted ClickHouse identifier" >&2
  exit 2
fi

if [[ ! "$TABLE" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
  echo "ERROR: TABLE must be an unquoted ClickHouse identifier" >&2
  exit 2
fi

WORK_DIR="$(mktemp -d)"
trap 'rm -rf "$WORK_DIR"' EXIT
DATASET_DIR="$WORK_DIR/dataset"

echo "Generating the S dataset..."
python3 /opt/clockbench/generate.py \
  --scale S \
  --days 30 \
  --step 15 \
  --out-dir "$DATASET_DIR"

sql() {
  curl \
    --fail-with-body \
    --silent \
    --show-error \
    --connect-timeout 30 \
    --user "default:${PASS}" \
    --data-binary "$1" \
    "https://${HOST}:8443/"
}

echo "Recreating ${DB}.${TABLE}..."
sql "CREATE DATABASE IF NOT EXISTS ${DB}"
sql "DROP TABLE IF EXISTS ${DB}.${TABLE}"
sql "CREATE TABLE ${DB}.${TABLE} ENGINE = TimeSeries"

END_UNIX="$(
  python3 -c \
    "import json, sys; print(json.load(open(sys.argv[1]))['end_unix'])" \
    "$DATASET_DIR/manifest.json"
)"
SHIFT_MS=$(( ($(date -u +%s) - 300 - END_UNIX) * 1000 ))

echo "Loading ${DB}.${TABLE} with an offset of ${SHIFT_MS} ms..."
BENCH_HTTP_USER=default \
BENCH_HTTP_PASSWORD="$PASS" \
  clockbench-loadgen \
    --dataset-dir "$DATASET_DIR" \
    --write-url "https://${HOST}:8443/prometheus/api/v1/write?database=${DB}&table=${TABLE}" \
    --connections 8 \
    --time-shift-ms "$SHIFT_MS"

echo "ClockBench load complete."
