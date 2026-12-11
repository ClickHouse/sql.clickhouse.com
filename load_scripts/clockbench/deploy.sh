#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ID="${PROJECT_ID:-$(gcloud config get-value project 2>/dev/null)}"
CLOCKBENCH_REF="${CLOCKBENCH_REF:-main}"
MATERIALS_DIR="$SCRIPT_DIR/.clockbench-build"
SOURCE_DIR="$(mktemp -d)"
MATERIALS_CREATED=0

cleanup() {
  rm -rf -- "$SOURCE_DIR"
  if [[ "$MATERIALS_CREATED" == "1" ]]; then
    rm -rf -- "$MATERIALS_DIR"
  fi
}
trap cleanup EXIT

if [[ -z "$PROJECT_ID" || "$PROJECT_ID" == "(unset)" ]]; then
  echo "ERROR: set PROJECT_ID or configure a default gcloud project" >&2
  exit 2
fi

if [[ -e "$MATERIALS_DIR" ]]; then
  echo "ERROR: temporary build directory already exists: $MATERIALS_DIR" >&2
  exit 2
fi

echo "Preparing ClockBench ${CLOCKBENCH_REF}..."
git clone \
  --depth 1 \
  --branch "$CLOCKBENCH_REF" \
  git@github.com:ClickHouse/ClockBench.git \
  "$SOURCE_DIR/ClockBench"

mkdir "$MATERIALS_DIR"
MATERIALS_CREATED=1
cp "$SOURCE_DIR/ClockBench/generate.py" "$MATERIALS_DIR/"
cp -R "$SOURCE_DIR/ClockBench/lib" "$MATERIALS_DIR/"
cp -R "$SOURCE_DIR/ClockBench/loadgen" "$MATERIALS_DIR/"
cp -R "$SOURCE_DIR/ClockBench/sizes" "$MATERIALS_DIR/"
git -C "$SOURCE_DIR/ClockBench" rev-parse HEAD > "$MATERIALS_DIR/REVISION"

echo "Submitting Cloud Build to project ${PROJECT_ID}..."
gcloud builds submit \
  --project="$PROJECT_ID" \
  --config="$SCRIPT_DIR/cloudbuild.yaml" \
  "$@" \
  "$SCRIPT_DIR"
