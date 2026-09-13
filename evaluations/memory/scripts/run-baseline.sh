#!/usr/bin/env bash
set -euo pipefail

dataset="${1:?dataset is required}"
input="${2:?dataset path is required}"
output="${3:?output path is required}"
version="${4:-17}"
max_groups="${5:-0}"
granularity="${6:-session}"
dbharness="${DBHARNESS:-/Users/vivek/Projects/dbharness/bin/dbharness}"
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
eval_dir="$(cd "$script_dir/.." && pwd)"
namespace="evimora-${dataset}-pg${version}"
target="postgres:${version}"
target_dir="${TMPDIR:-/tmp}/evimora-eval-target"

cleanup() {
    "$dbharness" down "$target" --namespace "$namespace" || true
}
trap cleanup EXIT

mkdir -p "$(dirname "$output")"
"$dbharness" up "$target" --namespace "$namespace"
set -a
eval "$("$dbharness" env "$target" --namespace "$namespace" --prefix EVIMORA_BASELINE)"
set +a
admin_app_url="${EVIMORA_BASELINE_ADMIN_DATABASE_URL%/*}/$EVIMORA_BASELINE_DATABASE_NAME"
psql "$admin_app_url" -v ON_ERROR_STOP=1 -c "CREATE EXTENSION IF NOT EXISTS vector"

CARGO_TARGET_DIR="$target_dir" cargo run --offline --release --manifest-path "$eval_dir/Cargo.toml" \
    --bin evimora-eval -- baseline \
    --dataset "$dataset" \
    --granularity "$granularity" \
    --input "$input" \
    --database-url "$EVIMORA_BASELINE_DATABASE_URL" \
    --output "$output" \
    --max-groups "$max_groups"
