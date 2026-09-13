#!/usr/bin/env bash
set -euo pipefail

output="${1:-evaluations/memory/results/hnsw-pg17.json}"
version="${2:-17}"
dbharness="${DBHARNESS:-/Users/vivek/Projects/dbharness/bin/dbharness}"
namespace="evimora-hnsw-pg${version}"
target="postgres:${version}"
target_dir="${TMPDIR:-/tmp}/evimora-eval-target"

cleanup() {
    "$dbharness" down "$target" --namespace "$namespace" || true
}
trap cleanup EXIT

mkdir -p "$(dirname "$output")"
"$dbharness" up "$target" --namespace "$namespace"
set -a
eval "$("$dbharness" env "$target" --namespace "$namespace" --prefix EVIMORA_EVAL)"
set +a
admin_app_url="${EVIMORA_EVAL_ADMIN_DATABASE_URL%/*}/$EVIMORA_EVAL_DATABASE_NAME"
psql "$admin_app_url" -v ON_ERROR_STOP=1 -c "CREATE EXTENSION IF NOT EXISTS vector"
export EVIMORA_EVAL_DESTRUCTIVE_FIXTURE=1
export EVIMORA_EVAL_OUTPUT="$output"

CARGO_TARGET_DIR="$target_dir" cargo test --offline --release \
    --manifest-path evaluations/memory/Cargo.toml --test hnsw_live \
    -- --exact compares_forced_exact_and_hnsw_paths
