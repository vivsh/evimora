#!/usr/bin/env bash
set -euo pipefail

output="${1:-evaluations/memory/results/recall-pg17.txt}"
version="${2:-17}"
dbharness="${DBHARNESS:-/Users/vivek/Projects/dbharness/bin/dbharness}"
namespace="evimora-recall-pg${version}"
target="postgres:${version}"
target_dir="${TMPDIR:-/tmp}/evimora-recall-target"

cleanup() {
    "$dbharness" down "$target" --namespace "$namespace" || true
}
trap cleanup EXIT

mkdir -p "$(dirname "$output")"
"$dbharness" up "$target" --namespace "$namespace"
set -a
eval "$("$dbharness" env "$target" --namespace "$namespace" --prefix MEMORY_POSTGRES)"
set +a
admin_app_url="${MEMORY_POSTGRES_ADMIN_DATABASE_URL%/*}/$MEMORY_POSTGRES_DATABASE_NAME"
psql "$admin_app_url" -v ON_ERROR_STOP=1 -c "CREATE EXTENSION IF NOT EXISTS vector"

CARGO_TARGET_DIR="$target_dir" cargo bench --offline --bench memory_recall_postgres \
    --features recall-postgres | tee "$output"
