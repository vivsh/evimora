#!/usr/bin/env bash
set -euo pipefail

dbharness="${DBHARNESS:-/Users/vivek/Projects/dbharness/bin/dbharness}"
target_dir="${TMPDIR:-/tmp}/evimora-eval-target"
versions=("$@")
if [[ ${#versions[@]} -eq 0 ]]; then
    versions=(16 17 18)
fi

active_target=""
active_namespace=""

cleanup() {
    if [[ -n "$active_target" && -n "$active_namespace" ]]; then
        "$dbharness" down "$active_target" --namespace "$active_namespace" || true
    fi
}
trap cleanup EXIT

for version in "${versions[@]}"; do
    active_target="postgres:${version}"
    active_namespace="evimora-eval-pg${version}"
    "$dbharness" up "$active_target" --namespace "$active_namespace"
    set -a
    eval "$("$dbharness" env "$active_target" --namespace "$active_namespace" --prefix EVIMORA_EVAL)"
    set +a
    admin_app_url="${EVIMORA_EVAL_ADMIN_DATABASE_URL%/*}/$EVIMORA_EVAL_DATABASE_NAME"
    psql "$admin_app_url" -v ON_ERROR_STOP=1 -c "CREATE EXTENSION IF NOT EXISTS vector"
    EVIMORA_EVAL_DESTRUCTIVE_FIXTURE=1 CARGO_TARGET_DIR="$target_dir" \
        cargo test --offline --test hnsw_live
    CARGO_TARGET_DIR="$target_dir" cargo test --offline --test retrieval_live -- --include-ignored
    "$dbharness" down "$active_target" --namespace "$active_namespace"
    active_target=""
    active_namespace=""
done
