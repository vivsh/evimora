#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
eval_dir="$(cd "$script_dir/.." && pwd)"
results="${1:-$eval_dir/results}"
version="${2:-17}"

"$script_dir/run-locomo.sh" "$eval_dir/data/locomo10.json" "$results/locomo-baseline.json" "$version"
"$script_dir/run-longmemeval.sh" "$eval_dir/data/longmemeval_s_cleaned.json" "$results/longmemeval-baseline.json" "$version"
"$script_dir/run-beam.sh" "$eval_dir/data/beam-100k" "$results/beam-100k-baseline.json" "$version"
"$script_dir/run-hnsw.sh" "$results/hnsw-pg${version}.json" "$version"
"$script_dir/run-recall.sh" "$results/recall-pg${version}.txt" "$version"
