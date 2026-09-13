#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
eval_dir="$(cd "$script_dir/.." && pwd)"
input="${1:-$eval_dir/data/beam-100k}"
output="${2:-$eval_dir/results/beam-100k-baseline.json}"
version="${3:-17}"
max_groups="${4:-0}"
exec "$script_dir/run-baseline.sh" beam "$input" "$output" "$version" "$max_groups" session
