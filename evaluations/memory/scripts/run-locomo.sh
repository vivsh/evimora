#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
eval_dir="$(cd "$script_dir/.." && pwd)"
input="${1:-$eval_dir/data/locomo10.json}"
output="${2:-$eval_dir/results/locomo-baseline.json}"
version="${3:-17}"
max_groups="${4:-0}"
exec "$script_dir/run-baseline.sh" locomo "$input" "$output" "$version" "$max_groups" session
