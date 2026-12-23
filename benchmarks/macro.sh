#!/usr/bin/env bash
# Runs whole-application workloads and writes results/<name>/. See README.md.
#
#   ./macro.sh [name]
#
#   TRIALS=3         runs of each engine and scenario, 1 with QUICK=1
#   QUICK=1          short runs, to see that everything works
#   BENCH_DIR=...    directory for the queue files; its disk is what is measured
#   SYNC_DELAY_US=0  make every fsync and fdatasync take this much longer
#   ONLY=regex       only runs whose "scenario durability size threads engine"
#                    matches, for example ONLY='^jobs' or ONLY=sqlite
#   ENGINES="pmqueue sqlite"
#                    also pmqueue-excl, except for the processes
#   BENCH_WORK=...   directory for build output
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo="$(dirname "$here")"
trials="${TRIALS:-${QUICK:+1}}"
trials="${trials:-3}"
delay="${SYNC_DELAY_US:-0}"
only="${ONLY:-}"
work="${BENCH_WORK:-${TMPDIR:-/tmp}/pmqueue-bench}"
data="${BENCH_DIR:-$work/data}"
name="${1:-macro-$(date +%Y%m%d-%H%M%S)}"
results="$here/results/$name"
read -ra engines <<< "${ENGINES:-pmqueue sqlite}"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$work/target}"
source "$here/common.sh"

echo "Building ..." >&2
mkdir -p "$work" "$data" "$results"
build="$(mktemp -d "$work/macro.XXXXXX")"
run_dir="$(mktemp -d "$data/run.XXXXXX")"
trap 'rm -rf "${build:?}" "${run_dir:?}"' EXIT
cargo build --release --locked --quiet --manifest-path "$here/Cargo.toml"
# A copy, in case somebody builds while this runs.
cp "$CARGO_TARGET_DIR/release/pmqueue-bench" "$build/"
rust="$build/pmqueue-bench"
make_preload "$build"

python3 "$here/env.py" "$repo" "$data" - "$rust" - "$trials" "$delay" - > "$results/env.json"
raw="$results/raw.jsonl"
: > "$raw"
started=$SECONDS
for (( trial = 1; trial <= trials; trial++ )); do
  while read -r scenario durability size threads secs backlog; do
    # All engines back to back, a different one first in each trial.
    for (( i = 0; i < ${#engines[@]}; i++ )); do
      engine="${engines[(i + trial - 1) % ${#engines[@]}]}"
      [[ "$scenario $durability $size $threads $engine" =~ $only ]] || continue
      [[ "$scenario $engine" == processes*excl ]] && continue
      if ! "${preload[@]}" "$rust" "engine=$engine" "scenario=$scenario" \
        "durability=$durability" "size=$size" "threads=$threads" "secs=$secs" \
        "backlog=$backlog" "trial=$trial" "dir=$run_dir" >> "$raw"; then
        echo "failed: $engine $scenario $durability $size $threads" >&2
        exit 1
      fi
      rm -f "${run_dir:?}"/bench.queue*
    done
  done < <(macro_cases)
  echo "Trial $trial of $trials done after $(( SECONDS - started )) s" >&2
done

python3 "$here/macro_summary.py" "$results" > "$results/summary.md"
echo "Results are in $results" >&2
