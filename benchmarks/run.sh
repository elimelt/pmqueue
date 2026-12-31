#!/usr/bin/env bash
# Runs every benchmark and writes results/<name>/. See README.md.
#
#   ./run.sh [name]
#
#   TRIALS=5         runs of each engine and scenario
#   BENCH_DIR=...    directory for the queue files; its disk is what is measured
#   SYNC_DELAY_US=0  make every fsync and fdatasync take this much longer
#   ONLY=regex       only runs whose "scenario durability size threads engine"
#                    matches, for example ONLY='^pop1 each' or ONLY=sqlite
#   BENCH_WORK=...   directory for build output
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo="$(dirname "$here")"
baseline=db0e464 # the last commit with the Java implementation

trials="${TRIALS:-5}"
delay="${SYNC_DELAY_US:-0}"
only="${ONLY:-}"
work="${BENCH_WORK:-${TMPDIR:-/tmp}/pmqueue-bench}"
data="${BENCH_DIR:-$work/data}"
name="${1:-$(date +%Y%m%d-%H%M%S)}"
results="$here/results/$name"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$work/target}"
unset JAVA_TOOL_OPTIONS JDK_JAVA_OPTIONS _JAVA_OPTIONS
java_flags=(-Xms512m -Xmx512m)

source "$here/common.sh"

# ---- build ----

if [[ -n "${JAVA_HOME:-}" ]]; then
  javac="$JAVA_HOME/bin/javac" java="$JAVA_HOME/bin/java"
else
  javac=javac java=java
fi
version="$("$javac" -version 2>&1)" || { echo "needs a JDK, 21 or later" >&2; exit 1; }
version="${version#javac }"
(( ${version%%[.-]*} >= 21 )) || { echo "needs JDK 21 or later, not $version" >&2; exit 1; }

echo "Building ..." >&2
mkdir -p "$work" "$data" "$results"
# A new directory for each run, so that nothing stale is on the class path.
build="$(mktemp -d "$work/java.XXXXXX")"
run_dir="$(mktemp -d "$data/run.XXXXXX")"
trap 'rm -rf "${build:?}" "${run_dir:?}"' EXIT
mkdir "$build/src" "$build/classes"
git -C "$repo" archive "$baseline" src/main/java | tar -x -C "$build/src"
find "$build/src" -name '*.java' -exec \
  "$javac" --release 21 -nowarn -d "$build/classes" "$here/java/PmqueueBench.java" {} +
cargo build --release --locked --quiet --manifest-path "$here/Cargo.toml"
rust="$CARGO_TARGET_DIR/release/pmqueue-bench"

make_preload "$build"

# ---- run ----

run() { # engine scenario durability size threads ops
  local args=("engine=$1" "scenario=$2" "durability=$3" "size=$4" "threads=$5" "ops=$6"
    "trial=$trial" "dir=$run_dir")
  if [[ $1 == java ]]; then
    # Repeats the scenario on throwaway queues for a second first. Longer than
    # that made no clear difference.
    local warmup=$(( $6 / 4 ))
    [[ $2 == open* ]] || warmup=$(( (warmup + 63) / 64 * 64 ))
    "${preload[@]}" "$java" "${java_flags[@]}" -cp "$build/classes" PmqueueBench \
      "${args[@]}" warmup_ops="$warmup" warmup_rounds=100 warmup_max_ms=1000
  else
    "${preload[@]}" "$rust" "${args[@]}"
  fi
}

python3 "$here/env.py" "$repo" "$data" "$java" "$rust" "$baseline" "$trials" "$delay" \
  "${java_flags[*]}" > "$results/env.json"

raw="$results/raw.jsonl"
: > "$raw"
started=$SECONDS
for (( trial = 1; trial <= trials; trial++ )); do
  while read -r scenario durability size threads syncs counts; do
    [[ -z $scenario || $scenario == \#* ]] && continue
    read -ra counts <<< "$counts"
    # All engines back to back, a different one first in each trial.
    for (( i = 0; i < ${#matrix_engines[@]}; i++ )); do
      e=$(( (i + trial - 1) % ${#matrix_engines[@]} ))
      engine="${matrix_engines[e]}" ops="${counts[e]}"
      [[ $ops == - ]] && continue
      [[ "$scenario $durability $size $threads $engine" =~ $only ]] || continue
      ops="$(scaled "$ops" "$syncs" "$scenario")"
      if ! run "$engine" "$scenario" "$durability" "$size" "$threads" "$ops" >> "$raw"; then
        echo "failed: $engine $scenario $durability $size $threads" >&2
        exit 1
      fi
      rm -f "${run_dir:?}"/bench.queue*
    done
  done <<< "$matrix"
  echo "Trial $trial of $trials done after $(( SECONDS - started )) s" >&2
done

python3 "$here/summarize.py" "$results" > "$results/summary.md"
echo "Results are in $results" >&2
