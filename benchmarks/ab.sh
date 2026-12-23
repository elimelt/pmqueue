#!/usr/bin/env bash
# Compares two versions of pmqueue. See README.md.
#
#   ./ab.sh <A> <B>
#
# A and B are git revisions, or directories with a checkout, whose uncommitted
# changes then count too. Both are measured with the benchmark sources that are
# next to this script.
#
#   TRIALS=10        runs of each version and case
#   ONLY=regex       cases whose "scenario durability size threads engine"
#                    matches; ONLY=. is everything, the default is a selection
#   QUICK=           full-length runs of the cases from macro.sh, if set but empty
#   BENCH_DIR=...    directory for the queue files; its disk is what is measured
#   SYNC_DELAY_US=0  make every fsync and fdatasync take this much longer
#   BENCH_WORK=...   directory for build output and raw results
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo="$(dirname "$here")"
(( $# == 2 )) || { echo "usage: ab.sh <revision or directory> <revision or directory>" >&2; exit 1; }
trials="${TRIALS:-10}"
delay="${SYNC_DELAY_US:-0}"
QUICK="${QUICK-1}"
only="${ONLY:-^(push1|pop1|claim1|roundtrip|mt-|push64|pop64|processes|jobs).* 1024 .*pmqueue\$}"
work="${BENCH_WORK:-${TMPDIR:-/tmp}/pmqueue-bench}"
data="${BENCH_DIR:-$work/data}"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$work/target}"
source "$here/common.sh"

# ---- build ----

mkdir -p "$work" "$data"
build="$(mktemp -d "$work/ab.XXXXXX")"
run_dir="$(mktemp -d "$data/run.XXXXXX")"
worktrees=()
cleanup() {
  for tree in "${worktrees[@]}"; do
    git -C "$repo" worktree remove --force "$tree" || true
  done
  rm -rf "${build:?}" "${run_dir:?}"
}
trap cleanup EXIT

declare -A label
prepare() { # side version
  local side="$1" version="$2" tree="$build/$1"
  if [[ -d $version ]]; then
    mkdir "$tree"
    cp -r "$version/Cargo.toml" "$version/src" "$tree/"
    label[$side]="$version"
  else
    local commit
    commit="$(git -C "$repo" rev-parse --verify --quiet "$version^{commit}")" ||
      { echo "no such revision or directory: $version" >&2; exit 1; }
    git -C "$repo" worktree add --quiet --detach "$tree" "$commit"
    worktrees+=("$tree")
    label[$side]="$version ($(git -C "$repo" log -1 --format='%h %s' "$commit"))"
  fi
  mkdir -p "$tree/benchmarks"
  cp -r "$here/Cargo.toml" "$here/Cargo.lock" "$here/src" "$here/benches" "$tree/benchmarks/"
  echo "Building $side: ${label[$side]}" >&2
  # Not --locked, as the versions may have different dependencies.
  PMQUEUE_BENCH_BUILD="$side" \
    cargo build --release --quiet --manifest-path "$tree/benchmarks/Cargo.toml"
  cp "$CARGO_TARGET_DIR/release/pmqueue-bench" "$build/bench-$side"
  # Cargo decides what to build again. Make sure that it did.
  [[ "$("$build/bench-$side" versions)" == *"\"build\":\"$side\""* ]] ||
    { echo "the build of $side is stale" >&2; exit 1; }
}
prepare a "$1"
prepare b "$2"
if diff -r "$build/a/src" "$build/b/src" > /dev/null; then
  echo "Both versions have the same source, so all differences will be noise." >&2
fi
make_preload "$build"

# ---- cases ----

cases=() # the arguments of each
add() { # engine scenario durability size threads, then more arguments
  [[ "$2 $3 $4 $5 $1" =~ $only ]] || return 0
  cases+=("engine=$1 scenario=$2 durability=$3 size=$4 threads=$5 ${*:6}")
}
while read -r scenario durability size threads syncs counts; do
  [[ -z $scenario || $scenario == \#* ]] && continue
  read -ra counts <<< "$counts"
  for i in "${!matrix_engines[@]}"; do
    engine="${matrix_engines[i]}"
    [[ $engine == pmqueue* && ${counts[i]} != - ]] || continue
    ops="$(scaled "${counts[i]}" "$syncs" "$scenario")"
    add "$engine" "$scenario" "$durability" "$size" "$threads" "ops=$ops"
  done
done <<< "$matrix"
while read -r scenario durability size threads secs backlog; do
  for engine in pmqueue pmqueue-excl; do
    [[ "$scenario $engine" == processes*excl ]] && continue
    add "$engine" "$scenario" "$durability" "$size" "$threads" "secs=$secs" "backlog=$backlog"
  done
done < <(macro_cases)
(( ${#cases[@]} > 0 )) || { echo "no case matches ONLY='$only'" >&2; exit 1; }

# ---- run ----

raw="$work/ab-last.jsonl"
: > "$raw"
echo "${#cases[@]} cases, $trials trials" >&2
started=$SECONDS
for (( trial = 1; trial <= trials; trial++ )); do
  # A B, then B A, and so on, so that a machine that gets slower or faster over
  # time treats both alike.
  if (( trial % 2 )); then order=(a b); else order=(b a); fi
  for case in "${cases[@]}"; do
    read -ra args <<< "$case"
    for side in "${order[@]}"; do
      if ! line="$("${preload[@]}" "$build/bench-$side" "${args[@]}" "trial=$trial" \
        "dir=$run_dir")"; then
        echo "failed: $side $case" >&2
        exit 1
      fi
      echo "{\"side\":\"$side\",${line#\{}" >> "$raw"
      rm -f "${run_dir:?}"/bench.queue*
    done
  done
  echo "Trial $trial of $trials done after $(( SECONDS - started )) s" >&2
done

echo "A is ${label[a]}"
echo "B is ${label[b]}"
(( delay > 0 )) && echo "Every sync was made $delay µs slower."
echo
python3 "$here/compare.py" "$raw"
