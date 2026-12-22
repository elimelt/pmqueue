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

[[ "$trials$delay" =~ ^[0-9]+$ ]] || { echo "TRIALS and SYNC_DELAY_US are numbers" >&2; exit 1; }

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

preload=()
if (( delay > 0 )); then
  cc -O2 -shared -fPIC -o "$build/sync_delay.so" "$here/sync_delay.c" -ldl
  preload=(env "SYNC_DELAY_US=$delay" "LD_PRELOAD=$build/sync_delay.so")
fi

# ---- what to run ----

# Operations per run, by engine; "-" where an engine can't do it. They are
# sized for about 0.2 s on a disk that syncs in 40 us, and for at most 256 MiB
# of payload. The results are rates, so the counts need not be equal.
#
# "syncs" is how many syncs an operation costs, to shrink the counts when
# SYNC_DELAY_US is set.
engines=(java pmqueue pmqueue-excl sqlite queue-file)
matrix="
# scenario  durability size  threads syncs   java  pmqueue pmqueue-excl sqlite queue-file
push1       each       64    1       1       1536  2560    2560    1536    1536
push1       each       1024  1       1       1536  2560    2560    1536    1024
push1       each       8192  1       1       1024  2048    2048    1024    768
push1       each       65536 1       1       512   512     512     512     512
pop1        each       64    1       1       1536  2560    2560    1536    2560
pop1        each       1024  1       1       1536  2560    2560    1536    2560
pop1        each       8192  1       1       1536  2560    2560    1024    2560
pop1        each       65536 1       1       1024  2048    2048    1024    2048
roundtrip   each       1024  1       2       768   1536    1536    768     384
claim1      each       1024  1       1       -     2560    2560    -       -

mt-push1    each       1024  1       1       1024  2560    2560    1536    -
mt-push1    each       1024  4       1       1024  4608    4608    2048    -
mt-push1    each       1024  16      1       1024  9216    9216    2048    -
mt-pop1     each       1024  1       1       1024  2560    2560    1536    -
mt-pop1     each       1024  4       1       1024  4608    4608    2048    -
mt-pop1     each       1024  16      1       1024  12288   12288   2048    -

push64      batch      64    1       0.016   65536 163840  163840  65536   32768
push64      batch      1024  1       0.016   32768 40960   40960   24576   32768
push64      batch      8192  1       0.016   8192  12288   12288   6144    12288
push64      batch      65536 1       0.016   2048  3072    3072    1024    3072
pop64       batch      64    1       0.016   -     163840  163840  49152   81920
pop64       batch      1024  1       0.016   -     98304   98304   24576   65536
pop64       batch      8192  1       0.016   -     24576   24576   8192    24576
pop64       batch      65536 1       0.016   -     4096    4096    4096    4096
claim64     batch      1024  1       0.016   -     65536   65536   -       -

push1       none       64    1       0       -     196608  327680  40960   229376
push1       none       1024  1       0       -     81920   98304   24576   98304
push1       none       8192  1       0       -     16384   20480   12288   20480
push1       none       65536 1       0       -     3072    3072    2560    3072
pop1        none       64    1       0       -     196608  327680  40960   196608
pop1        none       1024  1       0       -     131072  196608  24576   131072
pop1        none       8192  1       0       -     32768   32768   16384   32768
pop1        none       65536 1       0       -     4096    4096    4096    4096
push64      none       64    1       0       -     1310720 1310720 262144  1310720
push64      none       1024  1       0       -     196608  196608  98304   196608
push64      none       8192  1       0       -     24576   24576   20480   24576
push64      none       65536 1       0       -     3072    3072    3072    3072
pop64       none       64    1       0       -     1638400 1638400 327680  294912
pop64       none       1024  1       0       -     262144  262144  98304   163840
pop64       none       8192  1       0       -     32768   32768   24576   32768
pop64       none       65536 1       0       -     4096    4096    4096    4096
claim1      none       1024  1       0       -     81920   131072  -       -
claim64     none       1024  1       0       -     196608  196608  -       -

open5k      open       1024  1       2       64    512     -       1024    1024
open200k    open       1024  1       2       64    256     -       1024    1024
"

# With a slower sync, as many operations as fit into about 0.6 s, but at least
# enough for the numbers to mean something. A multiple of 64, because of the
# batches, except for opens.
scaled() { # ops syncs scenario
  awk -v ops="$1" -v syncs="$2" -v delay="$delay" -v scenario="$3" 'BEGIN {
    step = scenario ~ /^open/ ? 8 : 64
    if (delay > 0 && syncs > 0) {
      n = int(600000 / (300000 / ops + delay * syncs) / step) * step
      least = scenario ~ /^open/ ? 8 : scenario ~ /64$/ ? 512 : 128
      if (n < least) n = least
      if (n < ops) ops = n
    }
    print ops
  }'
}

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

# ---- run ----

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
    for (( i = 0; i < ${#engines[@]}; i++ )); do
      e=$(( (i + trial - 1) % ${#engines[@]} ))
      engine="${engines[e]}" ops="${counts[e]}"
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
