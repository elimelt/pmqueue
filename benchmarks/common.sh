# Shared by run.sh, macro.sh and ab.sh. Sourced, not run. Expects $delay, the
# extra microseconds for each sync.

[[ "$trials$delay" =~ ^[0-9]+$ ]] || { echo "TRIALS and SYNC_DELAY_US are numbers" >&2; exit 1; }

# Sets `preload`, which goes in front of a command to slow its syncs down.
make_preload() { # directory
  preload=()
  if (( delay > 0 )); then
    cc -O2 -shared -fPIC -o "$1/sync_delay.so" "$here/sync_delay.c" -ldl
    preload=(env "SYNC_DELAY_US=$delay" "LD_PRELOAD=$1/sync_delay.so")
  fi
}

# ---- cases for run.sh ----

# Operations per run, by engine; "-" where an engine can't do it. They are
# sized for about 0.2 s on a disk that syncs in 40 us, and for at most 256 MiB
# of payload. The results are rates, so the counts need not be equal.
#
# "syncs" is how many syncs an operation costs, to shrink the counts when
# SYNC_DELAY_US is set.
matrix_engines=(java pmqueue pmqueue-excl sqlite queue-file)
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

mt-push1    none       1024  1       0       -     81920   98304   24576   -
mt-push1    none       1024  4       0       -     81920   81920   24576   -
mt-push1    none       1024  16      0       -     81920   81920   24576   -
mt-pop1     none       1024  1       0       -     131072  196608  24576   -
mt-pop1     none       1024  4       0       -     131072  131072  24576   -
mt-pop1     none       1024  16      0       -     131072  131072  24576   -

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

# ---- cases for macro.sh ----

# Prints "scenario durability size threads secs backlog" for each. A number after
# "@" is a rate per second. Size 0 means mixed sizes. QUICK=1 makes them shorter.
macro_cases() {
  local short=1 paced=2 long=20 backlog=100000
  if [[ -n ${QUICK:-} ]]; then
    short=0.5 paced=0.7 long=3 backlog=20000
  fi
  # Two rates that SQLite can keep up with, and one that it can't.
  local across=500 jobs=(200 400 3000)
  if (( delay >= 200 )); then
    across=100 jobs=(50 100 1000)
  fi
  cat <<END
processes          each 1024 1 $short 0
processes          each 1024 4 $short 0
processes@$across  each 1024 1 $paced 0
processes@$across  each 1024 4 $paced 0
jobs@${jobs[0]}    each 1024 8 $paced 0
jobs@${jobs[1]}    each 1024 8 $paced 0
jobs@${jobs[2]}    each 1024 8 $short 0
kill               each 1024 4 $paced $(( backlog / 2 ))
sustained          each 0    4 $long  $backlog
sustained          none 0    4 $long  $backlog
END
}
