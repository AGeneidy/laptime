#!/usr/bin/env bash
# Build laptime, run it live, then report latency and (where perf exists) hot functions.
#
#   scripts/run.sh [--stat] [seconds]        default 30
#
# Where perf exists, the run is sampled and the hottest functions are printed. With --stat
# it is counted instead (cycles, instructions, branches, branch misses).
#
# Runs on this machine. To run on another one, set REMOTE=user@host and REMOTE_DIR=folder
# in remote.env (git-ignored): the code is synced there and this same script runs there.
# `REMOTE= scripts/run.sh` forces a local run.
# `LAPTIME_BUSY_POLL=0 scripts/run.sh` makes the socket thread sleep in poll() instead of
# spinning (the default), to compare the two.
set -euo pipefail
cd "$(dirname "$0")/.."

secs=30 stat=
for arg in "$@"; do
  [[ $arg == --stat ]] && stat=--stat || secs=$arg
done
busy_poll=${LAPTIME_BUSY_POLL:-1}
[[ $secs =~ ^[0-9]+$ ]] || { echo "usage: scripts/run.sh [--stat] [seconds]" >&2; exit 2; }

# ---- remote: sync, then run this script over there --------------------------------
[[ -n ${REMOTE+set} || ! -f remote.env ]] || source remote.env
if [[ -n ${REMOTE:-} ]]; then
  : "${REMOTE_DIR:?set REMOTE_DIR in remote.env}"
  rsync -az --delete --exclude build/ --exclude 'cmake-build-*/' --exclude '.idea/' \
    --exclude '.claude/' --exclude remote.env ./ "$REMOTE:$REMOTE_DIR/"
  exec ssh "$REMOTE" "cd '$REMOTE_DIR' && REMOTE= LAPTIME_BUSY_POLL='$busy_poll' scripts/run.sh $stat $secs"
fi

# ---- local: build, Kafka, run, report ---------------------------------------------
out=build/run                       # run.log, events.log, perf.data or perf-stat.txt
mkdir -p $out && rm -f $out/perf.data $out/perf-stat.txt && : > $out/events.log
log() { echo "[$(date '+%F %T')] $*" | tee -a $out/events.log; }
die() { log "FAILED: $*"; exit 1; }

log "build"
[[ -f build/CMakeCache.txt ]] || cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build || die "build"

log "kafka: starting"
docker start kafka >/dev/null 2>&1 ||
  docker run -d --name kafka --restart unless-stopped -p 9092:9092 apache/kafka:4.3.1 >/dev/null ||
  die "kafka: cannot start (is Docker running?)"
for try in {1..30}; do              # a started container is not yet a ready broker
  docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic trades >/dev/null 2>&1 && break
  ((try < 30)) || die "kafka: not ready after a minute (docker logs kafka)"
  sleep 2
done
log "kafka: ready"

LAPTIME_BUSY_POLL=$busy_poll build/laptime > $out/run.log 2>&1 &
pid=$!
trap 'kill $pid 2>/dev/null || true' EXIT      # never leave laptime running behind us
log "laptime: started (pid $pid, busy-poll $([[ $busy_poll == 0* ]] && echo off || echo on))"
sleep 2                                        # connect and warm up
kill -0 $pid 2>/dev/null || { cat $out/run.log; die "laptime: exited at startup"; }

if ! command -v perf >/dev/null; then
  log "running ${secs}s (no perf on this machine)"
  sleep "$secs"
elif [[ -n $stat ]]; then
  log "perf: counting ${secs}s"
  perf stat -e cycles,instructions,branches,branch-misses -p $pid -o $out/perf-stat.txt \
    -- sleep "$secs" || die "perf stat"
else
  log "perf: recording ${secs}s"
  perf record -q -g -o $out/perf.data -p $pid -- sleep "$secs" || die "perf record"
fi

kill -TERM $pid                                # laptime prints its latency table on SIGTERM
wait $pid && code=0 || code=$?
log "laptime: stopped (exit $code)"

tail -n 25 $out/run.log
if [[ -s $out/perf-stat.txt ]]; then
  echo; echo "Counters for the whole process (with busy-poll on, mostly the polling loop):"
  grep -E '^ +[0-9]' $out/perf-stat.txt
fi
if [[ -s $out/perf.data ]]; then
  echo; echo "Hot functions (own time):"
  DEBUGINFOD_URLS= perf report -i $out/perf.data --stdio --no-children --no-inline -g none \
    2>/dev/null | sed -E -e 's/std::__cxx11::basic_string<char, std::char_traits<char>, std::allocator<char> >/std::string/g' \
                         -e 's/json_abi_v[0-9_]+:://g' -e 's/<.*>/<...>/' |   # C++ names: readable, not complete
    awk '!/^#/ && NF && ++n <= 15 { print (length($0) > 150 ? substr($0, 1, 147) "..." : $0) }'
fi
