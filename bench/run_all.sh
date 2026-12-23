#!/usr/bin/env bash
# Every official key/value measurement: throughput, recovery, loss, CPU profile.
# Raw rows go to bench/results/*.csv. The tests are in bench/run_tests.sh.
#
#   bench/run_all.sh                 official run, 5 repeats, about 30 minutes
#   QUICK=1 bench/run_all.sh         tiny smoke run into bench/build/quick-results/<time>
#   REPEATS=7 bench/run_all.sh       more repeats
#
# Each run is its own process, so nothing leaks from one run into the next.
# A run that crashes, hangs or gives a wrong result becomes a row with a status
# other than "ok". Nothing is retried. The script deletes nothing: every
# invocation works in a new directory, bench/build/work/<time>.
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$ROOT"
STAMP=$(date +%Y%m%d-%H%M%S)-$$
if [[ "${QUICK:-0}" == 1 ]]; then
    OUT=$ROOT/bench/build/quick-results/$STAMP
    REPEATS=${REPEATS:-1} SECS=3 REC_SECS=12 KILL_AT=4 PROBES=2000 PAUSE=0
else
    OUT=$ROOT/bench/results
    REPEATS=${REPEATS:-5} SECS=20 REC_SECS=30 KILL_AT=10 PROBES=20000 PAUSE=2
fi
WORK=$ROOT/bench/build/work/$STAMP
LOGS=$WORK/logs PROF=$WORK/profiles HEAD=$WORK/headers BIN=$WORK/shardkv.test
SOCKDIR=/var/tmp/824-$(id -u)

mkdir -p "$OUT" "$LOGS" "$PROF" "$HEAD"
for f in throughput recovery recovery_timeline recovery_ops loss profile_runs; do
    if [[ -e $OUT/$f.csv ]]; then
        echo "$OUT/$f.csv already exists; move old results away first" >&2
        exit 1
    fi
done

go test -c -o "$BIN" ./shardkv
INFO=$(bench/machine_info.sh "go test -c -o ${BIN#"$ROOT"/} ./shardkv (Go default optimisation, no -race)")
BENCH_OUT=$HEAD "$BIN" -test.run '^$' -test.bench '^BenchmarkHeaders$' -test.benchtime 1x >/dev/null
count_sockets() { find "$SOCKDIR" -name 'skv-*' 2>/dev/null | wc -l; }
SOCK0=$(count_sockets)

new_csv() { # file, header name, description
    { echo "# $3"; echo "$INFO"; cat "$HEAD/$2.header"; } > "$OUT/$1.csv"
}
new_csv throughput throughput "3 groups x 3 servers, 3 shard masters, 16 shards; ${SECS}s window; $REPEATS repeats"
new_csv recovery recovery "one server of group 100 killed at ${KILL_AT}s of ${REC_SECS}s; $REPEATS repeats"
new_csv recovery_timeline recovery_timeline "completed operations per 100 ms and group"
new_csv recovery_ops recovery_ops "every completed operation; times are microseconds from the start of the window"
new_csv loss loss "unreliable mode: share of RPCs that fail, $PROBES RPCs per probe"
new_csv profile_runs throughput "the CPU-profiled C=16 runs; not part of the throughput table"

# run_one <csv> <rows name> <config> <repeat> <benchmark> <time limit s> [VAR=value ...]
run_one() {
    local csv=$1 rows=$2 config=$3 rep=$4 bench=$5 limit=$6 rc=0 dir log st detail blanks f
    shift 6
    dir=$WORK/runs/$csv-$config-r$rep
    log=$LOGS/$csv-$config-r$rep.log
    mkdir -p "$dir"
    printf '%s  %-12s %-15s repeat %s  load %s\n' "$(date +%T)" "$csv" "$config" "$rep" "$(cut -d' ' -f1 /proc/loadavg)"
    # -test.timeout does not cover benchmarks, hence timeout(1). SIGQUIT makes
    # Go dump all goroutines into the log.
    env BENCH_OUT="$dir" BENCH_REPEAT="$rep" "$@" \
        timeout -s QUIT -k 10 "$limit" \
        "$BIN" -test.run '^$' -test.bench "^$bench\$" -test.benchtime 1x \
        >"$log" 2>&1 || rc=$?

    if [[ -s $dir/$rows.rows ]]; then
        # Rows carry their own status. If the process still failed after
        # writing "ok" rows, say so.
        if [[ $rc != 0 ]]; then
            sed "s/^\([^,]*,[^,]*\),ok,,/\1,exit_$rc,see the run log,/" "$dir/$rows.rows" >> "$OUT/$csv.csv"
        else
            cat "$dir/$rows.rows" >> "$OUT/$csv.csv"
        fi
    else
        st=crash detail="exit code $rc and no result"
        if [[ $rc == 124 || $rc == 137 ]]; then
            st=timeout detail="no result within $limit s"
        fi
        blanks=$(tr -cd , < "$HEAD/$rows.header")
        echo "$config,$rep,$st,$detail${blanks:3}" >> "$OUT/$csv.csv"
    fi
    if [[ $rows == recovery ]]; then
        for f in recovery_timeline recovery_ops; do
            if [[ -s $dir/$f.rows ]]; then cat "$dir/$f.rows" >> "$OUT/$f.csv"; fi
        done
    fi
    [[ $rc == 0 ]] || echo "    FAILED (exit $rc), see $log"
    sleep "$PAUSE"
}

T_LIMIT=$((SECS + 160))
R_LIMIT=$((REC_SECS + 160))
for ((r = 1; r <= REPEATS; r++)); do
    for c in 1 4 16 64; do
        run_one throughput throughput "reliable-c$c" "$r" BenchmarkCluster $T_LIMIT \
            BENCH_CLIENTS=$c BENCH_SECS=$SECS
    done
    run_one throughput throughput unreliable-c16 "$r" BenchmarkCluster $T_LIMIT \
        BENCH_CLIENTS=16 BENCH_SECS=$SECS BENCH_UNRELIABLE=1
    for k in first other control; do
        name=kill-$k
        [[ $k != control ]] || name=control
        run_one recovery recovery "$name" "$r" BenchmarkRecovery $R_LIMIT \
            BENCH_CLIENTS=16 BENCH_SECS=$REC_SECS BENCH_KILL_AT=$KILL_AT BENCH_KILL=$k
    done
    run_one profile_runs throughput reliable-c16 "$r" BenchmarkCluster $T_LIMIT \
        BENCH_CLIENTS=16 BENCH_SECS=$SECS BENCH_CPUPROFILE="$PROF/c16-r$r.pprof"
    run_one loss loss unreliable "$r" BenchmarkLoss 120 BENCH_PROBES=$PROBES
done

# CPU profile: all repeats merged. Only the timed window was profiled.
RUNTIME='^(runtime|internal/runtime|internal/abi|gogo|aeshash|memeq|cmpbody)'
prof() { # output name, description, pprof options...
    local name=$1 desc=$2
    shift 2
    if ! compgen -G "$PROF/*.pprof" >/dev/null; then
        echo "no profile was produced" > "$OUT/$name.txt"
        return
    fi
    { echo "# $desc"; echo "# C=16 reliable, $REPEATS runs merged; the process holds the servers and the clients"
      echo "$INFO"; echo "# command: go tool pprof -top $*"
      go tool pprof -top "$@" "$BIN" "$PROF"/*.pprof 2>&1; } > "$OUT/$name.txt" ||
        echo "pprof failed" >> "$OUT/$name.txt"
}
prof cpu_profile_flat "top functions by own time" -nodecount=40
prof cpu_profile_cum "top functions by cumulative time" -cum -nodecount=60
prof cpu_profile_nonruntime_flat "own time with runtime frames folded into their callers" -nodecount=40 "-hide=$RUNTIME"
prof cpu_profile_project_cum "this project's functions only, cumulative" -cum -nodecount=40 "-show=umich.edu"

echo "unix sockets left behind by killed runs: $(($(count_sockets) - SOCK0)) (in $SOCKDIR; harmless)"
echo "done: $OUT"
echo "logs: $LOGS"
echo "tables: python3 $ROOT/bench/summarize.py $OUT"
