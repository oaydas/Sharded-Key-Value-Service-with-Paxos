#!/usr/bin/env bash
# Run the tests without and with -race; one CSV row per test.
#
#   bench/run_tests.sh                               once each (REPEATS=n for more)
#   QUICK=1 FILTER='^TestBasic$' bench/run_tests.sh  smoke run into bench/build/quick-results/<time>
#
# Each "go test" gets 900 s (LIMIT). A test still running then is recorded as
# "timeout". The timeout ends the whole test process, so tests that had not
# started get a "not_reached" row and are then run alone with a limit of their
# own. The process column says which: "package" or "alone".
# PKGS, RACES and TAG select a part and give it its own CSV, so that the parts can
# run side by side: PKGS=shardmaster RACES=1 TAG=shardmaster_race bench/run_tests.sh
# LIMIT can be lowered for smoke runs only.
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$ROOT"
STAMP=$(date +%Y%m%d-%H%M%S)-$$
OUT=$ROOT/bench/results
[[ "${QUICK:-0}" != 1 ]] || OUT=$ROOT/bench/build/quick-results/$STAMP
REPEATS=${REPEATS:-1} FILTER=${FILTER:-.} LIMIT=${LIMIT:-900}
LOGS=$ROOT/bench/build/work/$STAMP-tests
CSV=$OUT/tests${TAG:+_$TAG}.csv
mkdir -p "$OUT" "$LOGS"
if [[ -e $CSV ]]; then
    echo "$CSV already exists; move old results away first" >&2
    exit 1
fi
{
    echo "# tests; -run '$FILTER'; $LIMIT s limit per go test process; $REPEATS repeat(s)"
    bench/machine_info.sh "go test -json -v -count=1 -timeout ${LIMIT}s [-race] -run '$FILTER' ./<package>"
    echo "package,race,repeat,process,test,status,seconds,data_races_reported,detail"
} > "$CSV"

run_tests() { # process kind, -run pattern, log; uses pkg, race, r and flag
    local rc=0
    timeout -k 10 $((LIMIT + 100)) go test -json -v -count=1 -timeout "${LIMIT}s" "${flag[@]}" \
        -run "$2" "./$pkg" > "$3" 2>&1 || rc=$?
    python3 bench/parse_tests.py "$3" "$pkg" "$race" "$r" "$1" "$rc" | tee -a "$CSV"
}

for ((r = 1; r <= REPEATS; r++)); do
    for race in ${RACES:-0 1}; do
        for pkg in ${PKGS:-shardmaster shardkv}; do
            flag=() alone=()
            [[ $race == 0 ]] || flag=(-race)
            log=$LOGS/$pkg-race$race-r$r.json
            echo "$(date +%T)  $pkg race=$race repeat $r"
            run_tests package "$FILTER" "$log"
            for t in $(go test -list "$FILTER" "./$pkg" | grep '^Test' || true); do
                if ! grep -q "\"Action\":\"run\".*\"Test\":\"$t\"" "$log"; then
                    echo "$pkg,$race,$r,package,$t,not_reached,,0,an earlier test ended the process" | tee -a "$CSV"
                    alone+=("$t")
                fi
            done
            for t in "${alone[@]}"; do
                run_tests alone "^$t\$" "$LOGS/$pkg-race$race-r$r-$t.json"
            done
        done
    done
done
echo "done: $CSV"
echo "logs: $LOGS"
