#!/usr/bin/env python3
"""Print markdown tables from the CSVs written by run_all.sh and run_tests.sh.

usage: summarize.py [results directory]   (default: bench/results)

Cells are "median (min to max)" over the runs with status ok. No outlier is
dropped. Runs with any other status are counted in each table and listed at the
end of its section.
"""
import csv
import math
import os
import statistics
import sys

DIR = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(os.path.abspath(__file__)), "results")


def load(name):
    path = os.path.join(DIR, name + ".csv")
    if not os.path.exists(path):
        print(f"_{name}.csv not found_\n")
        return [], []
    with open(path, newline="") as f:
        lines = f.read().splitlines()
    comments = [l for l in lines if l.startswith("#")]
    return comments, list(csv.DictReader(l for l in lines if not l.startswith("#")))


def nums(rows, col):
    return [float(r[col]) for r in rows if r.get(col) not in (None, "")]


def cell(values, digits=1):
    if not values:
        return "n/a"
    show = lambda v: "never" if math.isinf(v) else f"{v:.{digits}f}"
    return f"{show(statistics.median(values))} ({show(min(values))} to {show(max(values))})"


def table(head, rows):
    print("| " + " | ".join(head) + " |")
    print("|" + "---|" * len(head))
    for r in rows:
        print("| " + " | ".join(str(c) for c in r) + " |")
    print()


def header(title, comments):
    print(f"## {title}\n")
    print("```\n" + "\n".join(comments) + "\n```\n")


def configs(rows):
    return list(dict.fromkeys(r["config"] for r in rows))


def split(rows, config):
    runs = [r for r in rows if r["config"] == config]
    return [r for r in runs if r["status"] == "ok"], runs


def failures(rows):
    bad = list(dict.fromkeys((r["config"], r["repeat"], r["status"], r["detail"].replace("|", "/"))
                             for r in rows if r["status"] != "ok"))
    if bad:
        print("**FAILED RUNS** (not in the statistics above):\n")
        table(["config", "repeat", "status", "detail"], bad)
    else:
        print("Failed runs: none.\n")


def throughput(name, title):
    comments, rows = load(name)
    if not rows:
        return
    header(title, comments)
    out = []
    for c in configs(rows):
        for op in ("all", "Get", "Put", "Append"):
            ok, runs = split([r for r in rows if r["op_type"] in (op, "")], c)
            out.append([c, op, f"{len(ok)}/{len(runs)}", cell(nums(ok, "ops_per_sec")),
                        cell(nums(ok, "p50_ms")), cell(nums(ok, "p99_ms")), cell(nums(ok, "max_ms"))])
    table(["config", "operation", "ok runs", "ops/sec", "p50 ms", "p99 ms", "max ms"], out)
    out = []
    for c in configs(rows):
        ok, _ = split([r for r in rows if r["op_type"] == "all"], c)
        if not ok:
            continue
        kept = [100 * float(r["paxos_instances_retained_server0"]) / max(1, float(r["paxos_log_probed"])) for r in ok]
        out.append([c, cell(nums(ok, "first_quarter_ops_per_sec")), cell(nums(ok, "last_quarter_ops_per_sec")),
                    cell(nums(ok, "process_cpu_s")), cell(kept, 0), cell(nums(ok, "heap_mb_end")),
                    int(sum(nums(ok, "audit_appends"))), ok[0]["shards_per_group"], ok[0]["gomaxprocs"]])
    table(["config", "ops/sec, first quarter", "ops/sec, last quarter", "process CPU s",
           "% of probed Paxos log still held", "heap MB at end", "audited appends (total)",
           "shards per group", "GOMAXPROCS"], out)
    failures(rows)


def recovery():
    comments, rows = load("recovery")
    if not rows:
        return
    header("Recovery", comments)
    gaps, back = [], []
    for c in configs(rows):
        ok, runs = split(rows, c)
        n = f"{len(ok)}/{len(runs)}"
        gaps.append([c, n] + [cell(nums(ok, k)) for k in (
            "longest_gap_before_ms", "longest_gap_first_1s_after_ms", "longest_gap_after_10s_ms",
            "longest_gap_after_ms", "kill_to_first_completion_ms", "in_flight_max_latency_ms")])
        rec = [float(r["recovery_ms"]) if r["recovered"] == "true" else math.inf for r in ok]
        ratio = [100 * float(r["group_post_ops_per_sec"]) / float(r["group_pre_ops_per_sec"]) for r in ok]
        back.append([c, n, cell(nums(ok, "group_pre_ops_per_sec")), cell(nums(ok, "group_post_ops_per_sec")),
                     cell(nums(ok, "group_last5s_ops_per_sec")), cell(ratio, 0),
                     f"{sum(not math.isinf(v) for v in rec)}/{len(ok)}", cell(rec, 0)])
    print("Longest time without a completed operation in the group that lost a server, ms:\n")
    table(["variant", "ok runs", "before the kill", "first 1 s after", "first 10 s after", "whole time after",
           "kill to first completion", "slowest op in flight at the kill"], gaps)
    print("Group throughput, ops/sec. Recovered = first time after the kill from which both the next 500 ms and "
          "the next 3 s average at least 90% of the pre-kill mean (100 ms steps):\n")
    table(["variant", "ok runs", "before", "after", "last 5 s", "after as % of before", "runs that recovered",
           "recovery ms"], back)
    failures(rows)


def loss():
    comments, rows = load("loss")
    if not rows:
        return
    header("Unreliable mode", comments)
    out = []
    for p in dict.fromkeys(r["probe"] for r in rows if r["probe"]):
        ok = [r for r in rows if r["probe"] == p and r["status"] == "ok"]
        n, bad = sum(nums(ok, "rpcs")), sum(nums(ok, "caller_saw_failure"))
        out.append([p, len(ok), int(n), cell(nums(ok, "failure_pct"), 2), f"{100 * bad / n:.2f}" if n else "n/a",
                    cell(nums(ok, "request_dropped_pct"), 2), cell(nums(ok, "reply_dropped_pct_of_all"), 2),
                    cell(nums(ok, "reply_dropped_pct_of_processed"), 2)])
    table(["RPC", "ok runs", "RPCs", "% failed per run", "% failed, pooled", "% request dropped", "% reply dropped",
           "% reply dropped, of those processed"], out)
    failures(rows)


def tests():
    # run_tests.sh writes tests.csv, or tests_<TAG>.csv when TAG is set
    names = sorted(f[:-4] for f in os.listdir(DIR) if f.startswith("tests") and f.endswith(".csv"))
    comments, rows = [], []
    for name in names:
        c, r = load(name)
        comments, rows = comments or c, rows + r
    if not rows:
        return
    header("Tests", comments)
    table(["package", "-race", "repeat", "process", "test", "status", "seconds", "data races", "detail"],
          [[r["package"], "yes" if r["race"] == "1" else "no", r["repeat"], r["process"], r["test"],
            r["status"] if r["status"] == "pass" else f"**{r['status']}**",
            r["seconds"], r["data_races_reported"], r["detail"].replace("|", "/")] for r in rows])
    bad = sum(r["status"] not in ("pass", "skip") for r in rows)
    print(f"Rows that did not pass: {bad}\n")


throughput("throughput", "Throughput and latency")
recovery()
loss()
throughput("profile_runs", "Profiled runs (C=16 reliable, profiler on)")
tests()
