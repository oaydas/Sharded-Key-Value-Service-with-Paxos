#!/usr/bin/env python3
"""Turn `go test -json` output into CSV rows, one per test plus one per package.

usage: parse_tests.py <json file> <package> <race 0|1> <repeat> <package|alone> <exit code>
"""
import csv
import json
import re
import sys

path, package, race, repeat, mode, rc = sys.argv[1:]
state, output, everything = {}, {}, []
with open(path, errors="replace") as f:
    for line in f:
        try:
            e = json.loads(line)
        except ValueError:
            everything.append(line)  # e.g. a build error on stderr
            continue
        name = e.get("Test", "(package)")
        action = e.get("Action")
        if action == "run":
            state[name] = ("incomplete", "")
        elif action in ("pass", "fail", "skip"):
            state[name] = (action, e.get("Elapsed", ""))
        elif action in ("output", "build-output"):
            output.setdefault(name, []).append(e.get("Output", ""))
            everything.append(e.get("Output", ""))

text = "".join(everything)
timed_out = "panic: test timed out" in text or rc in ("124", "137")
running = dict(re.findall(r"^\s+(Test\w+) \(([^)]*)\)$", text, re.M)) if timed_out else {}
state.setdefault("(package)", ("incomplete", ""))

w = csv.writer(sys.stdout, lineterminator="\n")
for name, (status, secs) in state.items():
    out = "".join(output.get(name, []))
    detail = ""
    if timed_out and (name in running or status == "incomplete" or name == "(package)"):
        status, detail = "timeout", running.get(name, "")
    elif status in ("fail", "incomplete"):
        why = [l.strip() for l in out.splitlines() if re.search(r"_test\.go:\d+:|panic:|fatal|FAIL.*\[", l)]
        races = out.count("WARNING: DATA RACE")
        detail = "; ".join(why)[:300] or (f"{races} data races reported" if races else f"go test exit code {rc}")
    src = text if name == "(package)" else out
    w.writerow([package, race, repeat, mode, name, status, secs, src.count("WARNING: DATA RACE"), detail])
