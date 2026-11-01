#!/usr/bin/env python3
#
# Copyright the Hyperledger Fabric contributors. All rights reserved.
#
# SPDX-License-Identifier: Apache-2.0
#
# Summarises the failover benchmark of integration/vlbench (VL_BENCH_FAILOVER):
# r<rep>-<config>.json files in a directory, one result each. For each
# configuration: goodput before the kill, in the 10 seconds after it and after
# that, the new leader's delay, correctness, and the mean goodput per second.
# Usage: vl_failover_analyze.py <directory>
import glob, json, os, statistics, sys

d = sys.argv[1]
runs = {}
for path in sorted(glob.glob(os.path.join(d, "r*-*.json"))):
    cfg = os.path.basename(path).split("-", 1)[1].rsplit(".", 1)[0]
    runs.setdefault(cfg, []).extend(json.load(open(path)))

def ms(vals):
    if not vals:
        return "-"
    m = statistics.mean(vals)
    s = statistics.stdev(vals) if len(vals) > 1 else 0.0
    return f"{m:.1f} ± {s:.1f}"

print("| config | runs | killed | new leader after (s) | goodput before kill (tps) | first 10 s after (tps) | after that (tps) | worst second after kill | correct |")
print("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
series = {}
for cfg, rs in sorted(runs.items()):
    before, during, after, worst, delay = [], [], [], [], []
    for r in rs:
        t = r["timeline"]
        k = int(r["killed_at_s"])
        before.append(statistics.mean(t[5:k]))  # the first seconds fill the pipeline
        during.append(statistics.mean(t[k:k + 10]))
        after.append(statistics.mean(t[k + 10:]))
        worst.append(min(t[k:k + 10]))
        if r.get("new_leader_at_s"):
            delay.append(r["new_leader_at_s"] - r["killed_at_s"])
    correct = all(r["balances_correct"] and r["sum_conserved"] for r in rs)
    killed = ", ".join(sorted({r["killed"] for r in rs}))
    print(f"| {cfg} | {len(rs)} | {killed} | {ms(delay)} | {ms(before)} | {ms(during)} | {ms(after)} | {ms(worst)} | {correct} |")
    n = min(len(r["timeline"]) for r in rs)
    series[cfg] = [statistics.mean(r["timeline"][i] for r in rs) for i in range(n)]

print()
print("Mean valid commits per second:")
for cfg, s in sorted(series.items()):
    print(f"{cfg}: " + " ".join(f"{x:.0f}" for x in s))
