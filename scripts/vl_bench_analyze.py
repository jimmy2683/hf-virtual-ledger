#!/usr/bin/env python3
#
# Copyright the Hyperledger Fabric contributors. All rights reserved.
#
# SPDX-License-Identifier: Apache-2.0
#
# Aggregates the JSON results of integration/vlbench in a directory of
# r<rep>-<config>.json files: mean and standard deviation per configuration and
# workload, and goodput ratios. Usage: vl_bench_analyze.py <directory>
import glob, json, os, statistics, sys

d = sys.argv[1]
rows = {}
problems = []
for path in sorted(glob.glob(os.path.join(d, "r*-*.json"))):
    cfg = os.path.basename(path).split("-", 1)[1].rsplit(".", 1)[0]
    for r in json.load(open(path)):
        w = (r["workload"]["hot"], r["workload"]["clients"]) + ((r["workload"]["rate"],) if r["workload"].get("rate") else ())
        rows.setdefault((cfg, w), []).append(r)
        if not (r["balances_correct"] and r["sum_conserved"] and r["commit_hashes_equal"]):
            problems.append((path, w))

def ms(vals):
    if not vals:
        return "-"
    m = statistics.mean(vals)
    s = statistics.stdev(vals) if len(vals) > 1 else 0.0
    return f"{m:.1f} ± {s:.1f}" if m < 100 else f"{m:.0f} ± {s:.0f}"

order = ["upstream", "branch-vanilla", "branch-vl"]
present = {c for (c, _) in rows}
cfgs = [c for c in order if c in present] + sorted(present - set(order))
workloads = sorted({w for (_, w) in rows}, key=lambda w: (-w[0], w[1]))
print(f"runs per cell: {sorted({len(v) for v in rows.values()})}")
print(f"correctness failures: {problems or 'none'}")
checked = sum(r['accounts_checked'] for v in rows.values() for r in v)
print(f"accounts checked on both peers (all runs): {checked}")
header = "| hot | clients | config | goodput (tps) | abort rate | op p50 (ms) | op p99 (ms) | tx p50 (ms) | endorse p50 (ms) | fairness |"
print(header)
print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
for w in workloads:
    for c in cfgs:
        v = rows.get((c, w))
        if not v:
            continue
        f = lambda key, sub=None: [ (r[key][sub] if sub else r[key]) for r in v]
        print(f"| {w[0]} | {w[1]} | {c} | {ms(f('goodput_tps'))} | {ms([x*100 for x in f('abort_rate')])}% | "
              f"{ms(f('op_latency','p50_ms'))} | {ms(f('op_latency','p99_ms'))} | {ms(f('tx_latency','p50_ms'))} | "
              f"{ms(f('endorse_latency','p50_ms'))} | {ms(f('fairness'))} |")
# goodput of every other configuration relative to the branch with the Virtual Ledger off
base = "branch-vanilla" if "branch-vanilla" in present else cfgs[0]
others = [c for c in cfgs if c != base]
print()
print("| hot | clients | " + " | ".join(f"{c} / {base} goodput" for c in others) + " |")
print("| --- | --- | " + " | ".join("---" for _ in others) + " |")
for w in workloads:
    g = {c: statistics.mean([r["goodput_tps"] for r in rows[(c, w)]]) for c in cfgs if (c, w) in rows}
    if base in g:
        print(f"| {w[0]} | {w[1]} | " + " | ".join(f"{g[c]/g[base]:.2f}×" if c in g else "-" for c in others) + " |")
