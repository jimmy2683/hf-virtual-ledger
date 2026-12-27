#!/usr/bin/env python3
#
# Copyright the Hyperledger Fabric contributors. All rights reserved.
#
# SPDX-License-Identifier: Apache-2.0
#
# Summarises the two-machine runs of scripts/vl_clients_remote.sh.
#
#   vl_two_machine_analyze.py <results-dir> [--csv-dir DIR]
#
# Reads <dir>/<system>-r<rep>/w<k>-hot<h>-c<c>-summary.json (vlload merge) and -verify.json
# (vlload verify), and writes <dir>/summary.md, <csv-dir>/two_machine.csv and
# <csv-dir>/headline-2m.tex (\hlTwo... macros). Every number is the mean and sample standard
# deviation over the repetitions of a cell; a repetition whose verification failed is listed as
# FAILED and left out of that cell's means (the other repetitions still count). A worker that fails
# writes no summary, so a missing workload shows as a smaller n, not as a failure.
import glob
import json
import os
import re
import statistics
import sys
from collections import defaultdict

if len(sys.argv) < 2:
    sys.exit("usage: vl_two_machine_analyze.py <results-dir> [--csv-dir DIR]")
root = sys.argv[1]
csv_dir = sys.argv[sys.argv.index("--csv-dir") + 1] if "--csv-dir" in sys.argv else root
os.makedirs(csv_dir, exist_ok=True)

RUN = re.compile(r"^(vanilla|vl)-r(\d+)$")
WL = re.compile(r"^w(\d+)-hot(\d+)-c(\d+)-summary\.json$")
cells = defaultdict(list)  # (system, hot, clients) -> [summary + verify]
failed = []
for d in sorted(glob.glob(os.path.join(root, "*-r*"))):
    m = RUN.match(os.path.basename(d))
    if not m or not os.path.isdir(d):
        continue
    system, rep = m[1], int(m[2])
    for f in sorted(os.listdir(d)):
        w = WL.match(f)
        if not w:
            continue
        s = json.load(open(os.path.join(d, f)))
        vpath = os.path.join(d, f.replace("-summary.json", "-verify.json"))
        try:
            v = json.load(open(vpath))
        except (OSError, ValueError):
            v = {"ok": False}
        s["_verify"], s["_rep"], s["_run"] = v, rep, os.path.basename(d)
        if not v.get("ok"):
            failed.append(f"{os.path.basename(d)}/{f}")
        cells[(system, int(w[2]), int(w[3]))].append(s)


def ms(xs):
    xs = [x for x in xs if x is not None]
    if not xs:
        return None, None, 0
    return statistics.fmean(xs), (statistics.stdev(xs) if len(xs) > 1 else None), len(xs)


def fmt(m, sd=None, n=None, d=1):
    if m is None:
        return "–"
    s = f"{m:.{d}f}"
    if sd is not None:
        s += f" ± {sd:.{d}f}"
    if n is not None:
        s += f" [{n}]"
    return s


ok = lambda rs: [r for r in rs if r["_verify"].get("ok")]
metrics = {
    "goodput": lambda r: r["goodputPerSecond"],
    "abort": lambda r: r["abortRate"],
    "apc": lambda r: r["attemptsPerCommit"] or None,
    "fair": lambda r: r["fairness"],
    "op50": lambda r: (r.get("opMs") or {}).get("p50"),
    "op99": lambda r: (r.get("opMs") or {}).get("p99"),
    # with the transfers that gave up or were unfinished at the end of the window
    "op99all": lambda r: (r.get("opMsAll") or {}).get("p99"),
    "end50": lambda r: (r.get("endorseMs") or {}).get("p50"),
}
workloads = sorted({(h, c) for (_, h, c) in cells}, key=lambda k: (k[1], -k[0]))
out = [f"# Two-machine runs: {root}", "",
       "Network on vedan (orderer, 4 peers), clients on the laptop (vlload, one worker per organisation), every "
       "connection through SSH forward tunnels. Mean ± sample standard deviation over repetitions [n]; only runs "
       "whose verification passed on every peer are counted.", "",
       "| hot | clients | stock goodput | vl goodput | vl/stock | stock aborts | vl aborts | stock attempts/commit | "
       "vl attempts/commit | stock fairness | vl fairness | stock p50 / p99 (ms) | vl p50 / p99 (ms) | stock endorse p50 (ms) | vl endorse p50 (ms) |",
       "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
rows, macros = [], {}
for hot, clients in workloads:
    st, vl = ok(cells.get(("vanilla", hot, clients), [])), ok(cells.get(("vl", hot, clients), []))
    g = {k: (ms([f(r) for r in st]), ms([f(r) for r in vl])) for k, f in metrics.items()}
    ratio = g["goodput"][1][0] / g["goodput"][0][0] if g["goodput"][0][0] and g["goodput"][1][0] else None
    out.append(f"| {hot} | {clients} | {fmt(*g['goodput'][0])} | {fmt(*g['goodput'][1])} | {fmt(ratio, d=2)} | "
               f"{fmt(*g['abort'][0][:2], d=2)} | {fmt(*g['abort'][1][:2], d=2)} | {fmt(*g['apc'][0][:2], d=2)} | {fmt(*g['apc'][1][:2], d=2)} | "
               f"{fmt(*g['fair'][0][:2], d=2)} | {fmt(*g['fair'][1][:2], d=2)} | {fmt(g['op50'][0][0], d=0)} / {fmt(g['op99'][0][0], d=0)} | "
               f"{fmt(g['op50'][1][0], d=0)} / {fmt(g['op99'][1][0], d=0)} | {fmt(g['end50'][0][0])} | {fmt(g['end50'][1][0])} |")
    rows.append([hot, clients, g["goodput"][0][0], g["goodput"][0][1], g["goodput"][1][0], g["goodput"][1][1], ratio,
                 g["abort"][0][0], g["abort"][1][0], g["fair"][0][0], g["fair"][1][0], g["op99"][0][0], g["op99"][1][0],
                 g["end50"][0][0], g["end50"][1][0], g["goodput"][0][2], g["goodput"][1][2]])
    tag = {(4096, 64): "Spread", (128, 64): "OneTwoEight", (16, 64): "Sixteen", (2, 64): "Two",
           (4096, 256): "Cap", (2, 256): "Storm"}.get((hot, clients))
    if tag:
        macros[f"hlTwo{tag}Stock"] = fmt(g["goodput"][0][0])
        macros[f"hlTwo{tag}VL"] = fmt(g["goodput"][1][0])
        macros[f"hlTwo{tag}Ratio"] = fmt(ratio, d=2 if tag in ("Spread", "Cap") else 1)
        macros[f"hlTwo{tag}PnnAllStock"] = fmt(g["op99all"][0][0] / 1000 if g["op99all"][0][0] else None)
        macros[f"hlTwo{tag}PnnAllVL"] = fmt(g["op99all"][1][0] / 1000 if g["op99all"][1][0] else None)
with open(os.path.join(csv_dir, "two_machine.csv"), "w") as f:
    f.write("hot,clients,stock,stock_sd,vl,vl_sd,ratio,stock_abort,vl_abort,stock_fair,vl_fair,stock_p99_ms,vl_p99_ms,"
            "stock_endorse_p50_ms,vl_endorse_p50_ms,stock_n,vl_n\n")
    for r in rows:
        f.write(",".join("" if v is None else (f"{v:.4f}" if isinstance(v, float) else str(v)) for v in r) + "\n")
# the 64-client rows, for a chart beside experiment 6's exp6_hot64.csv
with open(os.path.join(csv_dir, "two_machine_hot64.csv"), "w") as f:
    f.write("hot,stock,vl,ratio\n")
    for r in rows:
        if r[1] == 64:
            f.write(",".join("" if v is None else (f"{v:.4f}" if isinstance(v, float) else str(v)) for v in (r[0], r[2], r[4], r[6])) + "\n")
total = sum(len(v) for v in cells.values())
macros["hlTwoRuns"] = str(total)
macros["hlTwoFailed"] = str(len(failed))
macros["hlTwoReps"] = str(max((len(v) for v in cells.values()), default=0))
with open(os.path.join(csv_dir, "headline-2m.tex"), "w") as f:
    f.write("% written by hf/scripts/vl_two_machine_analyze.py; do not edit\n")
    for k, v in macros.items():
        f.write(f"\\providecommand{{\\{k}}}{{}}\\renewcommand{{\\{k}}}{{{v.replace('–', '?')}}}\n")
out += ["", f"Verification: {total - len(failed)} of {total} workload runs passed on every peer "
        "(identical balances, money conserved, every account equal to the committed transfers)."]
out += [f"- FAILED: {x}" for x in failed]
open(os.path.join(root, "summary.md"), "w").write("\n".join(out) + "\n")
print("\n".join(out))
