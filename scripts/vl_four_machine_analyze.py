#!/usr/bin/env python3
#
# Copyright the Hyperledger Fabric contributors. All rights reserved.
#
# SPDX-License-Identifier: Apache-2.0
#
"""Summarises the four-machine campaign (scripts/vl_four_machine_campaign.py).

  python3 vl_four_machine_analyze.py <results dir> [<output dir>]

Every number comes from the result files: per point, the mean and standard deviation
over the repetitions; against stock Fabric, the geometric mean of the per-repetition ratios with a 95%
interval (repetition r of every system uses the same transaction
seed) and Welch's t-test on the raw values. Writes summary.md, one CSV per experiment
and the graphs.
"""
import csv
import glob
import json
import math
import os
import re
import statistics
import sys
from collections import defaultdict

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from scipy import stats  # noqa: E402

RES = sys.argv[1]
OUT = sys.argv[2] if len(sys.argv) > 2 else os.path.join(RES, "analysis")
os.makedirs(OUT, exist_ok=True)

EXP = re.compile(r"^e(\d+)-(vanilla|vl|vl-raft)-c(\d+)-r(\d+)\.json$")
BENCH = re.compile(r"^e(\d+)-(vanilla|vl|vl-leased|vl-raft)-r(\d+)\.json$")

COLORS = {"Stock Fabric": "#52514e", "VL-1": "#2a78d6", "VL-3": "#eb6834", "VL-3 Raft": "#1baf7a",
          "VL-5": "#eda100", "VL-7": "#e87ba4", "VL-9": "#6250d6",
          "Stock": "#52514e", "Fixed sequencer": "#2a78d6", "Lease (elected)": "#eb6834", "Raft": "#1baf7a"}
MARKERS = {"Stock Fabric": "s", "VL-1": "o", "VL-3": "^", "VL-3 Raft": "D", "Stock": "s",
           "Fixed sequencer": "o", "Lease (elected)": "^", "Raft": "D"}


def label(system, cluster):
    if system == "vanilla":
        return "Stock Fabric"
    if system == "vl-raft":
        return f"VL-{cluster} Raft"
    return f"VL-{cluster}"


BENCH_LABEL = {"vanilla": "Stock", "vl": "Fixed sequencer", "vl-leased": "Lease (elected)", "vl-raft": "Raft"}


def mean_sd(xs):
    xs = [x for x in xs if x is not None and not math.isnan(x)]
    if not xs:
        return float("nan"), float("nan"), 0
    m = sum(xs) / len(xs)
    sd = math.sqrt(sum((x - m) ** 2 for x in xs) / (len(xs) - 1)) if len(xs) > 1 else 0.0
    return m, sd, len(xs)


def ratio_ci(pairs):
    """geometric mean of the per-repetition ratios a/b, with a 95% t-interval on their
    logarithms (so the interval stays positive, as a ratio must)"""
    rs = [a / b for a, b in pairs if a > 0 and b > 0]
    if len(rs) < 2:
        return (rs[0] if rs else float("nan")), float("nan"), float("nan")
    m, sd, n = mean_sd([math.log(r) for r in rs])
    h = stats.t.ppf(0.975, n - 1) * sd / math.sqrt(n)
    return math.exp(m), math.exp(m - h), math.exp(m + h)


def welch(a, b):
    if len(a) < 2 or len(b) < 2:
        return float("nan")
    return stats.ttest_ind(a, b, equal_var=False).pvalue


def fp(p):
    return "–" if p is None or math.isnan(p) else ("< 0.0001" if p < 0.0001 else f"{p:.4f}")


def f(x, d=1):
    return "–" if x is None or (isinstance(x, float) and math.isnan(x)) else f"{x:.{d}f}"


# --- load -------------------------------------------------------------------------------
exp = defaultdict(lambda: defaultdict(lambda: defaultdict(dict)))  # e -> label -> x-key -> rep -> point
bench = defaultdict(lambda: defaultdict(lambda: defaultdict(dict)))  # e -> label -> workload -> rep -> record
fail = defaultdict(lambda: defaultdict(dict))  # e -> label -> rep -> record
checks = [0, 0]
failed_runs = sorted(os.path.basename(p) for p in glob.glob(os.path.join(RES, "*.failed.json")))

X = {1: "txs", 5: "txs", 11: "txs", 12: "txs", 14: "txs", 2: "dependency_pct", 3: "threads", 4: "cluster", 9: "txs", 10: "hot"}

for path in sorted(glob.glob(os.path.join(RES, "*.json"))):
    name = os.path.basename(path)
    if name.endswith(".failed.json"):
        continue
    m = EXP.match(name)
    if m:
        e, system, cluster, rep = int(m[1]), m[2], int(m[3]), int(m[4])
        for p in json.load(open(path)):
            checks[1] += 1
            checks[0] += bool(p["balances_correct"] and p["sum_conserved"] and p["commit_hashes_equal"])
            x = cluster if e == 4 else p["point"][X[e]]
            lab = "Stock Fabric" if (e == 4 and system == "vanilla") else label(system, cluster)
            exp[e][lab][x if e != 4 else (0 if system == "vanilla" else cluster)][rep] = p
        continue
    m = BENCH.match(name)
    if m:
        e, mode, rep = int(m[1]), m[2], int(m[3])
        for r in json.load(open(path)):
            checks[1] += 1
            checks[0] += bool(r["balances_correct"] and r["sum_conserved"] and r["commit_hashes_equal"])
            if e in (7, 16):
                fail[e][BENCH_LABEL[mode]][rep] = r
            else:
                w = r["workload"]
                key = (w["hot"], w["clients"]) + ((w["rate"],) if w.get("rate") else ())
                bench[e][BENCH_LABEL[mode]][key][rep] = r

# experiments 14-16 compare the Raft mode against experiments 1, 6 and 7 of the same repetitions
for lab in ("Stock Fabric", "VL-3"):
    if 14 in exp and lab in exp.get(1, {}):
        exp[14].setdefault(lab, exp[1][lab])
for lab in ("Stock", "Fixed sequencer", "Lease (elected)"):
    if 15 in bench and lab in bench.get(6, {}):
        bench[15].setdefault(lab, bench[6][lab])
for lab in ("Stock", "Lease (elected)"):
    if 16 in fail and lab in fail.get(7, {}):
        fail[16].setdefault(lab, fail[7][lab])

md = []
md.append("# Four-machine campaign: results\n")
md.append(f"Result files: `{RES}`. Every number below is computed from them by "
          "`scripts/vl_four_machine_analyze.py`.\n")
md.append(f"**Correctness:** {checks[0]} of {checks[1]} measured points passed every check "
          "(balances on every peer, money conserved, equal commit hashes on every peer).\n")
if failed_runs:
    md.append(f"**Runs that failed** (kept as `.failed.json`, not in the numbers): {', '.join(failed_runs)}\n")

TITLES = {
    1: ("Experiment 1: transactions (dependency 40%, 32 threads, retries on)", "Transactions"),
    2: ("Experiment 2: dependency (1000 transactions, 32 threads)", "Dependent transactions (%)"),
    3: ("Experiment 3: client threads (1000 transactions, dependency 40%)", "Client threads"),
    4: ("Experiment 4: sequencer cluster size (10 peers; 0 = stock Fabric)", "Sequencer candidates"),
    5: ("Experiment 5: transactions, no client retries", "Transactions"),
    9: ("Experiment 9: Fabric's default 2 s batch timeout", "Transactions"),
    10: ("Experiment 10: hot-account set (1000 transactions, dependency 40%)", "Hot accounts"),
    11: ("Experiment 11: experiment 1 with the Gateway's re-endorsements off", "Transactions"),
    12: ("Experiment 12: experiment 5 with the Gateway's re-endorsements off", "Transactions"),
    14: ("Experiment 14: the Raft mode at experiment 1's points (stock and VL-3 from experiment 1)", "Transactions"),
}
METRICS = [  # key, label, getter, digits
    ("tput", "Throughput (tx/s)", lambda p: p["throughput_tps"], 1),
    ("commit", "Mean commit time (ms)", lambda p: p["commit_latency"]["mean_ms"], 0),
    ("p99", "p99 commit time (ms)", lambda p: p["commit_latency"]["p99_ms"], 0),
    ("resp", "Mean response time, all (ms)", lambda p: p["response_all"]["mean_ms"], 0),
    ("rej", "Rejects per transaction", lambda p: p["rejects_per_tx"], 2),
    ("aborted", "Aborted transactions", lambda p: p["aborted"], 0),
]


def plot(e, title, xlabel, key, ylabel, get, series, logx=False):
    fig, ax = plt.subplots(figsize=(7.5, 4.6), dpi=150)
    for i, (lab, pts) in enumerate(series.items()):
        xs = sorted(pts)
        ms, sds = [], []
        for x in xs:
            m, sd, _ = mean_sd([get(p) for p in pts[x].values()])
            ms.append(m)
            sds.append(sd)
        ax.errorbar(xs, ms, yerr=sds, label=lab, color=COLORS.get(lab, None), marker=MARKERS.get(lab, "o"),
                    markersize=6, linewidth=2, capsize=3, linestyle="--" if i % 2 else "-",
                    markerfacecolor="none" if i % 2 else None)
    ax.set_title(title, fontsize=10)
    ax.set_xlabel(xlabel)
    ax.set_ylabel(ylabel)
    if logx:
        ax.set_xscale("log", base=2)
    ax.grid(alpha=0.25)
    ax.set_ylim(bottom=0)
    ax.legend(fontsize=8)
    fig.tight_layout()
    out = f"e{e}-{key}.png"
    fig.savefig(os.path.join(OUT, out))
    plt.close(fig)
    return out


for e in (1, 2, 3, 4, 5, 9, 10, 11, 12, 14):
    if e not in exp:
        continue
    title, xlabel = TITLES[e]
    series = dict(sorted(exp[e].items(), key=lambda kv: (kv[0] != "Stock Fabric", kv[0])))
    md.append(f"\n## {title}\n")
    rows = []
    for lab, pts in series.items():
        for x in sorted(pts):
            reps = pts[x]
            row = [lab, x, len(reps)]
            for key, _, get, d in METRICS:
                m, sd, _ = mean_sd([get(p) for p in reps.values()])
                row += [round(m, d + 1), round(sd, d + 1)]
            rows.append(row)
    with open(os.path.join(OUT, f"e{e}.csv"), "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["system", xlabel, "reps"] + [h for k, lbl, _, _ in METRICS for h in (lbl + " mean", lbl + " sd")])
        w.writerows(rows)
    keys = ["tput", "commit", "rej"] if e not in (5, 12) else ["tput", "resp", "aborted"]
    graphs = []
    for key in keys:
        _, lbl, get, d = next(mt for mt in METRICS if mt[0] == key)
        graphs.append(plot(e, title, xlabel, key, lbl, get, series, logx=(e == 3)))
    md.append(" ".join(f"![]({g})" for g in graphs) + "\n")
    # table: mean ± sd per system and x for the first two metrics, and the ratio to stock
    hdr = ["System", xlabel, "n"] + [next(mt[1] for mt in METRICS if mt[0] == k) for k in keys]
    md.append("| " + " | ".join(hdr) + " |\n|" + "---|" * len(hdr))
    for lab, pts in series.items():
        for x in sorted(pts):
            reps = pts[x]
            cells = [lab, str(x), str(len(reps))]
            for k in keys:
                _, _, get, d = next(mt for mt in METRICS if mt[0] == k)
                m, sd, _ = mean_sd([get(p) for p in reps.values()])
                cells.append(f"{f(m, d)} ± {f(sd, d)}")
            md.append("| " + " | ".join(cells) + " |")
    md.append("")
    if "Stock Fabric" in series and e != 4:
        md.append("Throughput against stock Fabric (geometric mean of per-repetition ratios, 95% interval; Welch p on the raw values):\n")
        md.append("| System | " + xlabel + " | ratio | 95% interval | p |\n|---|---|---|---|---|")
        stock = series["Stock Fabric"]
        for lab, pts in series.items():
            if lab == "Stock Fabric":
                continue
            for x in sorted(pts):
                if x not in stock:
                    continue
                pairs = [(pts[x][r]["throughput_tps"], stock[x][r]["throughput_tps"]) for r in pts[x] if r in stock[x]]
                rm, lo, hi = ratio_ci(pairs)
                p = welch([q["throughput_tps"] for q in pts[x].values()], [q["throughput_tps"] for q in stock[x].values()])
                md.append(f"| {lab} | {x} | {f(rm, 2)}× | {f(lo, 2)}–{f(hi, 2)} | {fp(p)} |")
        md.append("")

BTITLES = {6: "Experiment 6: contention benchmark (30 s per workload)",
           13: "Experiment 13: experiment 6's workloads with the Gateway's re-endorsements off (fixed sequencer)",
           15: "Experiment 15: the Raft mode at experiment 6's workloads (others from experiment 6)"}
for e in (6, 13, 15):
    if e not in bench:
        continue
    md.append(f"\n## {BTITLES[e]}\n")
    series = dict(sorted(bench[e].items(), key=lambda kv: (kv[0] != "Stock", kv[0])))
    workloads = sorted({w for pts in series.values() for w in pts}, key=lambda w: (w[1], -w[0]))
    md.append("| Workload (hot accounts, clients) | " + " | ".join(series) + " |\n|---|" + "---|" * len(series))
    rows = []
    for w in workloads:
        cells = [f"{w[0]}, {w[1]}" + (f", {w[2]:g}/s" if len(w) > 2 else "")]
        for lab, pts in series.items():
            reps = pts.get(w, {})
            m, sd, n = mean_sd([r["goodput_tps"] for r in reps.values()])
            a, _, _ = mean_sd([r["abort_rate"] for r in reps.values()])
            cells.append(f"{f(m)} ± {f(sd)} tx/s (abort {f(100 * a, 0)}%, n={n})")
            rows.append([lab, w[0], w[1], n, round(m, 2), round(sd, 2), round(a, 3)])
        md.append("| " + " | ".join(cells) + " |")
    with open(os.path.join(OUT, f"e{e}.csv"), "w", newline="") as fh:
        wr = csv.writer(fh)
        wr.writerow(["system", "hot", "clients", "reps", "goodput mean", "goodput sd", "abort rate mean"])
        wr.writerows(rows)
    fig, ax = plt.subplots(figsize=(9, 4.6), dpi=150)
    width = 0.8 / max(1, len(series))
    for i, (lab, pts) in enumerate(series.items()):
        ms = [mean_sd([r["goodput_tps"] for r in pts.get(w, {}).values()]) for w in workloads]
        ax.bar([j + i * width for j in range(len(workloads))], [m[0] for m in ms], width * 0.92,
               yerr=[m[1] for m in ms], capsize=2, label=lab, color=COLORS.get(lab))
    ax.set_xticks([j + width * (len(series) - 1) / 2 for j in range(len(workloads))])
    ax.set_xticklabels([f"{w[0]} hot\n{w[1]} clients" + (f"\n{w[2]:g}/s" if len(w) > 2 else "") for w in workloads], fontsize=7)
    ax.set_ylabel("Goodput (committed tx/s)")
    ax.set_title(BTITLES[e], fontsize=10)
    ax.grid(axis="y", alpha=0.25)
    ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(OUT, f"e{e}-goodput.png"))
    plt.close(fig)
    md.append(f"\n![](e{e}-goodput.png)\n")
    if "Stock" in series:
        md.append("Goodput against stock Fabric (geometric mean of per-repetition ratios, 95% interval; Welch p on the raw values):\n")
        md.append("| System | Workload | ratio | 95% interval | p |\n|---|---|---|---|---|")
        for lab, pts in series.items():
            if lab == "Stock":
                continue
            for w in workloads:
                s, v = series["Stock"].get(w, {}), pts.get(w, {})
                pairs = [(v[r]["goodput_tps"], s[r]["goodput_tps"]) for r in v if r in s]
                rm, lo, hi = ratio_ci(pairs)
                p = welch([r["goodput_tps"] for r in v.values()], [r["goodput_tps"] for r in s.values()])
                md.append(f"| {lab} | {w[0]}, {w[1]} | {f(rm, 2)}× | {f(lo, 2)}–{f(hi, 2)} | {fp(p)} |")
        md.append("")

for e in (7, 16):
    if e not in fail:
        continue
    md.append(f"\n## Experiment {e}: leader failover (120 s; the leader is killed at 20 s)"
              + (" — stock and lease from experiment 7" if e == 16 else "") + "\n")
    md.append("| System | n | goodput (tx/s) | takeover after the kill (s) | killed → new leader |\n|---|---|---|---|---|")
    fig, ax = plt.subplots(figsize=(8, 4.2), dpi=150)
    takeovers = {}
    for lab, reps in sorted(fail[e].items()):
        g = mean_sd([r["goodput_tps"] for r in reps.values()])
        tk = [r["new_leader_at_s"] - r["killed_at_s"] for r in reps.values()
              if r.get("new_leader_at_s") and r.get("killed_at_s") and r["new_leader_at_s"] > 0]
        takeovers[lab] = tk
        t = mean_sd(tk)
        who = ", ".join(sorted({f"{r.get('killed', '?')} → {r.get('new_leader', '?')}" for r in reps.values()}))
        md.append(f"| {lab} | {len(reps)} | {f(g[0])} ± {f(g[1])} | {f(t[0], 2)} ± {f(t[1], 2)} "
                  f"(min {f(min(tk) if tk else float('nan'), 2)}, max {f(max(tk) if tk else float('nan'), 2)}) | {who} |")
        n = max(len(r["timeline"]) for r in reps.values())
        mean_tl = [sum(r["timeline"][i] for r in reps.values() if i < len(r["timeline"])) / len(reps) for i in range(n)]
        ax.plot(range(n), mean_tl, label=lab, color=COLORS.get(lab), linewidth=2)
    ax.set_ylim(bottom=0)
    ax.axvline(20, color="#e34948", linestyle=":", linewidth=1.5)
    ax.text(20.5, ax.get_ylim()[1] * 0.95, "leader killed", color="#52514e", fontsize=8, va="top")
    ax.set_xlabel("Seconds")
    ax.set_ylabel("Committed tx/s (mean over repetitions)")
    ax.set_title(f"Experiment {e}: leader failover", fontsize=10)
    ax.grid(alpha=0.25)
    ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(OUT, f"e{e}-timeline.png"))
    plt.close(fig)
    md.append(f"\n![](e{e}-timeline.png)\n")
    labs = [lab for lab in takeovers if lab != "Stock"]
    for i, a in enumerate(labs):
        for b in labs[i + 1:]:
            md.append(f"Takeover {a} vs {b}: Welch p = {fp(welch(takeovers[a], takeovers[b]))}\n")

with open(os.path.join(OUT, "summary.md"), "w") as fh:
    fh.write("\n".join(md) + "\n")
print(f"wrote {OUT}/summary.md; {checks[0]}/{checks[1]} points correct; {len(failed_runs)} failed runs")


# --- LaTeX macros for the documents (\hlFm...), every one computed above from the files -----
macros = {}


def put(name, value):
    macros[name] = value


def exp_mean(e, lab, x, get):
    reps = exp.get(e, {}).get(lab, {}).get(x, {})
    return mean_sd([get(p) for p in reps.values()])[0] if reps else float("nan")


def exp_ratio(e, a, b, x, key="throughput_tps"):
    A, B = exp.get(e, {}).get(a, {}).get(x, {}), exp.get(e, {}).get(b, {}).get(x, {})
    return ratio_ci([(A[r][key], B[r][key]) for r in A if r in B])


def bench_mean(e, lab, w):
    reps = bench.get(e, {}).get(lab, {}).get(w, {})
    return mean_sd([r["goodput_tps"] for r in reps.values()])[0] if reps else float("nan")


def take(e, lab):
    return mean_sd([r["new_leader_at_s"] - r["killed_at_s"] for r in fail.get(e, {}).get(lab, {}).values()
                    if r.get("new_leader_at_s") and r["new_leader_at_s"] > 0])


tput = lambda p: p["throughput_tps"]  # noqa: E731
commit = lambda p: p["commit_latency"]["mean_ms"] / 1000  # noqa: E731
put("Points", f"{checks[1]}")
put("PointsOK", f"{checks[0]}")
put("Runs", f"{len(glob.glob(os.path.join(RES, '*.json'))) - len(failed_runs)}")
for x, tag in ((1000, "One"), (10000, "Ten")):
    put(f"EOne{tag}Stock", f(exp_mean(1, "Stock Fabric", x, tput)))
    put(f"EOne{tag}VL", f(exp_mean(1, "VL-3", x, tput)))
    put(f"EOne{tag}StockCommit", f(exp_mean(1, "Stock Fabric", x, commit), 2))
    put(f"EOne{tag}VLCommit", f(exp_mean(1, "VL-3", x, commit), 2))
    rm, lo, hi = exp_ratio(1, "VL-3", "Stock Fabric", x)
    put(f"EOne{tag}Ratio", f(rm, 1))
    put(f"EOne{tag}RatioLo", f(lo, 1))
    put(f"EOne{tag}RatioHi", f(hi, 1))
for x, tag in ((0, "Zero"), (100, "Hundred")):
    rm, _, _ = exp_ratio(2, "VL-3", "Stock Fabric", x)
    put(f"ETwo{tag}Ratio", f(rm, 2))
    put(f"ETwo{tag}Stock", f(exp_mean(2, "Stock Fabric", x, tput)))
    put(f"ETwo{tag}VL", f(exp_mean(2, "VL-3", x, tput)))
for x, tag in ((1, "One"), (128, "Max")):
    rm, _, _ = exp_ratio(3, "VL-3", "Stock Fabric", x)
    put(f"EThree{tag}Ratio", f(rm, 2))
    put(f"EThree{tag}Stock", f(exp_mean(3, "Stock Fabric", x, tput)))
    put(f"EThree{tag}VL", f(exp_mean(3, "VL-3", x, tput)))
vals = [exp_mean(4, f"VL-{c}", c, tput) for c in (1, 3, 5, 7, 9)]
put("EFourMin", f(min(vals)))
put("EFourMax", f(max(vals)))
put("EFourStock", f(exp_mean(4, "Stock Fabric", 0, tput)))
for w, tag in (((2, 64), "TwoHot"), ((16, 64), "SixteenHot"), ((4096, 512), "Capacity")):
    for lab, lt in (("Stock", "Stock"), ("Fixed sequencer", "Fixed"), ("Lease (elected)", "Lease")):
        put(f"ESix{tag}{lt}", f(bench_mean(6, lab, w)))
    put(f"EFifteen{tag}Raft", f(bench_mean(15, "Raft", w)))
for e, tag in ((7, "Seven"), (16, "Sixteen")):
    for lab, lt in (("Lease (elected)", "Lease"), ("Raft", "Raft"), ("Stock", "Stock")):
        if lab in fail.get(e, {}):
            m, sd, n = take(e, lab)
            put(f"E{tag}{lt}Take", f(m, 2))
            put(f"E{tag}{lt}Good", f(mean_sd([r["goodput_tps"] for r in fail[e][lab].values()])[0]))
rm, lo, hi = exp_ratio(14, "VL-3 Raft", "VL-3", 10000)
put("EFourteenRaftLease", f(100 * rm, 0))


def bench_ratio(e, a, b, w):
    A, B = bench.get(e, {}).get(a, {}).get(w, {}), bench.get(e, {}).get(b, {}).get(w, {})
    return ratio_ci([(A[r]["goodput_tps"], B[r]["goodput_tps"]) for r in A if r in B])


for name, (rm, lo, hi) in {
    "EFiveTenRatio": exp_ratio(5, "VL-3", "Stock Fabric", 10000),
    "ENineRatio": exp_ratio(9, "VL-3", "Stock Fabric", 1000),
    "ETenOneRatio": exp_ratio(10, "VL-3", "Stock Fabric", 1),
    "ETenMaxRatio": exp_ratio(10, "VL-3", "Stock Fabric", 256),
    "ESixSixteenLeaseRatio": bench_ratio(6, "Lease (elected)", "Stock", (16, 64)),
    "ESixTwoLeaseRatio": bench_ratio(6, "Lease (elected)", "Stock", (2, 64)),
    "ESixCapacityLeaseRatio": bench_ratio(6, "Lease (elected)", "Stock", (4096, 512)),
    "EFifteenTwoRaftLease": bench_ratio(15, "Raft", "Lease (elected)", (2, 64)),
    "EFifteenSixteenRaftLease": bench_ratio(15, "Raft", "Lease (elected)", (16, 64)),
}.items():
    put(name, f(rm, 2))
    put(name + "Lo", f(lo, 2))
    put(name + "Hi", f(hi, 2))
for lab, lt in (("Lease (elected)", "Lease"), ("Raft", "Raft")):
    tk = [r["new_leader_at_s"] - r["killed_at_s"] for r in fail.get(16, {}).get(lab, {}).values()]
    if tk:
        put(f"ESixteen{lt}TakeMin", f(min(tk), 1))
        put(f"ESixteen{lt}TakeMax", f(max(tk), 1))
    # committed transfers/s from 20 s after the kill to the end, per repetition
    post = [sum(r["timeline"][40:]) / max(1, len(r["timeline"][40:])) for r in fail.get(16, {}).get(lab, {}).values()]
    if post:
        put(f"ESixteen{lt}PostMin", f(min(post)))
        put(f"ESixteen{lt}PostMax", f(max(post)))
fixed = [r["goodput_tps"] for r in bench.get(6, {}).get("Fixed sequencer", {}).get((16, 64), {}).values()]
if fixed:
    put("ESixFixedSixteenMin", f(min(fixed)))
    put("ESixFixedSixteenMax", f(max(fixed)))
put("FailedFirst", f"{len(failed_runs)}")

# the orderer on ocs (vl_orderer_lag.py): how late it wrote blocks, with 16 networks and with one
lagcsv = os.path.join(RES, "analysis", "orderer-lag.csv")
if os.path.exists(lagcsv):
    rows = list(csv.DictReader(open(lagcsv)))
    ocs = [r for r in rows if r["host"] == "ocs"]
    other = [r for r in rows if r["host"] != "ocs"]
    put("OcsLagMedian", f(statistics.median(float(r["lag_p50_s"]) for r in ocs), 2))
    put("OcsLagMax", f(max(float(r["lag_max_s"]) for r in ocs), 1))
    put("OtherLagMedian", f(1000 * statistics.median(float(r["lag_p50_s"]) for r in other), 0))
    put("RunsOcsFetch", str(sum(1 for r in ocs if int(r["peers_fetching"]) > 0)))
    put("RunsLagged", str(len({r["run"] for r in ocs})))
    allocs = sorted(r["run"] for r in ocs if int(r["peers_fetching"]) > 0 and
                    int(r["peers_fetching"]) == sum(int(x["peers_fetching"]) for x in rows if x["run"] == r["run"]))
    put("RunsAllOcs", str(len(allocs)))
    one = os.path.join(RES, "smoke-one-network", "orderer-lag.csv")
    if os.path.exists(one):
        o = [r for r in csv.DictReader(open(one)) if r["host"] == "ocs"]
        put("OcsLagOneNetLo", f(1000 * min(float(r["lag_p50_s"]) for r in o), 0))
        put("OcsLagOneNetHi", f(1000 * max(float(r["lag_p50_s"]) for r in o), 0))
    assert float(macros["OcsLagMedian"]) * 1000 > 5 * float(macros["OtherLagMedian"]), "ocs's orderer lags the others"

# the documents' claims, checked against the data: the build stops if one no longer holds
if exp.get(1) and exp.get(15 - 1):
    assert float(macros["EOneTenRatioLo"]) > 2.5, "VL-3 at least 2.5x stock Fabric at 10000 transactions"
    assert float(macros["EOneOneRatioLo"]) > 2.5
    assert float(macros["EThreeOneRatio"]) < 1.05 and float(macros["EThreeMaxRatioLo" if "EThreeMaxRatioLo" in macros else "EThreeMaxRatio"]) > 5
    assert float(macros["ETwoZeroRatio"]) < 1, "no dependency: VL-3 below stock Fabric"
    assert 90 <= float(macros["EFourteenRaftLease"]) <= 105, "Raft within 10% of the lease at experiment 1's points"
if fail.get(16):
    tl = [r["new_leader_at_s"] - r["killed_at_s"] for r in fail[16]["Lease (elected)"].values()]
    tr = [r["new_leader_at_s"] - r["killed_at_s"] for r in fail[16]["Raft"].values()]
    assert max(tr) < min(tl) and welch(tr, tl) < 0.01, "every Raft takeover faster than every lease takeover"
if bench.get(15):
    assert float(macros["EFifteenTwoRaftLeaseHi"]) < 1, "Raft below the lease at two hot accounts"
    assert float(macros["ESixSixteenLeaseRatioLo"]) > 5

with open(os.path.join(OUT, "headline-4m.tex"), "w") as fh:
    fh.write("% generated by hf/scripts/vl_four_machine_analyze.py from the four-machine campaign's result files\n")
    for k, v in macros.items():
        fh.write(f"\\providecommand{{\\hlFm{k}}}{{}}\\renewcommand{{\\hlFm{k}}}{{{v}}}\n")
print(f"wrote {len(macros)} macros to {OUT}/headline-4m.tex")
