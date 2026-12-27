#!/usr/bin/env python3
#
# Copyright the Hyperledger Fabric contributors. All rights reserved.
#
# SPDX-License-Identifier: Apache-2.0
#
# Summarises a campaign of scripts/vl_experiments.sh.
#
#   vl_experiments_analyze.py <results-dir> [--csv-dir DIR] [--logs DIR] [--followup DIR]
#
# --followup DIR: a second campaign (experiments 11 to 13 of vl_experiments.sh) run
# with the Gateway's re-endorsements off (peer.shardLog.reserveConflictRetries 0) on
# the same host with the same seeds; it is compared point by point with experiments
# 1, 5 and 6, and its correctness checks are counted apart.
#
# Writes <results-dir>/summary.md (every experiment, mean and sample standard
# deviation over the repetitions, and the correctness checks of every run), and
# CSV files (means) to --csv-dir (default <results-dir>/csv), named and laid out as
# the poster's charts read them:
#   exp1_vs_transactions.csv  transactions,stock_commit_s,vl_commit_s,vl1_commit_s,stock_rejects,vl_rejects,vl1_rejects
#   exp2_vs_dependency.csv    dependency_pct,...      (same columns)
#   exp3_vs_threads.csv       threads,...
#   exp4_vs_cluster.csv       cluster_size,...        (vl at that cluster size; stock and vl1 constant)
#   exp5_response_no_retry.csv transactions,stock_all_s,vl_all_s,stock_commit_s,vl_commit_s,stock_abort_s,vl_abort_s
# plus expN_full.csv files with standard deviations, throughput and abort shares.
# stock = original Fabric, vl = Virtual Ledger with a sequencer cluster of 3,
# vl1 = Virtual Ledger with a cluster of 1.

import glob
import json
import os
import re
import statistics
import sys
from collections import defaultdict

if len(sys.argv) < 2:
    sys.exit(__doc__ if __doc__ else "usage: vl_experiments_analyze.py <results-dir> [--csv-dir DIR]")
root = sys.argv[1]
csv_dir = os.path.join(root, "csv")
if "--csv-dir" in sys.argv:
    csv_dir = sys.argv[sys.argv.index("--csv-dir") + 1]
os.makedirs(csv_dir, exist_ok=True)
followup = sys.argv[sys.argv.index("--followup") + 1] if "--followup" in sys.argv else None

NAME = re.compile(r"^e(\d+)-(vanilla|vl)-c(\d+)(?:-d(\w+))?-r(\d+)\.json$")
BENCH = re.compile(r"^e(6|7|13)-(vanilla|vl|vl-leased)-r(\d+)\.json$")


def mean_sd(xs):
    xs = [x for x in xs if x is not None]
    if not xs:
        return None, None
    if len(xs) == 1:
        return xs[0], 0.0
    return statistics.fmean(xs), statistics.stdev(xs)


def fmt(m, sd=None, digits=2):
    if m is None:
        return "–"
    s = f"{m:.{digits}f}"
    # print a zero spread too: identical repetitions (a client-bound or lock-step cell)
    # are a result, not a missing one
    if sd is not None:
        s += f" ± {sd:.{digits}f}"
    return s


def system_label(system, cluster):
    if system == "vanilla":
        return "stock"
    return "vl1" if cluster == 1 else f"vl{cluster}"


# runs[exp][(label, x)] = list of result dicts (one per repetition)
runs = defaultdict(lambda: defaultdict(list))
checks = []  # (file, point, ok)
fchecks = []  # the same for the follow-up campaign
# experiments 8 and 17 added a simulated network delay (tc netem); they are withdrawn and not analysed
WITHDRAWN = (8, 17)
sources = [(root, checks)] + ([(followup, fchecks)] if followup else [])
for d, chk in sources:
    for path in sorted(glob.glob(os.path.join(d, "e*.json"))):
        base = os.path.basename(path)
        m = NAME.match(base)
        if not m:
            continue
        exp, system, cluster, delay, rep = int(m[1]), m[2], int(m[3]), m[4], int(m[5])
        if exp in WITHDRAWN:
            continue  # simulated network delay: withdrawn
        for r in json.load(open(path)):
            p = r["point"]
            x = {1: p["txs"], 2: p["dependency_pct"], 3: p["threads"], 4: cluster, 5: p["txs"],
                 9: r.get("batch_timeout"), 10: p["hot"], 11: p["txs"], 12: p["txs"]}.get(exp)
            label = system_label(system, cluster)
            runs[exp][(label, x)].append(r)
            ok = r["balances_correct"] and r["sum_conserved"] and r["commit_hashes_equal"]
            chk.append((base, f"x={x}", ok, r["accounts_checked"], r["peers"]))


def metric(rs, f):
    return mean_sd([f(r) for r in rs])


commit_s = lambda r: r["commit_latency"]["mean_ms"] / 1000 if r["committed"] else None
rejects = lambda r: r["rejects_per_tx"]
tput = lambda r: r["throughput_tps"]
p99_s = lambda r: r["commit_latency"]["p99_ms"] / 1000 if r["committed"] else None
abort_share = lambda r: r["aborted"] / r["point"]["txs"]
all_s = lambda r: r["response_all"]["mean_ms"] / 1000
abort_s = lambda r: r["response_abort"]["mean_ms"] / 1000 if r["aborted"] else None


def xs_of(exp):
    return sorted({x for (_, x) in runs[exp]}, key=lambda v: (isinstance(v, str), v))


def write_csv(name, header, rows):
    with open(os.path.join(csv_dir, name), "w") as f:
        f.write(",".join(header) + "\n")
        for row in rows:
            f.write(",".join("" if v is None else (f"{v:.4f}" if isinstance(v, float) else str(v)) for v in row) + "\n")


out = ["# Virtual Ledger experiment campaign", "",
       f"Results: `{root}`. Mean ± sample standard deviation over repetitions (n per cell in brackets).",
       "stock = original Fabric; vl = Virtual Ledger, sequencer cluster of 3; vl1 = cluster of 1; vlN = cluster of N.", ""]

titles = {1: ("Experiment 1: vs number of transactions (dep 40%, 32 threads, retries)", "transactions", "exp1_vs_transactions.csv"),
          2: ("Experiment 2: vs dependency (1000 transactions, 32 threads, retries)", "dependency_pct", "exp2_vs_dependency.csv"),
          3: ("Experiment 3: vs client threads (1000 transactions, dep 40%, retries)", "threads", "exp3_vs_threads.csv"),
          4: ("Experiment 4: vs sequencer cluster size (8 peers, 1000 transactions, dep 40%, 32 threads)", "cluster_size", "exp4_vs_cluster.csv")}

for exp in (1, 2, 3, 4):
    if exp not in runs:
        continue
    title, xname, csv = titles[exp]
    out += [f"## {title}", ""]
    labels = sorted({l for (l, _) in runs[exp]}, key=lambda l: (l != "stock", l))
    out.append(f"| {xname} | " + " | ".join(f"{l} commit (s) | {l} rejects/tx | {l} tput (tx/s)" for l in labels) + " |")
    out.append("|---" * (1 + 3 * len(labels)) + "|")
    full = []
    for x in xs_of(exp):
        cells, row = [], [x]
        for l in labels:
            rs = runs[exp].get((l, x), [])
            c, r_, t = metric(rs, commit_s), metric(rs, rejects), metric(rs, tput)
            cells += [f"{fmt(*c)} [{len(rs)}]", fmt(*r_), fmt(*t, digits=1)]
            row += [c[0], c[1], r_[0], r_[1], t[0], t[1], metric(rs, p99_s)[0]]
        out.append(f"| {x} | " + " | ".join(cells) + " |")
        full.append(row)
    write_csv(csv.replace(".csv", "_full.csv"), [xname] + [f"{l}_{k}" for l in labels for k in
              ("commit_s", "commit_sd", "rejects", "rejects_sd", "tput", "tput_sd", "p99_s")], full)
    # poster layout
    rows = []
    for x in xs_of(exp):
        def m(label, f):
            return metric(runs[exp].get((label, x), []), f)[0]
        if exp == 4:
            stock = metric([r for (l, _), rs in runs[4].items() if l == "stock" for r in rs], commit_s)[0]
            stock_r = metric([r for (l, _), rs in runs[4].items() if l == "stock" for r in rs], rejects)[0]
            vl1 = metric([r for (l, _), rs in runs[4].items() if l == "vl1" for r in rs], commit_s)[0]
            vl1_r = metric([r for (l, _), rs in runs[4].items() if l == "vl1" for r in rs], rejects)[0]
            stock_t = metric([r for (l, _), rs in runs[4].items() if l == "stock" for r in rs], tput)[0]
            vl1_t = metric([r for (l, _), rs in runs[4].items() if l == "vl1" for r in rs], tput)[0]
            label = "vl1" if x == 1 else f"vl{x}"
            if x == 0:
                continue
            rows.append([x, stock, m(label, commit_s), vl1, stock_r, m(label, rejects), vl1_r, stock_t, m(label, tput), vl1_t])
        else:
            rows.append([x, m("stock", commit_s), m("vl3", commit_s), m("vl1", commit_s),
                         m("stock", rejects), m("vl3", rejects), m("vl1", rejects),
                         m("stock", tput), m("vl3", tput), m("vl1", tput)])
    write_csv(csv, [xname, "stock_commit_s", "vl_commit_s", "vl1_commit_s", "stock_rejects", "vl_rejects", "vl1_rejects",
                    "stock_tput", "vl_tput", "vl1_tput"], rows)
    out.append("")

if 5 in runs:
    out += ["## Experiment 5: response time without retries (dep 40%, 32 threads)", "",
            "| transactions | system | all (s) | committed (s) | aborted (s) | aborted share | tput (tx/s) |", "|---|---|---|---|---|---|---|"]
    rows, full = [], []
    for x in xs_of(5):
        for l in ("stock", "vl3", "vl1"):
            rs = runs[5].get((l, x), [])
            if not rs:
                continue
            out.append(f"| {x} | {l} | {fmt(*metric(rs, all_s))} | {fmt(*metric(rs, commit_s))} | {fmt(*metric(rs, abort_s))} | {fmt(*metric(rs, abort_share))} | {fmt(*metric(rs, tput), digits=1)} |")
            full.append([x, l] + [v for f in (all_s, commit_s, abort_s, abort_share, tput) for v in metric(rs, f)])
        m = lambda l, f: metric(runs[5].get((l, x), []), f)[0]
        rows.append([x, m("stock", all_s), m("vl3", all_s), m("stock", commit_s), m("vl3", commit_s), m("stock", abort_s), m("vl3", abort_s)])
    write_csv("exp5_response_no_retry.csv", ["transactions", "stock_all_s", "vl_all_s", "stock_commit_s", "vl_commit_s", "stock_abort_s", "vl_abort_s"], rows)
    write_csv("exp5_full.csv", ["transactions", "system", "all_s", "all_sd", "commit_s", "commit_sd", "abort_s", "abort_sd", "abort_share", "abort_share_sd", "tput", "tput_sd"], full)
    wide = []
    for x in xs_of(5):
        row = [x]
        for l in ("stock", "vl3", "vl1"):
            rs = runs[5].get((l, x), [])
            for f in (all_s, abort_share, tput):
                row += list(metric(rs, f))
        wide.append(row)
    write_csv("exp5_wide.csv", ["transactions"] + [f"{l}_{k}" for l in ("stock", "vl", "vl1") for k in
              ("all_s", "all_sd", "abort_share", "abort_share_sd", "tput", "tput_sd")], wide)
    out.append("")

# the base point of experiments 9 and 10 (1000 transactions, dep 40%, 32 threads,
# hot 4, 500 ms blocks) is experiment 1's first point, which uses the
# same transaction-mix seed
base = {l: [r for r in runs[1].get((l, 1000), [])] for l in ("stock", "vl3")}
for exp, title, xname in ((9, "Experiment 9: Fabric's default 2 s batch timeout", "batch"),
                          (10, "Experiment 10: size of the hot-key set (dep 40%)", "hot")):
    if exp not in runs:
        continue
    out += [f"## {title}", "", f"| {xname} | system | commit (s) | rejects/tx | tput (tx/s) |", "|---|---|---|---|---|"]
    rows = []
    for x in xs_of(exp):
        for l in ("stock", "vl3"):
            rs = runs[exp].get((l, x), [])
            if rs:
                out.append(f"| {x} | {l} | {fmt(*metric(rs, commit_s))} | {fmt(*metric(rs, rejects))} | {fmt(*metric(rs, tput), digits=1)} |")
                rows.append([x, l] + [v for f in (commit_s, rejects, tput) for v in metric(rs, f)])
    write_csv(f"exp{exp}_full.csv", [xname, "system", "commit_s", "commit_sd", "rejects", "rejects_sd", "tput", "tput_sd"], rows)
    out.append("")

# the original benchmarks (experiment 6: contention matrix after the hardening; 7: failover)
bench = defaultdict(lambda: defaultdict(list))
for d, chk in sources:
    for path in sorted(glob.glob(os.path.join(d, "e*.json"))):
        m = BENCH.match(os.path.basename(path))
        if not m:
            continue
        for r in json.load(open(path)):
            w = r["workload"]
            bench[int(m[1])][(m[2], w["hot"], w["clients"])].append(r)
            # the failover benchmark checks balances and conservation on the surviving
            # peers only; it does not compare commit hashes (the killed peer stops early),
            # so its commit_hashes_equal is an unset field, not a failed check
            # (runs that record a seed are newer: they compare the surviving peers' hashes)
            hashes = r.get("commit_hashes_equal", True) if (not r.get("killed") or "seed" in r) else True
            ok = r["balances_correct"] and r["sum_conserved"] and hashes
            chk.append((os.path.basename(path), f"hot={w['hot']} clients={w['clients']}", ok, r["accounts_checked"], 2))
if 6 in bench:
    out += ["## Experiment 6: the earlier contention benchmark, after the hardening (30 s per workload)", "",
            "| hot | clients | stock goodput | vl goodput | vl-leased goodput | vl/stock | stock p99 (s) | vl p99 (s) | stock fairness | vl fairness |",
            "|---|---|---|---|---|---|---|---|---|---|"]
    rows = []
    for hot, clients in sorted({(h, c) for (_, h, c) in bench[6]}, key=lambda k: (k[1], -k[0])):
        g = {mode: metric(bench[6].get((mode, hot, clients), []), lambda r: r["goodput_tps"]) for mode in ("vanilla", "vl", "vl-leased")}
        p99 = {mode: metric(bench[6].get((mode, hot, clients), []), lambda r: r["op_latency"]["p99_ms"] / 1000) for mode in ("vanilla", "vl")}
        fair = {mode: metric(bench[6].get((mode, hot, clients), []), lambda r: r["fairness"]) for mode in ("vanilla", "vl")}
        ratio = g["vl"][0] / g["vanilla"][0] if g["vl"][0] and g["vanilla"][0] else None
        out.append(f"| {hot} | {clients} | {fmt(*g['vanilla'], digits=1)} | {fmt(*g['vl'], digits=1)} | {fmt(*g['vl-leased'], digits=1)} | {fmt(ratio)} | {fmt(*p99['vanilla'])} | {fmt(*p99['vl'])} | {fmt(*fair['vanilla'])} | {fmt(*fair['vl'])} |")
        rows.append([hot, clients, g["vanilla"][0], g["vl"][0], g["vl-leased"][0], ratio, p99["vanilla"][0], p99["vl"][0], fair["vanilla"][0], fair["vl"][0]])
    write_csv("exp6_contention.csv", ["hot", "clients", "stock", "vl", "vl_leased", "ratio", "stock_p99_s", "vl_p99_s", "stock_jain", "vl_jain"], rows)
    # the 64-client rows, most spread first, for the goodput-vs-contention chart
    write_csv("exp6_hot64.csv", ["hot", "stock", "vl", "ratio"],
              sorted(([r[0], r[2], r[3], r[5]] for r in rows if r[1] == 64), key=lambda r: -r[0]))
    out.append("")
if 7 in bench:
    out += ["## Experiment 7: leader failover (mean goodput over the run)", ""]
    series = {}
    for (mode, hot, clients), rs in sorted(bench[7].items()):
        g = metric(rs, lambda r: r["goodput_tps"])
        out.append(f"- {mode} (hot {hot}, {clients} clients): {fmt(*g, digits=1)} transfers/s over {len(rs)} run(s)")
        n = min(len(r["timeline"]) for r in rs)
        series[{"vanilla": "stock", "vl-leased": "vl_leased"}.get(mode, mode)] = [statistics.fmean(r["timeline"][i] for r in rs) for i in range(n)]
        for r in rs:
            # goodput per second before the kill, until the new leader serves (VL),
            # and after; the timeline holds the commits of every second
            tl, kill = r["timeline"], int(r.get("killed_at_s") or 0)
            back = int(r.get("new_leader_at_s") or 0) + 1 if r.get("new_leader_at_s") else kill
            phase = lambda a, b: statistics.fmean(tl[a:b]) if b > a else float("nan")
            line = f"  - {r['label']}: killed {r.get('killed')} at {r.get('killed_at_s', 0):.1f} s"
            if r.get("new_leader_at_s"):
                line += f"; new leader {r.get('new_leader')} at {r['new_leader_at_s']:.1f} s"
                line += f"; goodput before {phase(0, kill):.1f}/s, until the new leader {phase(kill, back):.1f}/s, after {phase(back, len(tl)):.1f}/s"
            else:
                line += f"; goodput before {phase(0, kill):.1f}/s, after {phase(kill, len(tl)):.1f}/s"
            out.append(line)
    if series:
        n = min(len(v) for v in series.values())
        write_csv("exp7_failover_timeline.csv", ["t_s"] + list(series), [[i] + [series[k][i] for k in series] for i in range(n)])
    out.append("")


# Conflicts the client does not see. Since VL-08 the Gateway endorses a transaction
# again, up to twice, when the sequencer refuses its reservation, and reports a conflict
# to the client only after the third refusal. The peers' gRPC logs record every
# Reserve the leader serves for a gateway outside its own process: the other gateway when
# the leader is a gateway peer (its own gateway calls it in process, unlogged), both
# gateways when the leader is another candidate. For those gateways they give the
# reservation conflicts per committed transaction, and bounds on the share of
# transactions that conflicted at their first try. --logs DIR names where the (gzipped) run logs are; the counts are
# cached in <results-dir>/logstats.json.
logs_dir = sys.argv[sys.argv.index("--logs") + 1] if "--logs" in sys.argv else None
LOGLINE = re.compile(r"\[e\]\[([^\]]+)\].*grpc\.method=(\w+) .*grpc\.service=([\w.]+) .*grpc\.code=(\w+)")


def log_counts(name):
    import subprocess
    cache_file = os.path.join(root, "logstats.json")
    cache = json.load(open(cache_file)) if os.path.exists(cache_file) else {}
    for path in (os.path.join(logs_dir, name + ".log.gz"), os.path.join(root, name + ".log")):
        if os.path.exists(path):
            break
    else:
        return None
    key = f"{name}:{os.path.getsize(path)}"
    if key not in cache:
        cat = ["zcat", path] if path.endswith(".gz") else ["cat", path]
        lines = subprocess.run(" ".join(cat) + " | grep -aF 'unary call completed' | sed -E 's/\x1b\\[[0-9;]*m//g'",
                               shell=True, capture_output=True, text=True).stdout.splitlines()
        counts = defaultdict(int)
        for line in lines:
            m = LOGLINE.search(line)
            if m:
                counts["|".join(m.groups())] += 1
        cache[key] = dict(counts)
        json.dump(cache, open(cache_file, "w"), indent=0, sort_keys=True)
    return cache[key]


def hidden_conflicts(name):
    """(reservation conflicts per committed tx, first-try share low, high, leader, remote gateways)"""
    c = log_counts(name)
    if not c:
        return None
    reserve = defaultdict(lambda: defaultdict(int))
    endorse = defaultdict(lambda: defaultdict(int))
    for k, n in c.items():
        peer, method, service, code = k.split("|")
        if method == "Reserve" and service.startswith("shardlog"):
            reserve[peer][code] += n
        if method == "Endorse" and service == "gateway.Gateway":
            endorse[peer][code] += n
    leaders = [p for p in reserve if reserve[p]["OK"]]
    remote = sorted(p for p in endorse if p not in leaders)
    if len(leaders) != 1 or not remote:
        return None
    rok, rab = reserve[leaders[0]]["OK"], reserve[leaders[0]]["Aborted"]
    eok = sum(endorse[p]["OK"] for p in remote)
    eab = sum(endorse[p]["Aborted"] for p in remote)
    if not rok or not eok:
        return None
    # a client-visible conflict is three refused reservations; the other refusals
    # belong to transactions that conflicted once or twice and then succeeded
    rest = max(rab - 3 * eab, 0)
    lo, hi = eab + rest / 2, eab + rest
    return rab / rok, lo / (eok + eab), hi / (eok + eab), leaders[0], "+".join(remote)


hidden = {}
if logs_dir:
    for path in sorted(glob.glob(os.path.join(root, "e*.json"))):
        m = NAME.match(os.path.basename(path))
        if m and m[2] == "vl" and int(m[1]) in (1, 5):
            h = hidden_conflicts(os.path.basename(path)[:-5])
            if h:
                hidden[(int(m[1]), int(m[3]), int(m[5]))] = h
    if hidden:
        out += ["## Conflicts the client does not see (from the peers' logs; the gateway that reaches the leader over the network)", "",
                "| experiment | cluster | rep | leader | gateways counted | reservation conflicts per committed tx | first-try conflict share (bounds) |",
                "|---|---|---|---|---|---|---|"]
        for (e, c, r), (per, lo, hi, leader, remote) in sorted(hidden.items()):
            out.append(f"| {e} | {c} | {r} | {leader} | {remote} | {per:.2f} | {100 * lo:.0f}–{100 * hi:.0f}% |")
        out.append("")

# headline numbers as LaTeX macros (headline.tex in the CSV directory), so that the
# poster's and the proposal's text follow the data; a number whose runs are missing
# is written as "?"
macros = {}


def put(name, value, spec="{:.2f}"):
    macros[name] = "?" if value is None else spec.format(value)


def at(exp, label, x, f):
    return metric(runs[exp].get((label, x), []), f)[0]


def ratio(a, b):
    return a / b if a is not None and b else None


def phases(r):
    tl, kill = r["timeline"], int(r.get("killed_at_s") or 0)
    back = int(r["new_leader_at_s"]) + 1 if r.get("new_leader_at_s") else kill
    return (statistics.fmean(tl[:kill]) if kill else None, statistics.fmean(tl[kill:back]) if back > kill else None,
            statistics.fmean(tl[back:]) if back < len(tl) else None)


counts = [len(rs) for exp in (1, 2, 3, 4, 5) for rs in runs[exp].values()]
put("hlRepsMin", min(counts) if counts else None, "{}")
put("hlRepsMax", max(counts) if counts else None, "{}")
for tag, label in (("Stock", "stock"), ("VL", "vl3"), ("VLone", "vl1")):
    put(f"hl{tag}Commit", at(1, label, 1000, commit_s))
    put(f"hl{tag}Rej", at(1, label, 1000, rejects))
    put(f"hl{tag}Tput", at(1, label, 1000, tput), "{:.1f}")
    put(f"hl{tag}Pnn", at(1, label, 1000, p99_s), "{:.1f}" if label == "stock" else "{:.2f}")
put("hlTputRatio", ratio(at(1, "vl3", 1000, tput), at(1, "stock", 1000, tput)), "{:.1f}")
put("hlCommitRatio", ratio(at(1, "stock", 1000, commit_s), at(1, "vl3", 1000, commit_s)), "{:.1f}")
put("hlRejRatio", ratio(at(1, "stock", 1000, rejects), at(1, "vl3", 1000, rejects)), "{:.0f}")
for tag, x in (("Zero", 0), ("Ten", 10), ("Fifty", 50)):
    for s, label in (("Stock", "stock"), ("VL", "vl3")):
        put(f"hl{s}CommitDep{tag}", at(2, label, x, commit_s))
        put(f"hl{s}RejDep{tag}", at(2, label, x, rejects))
        put(f"hl{s}TputDep{tag}", at(2, label, x, tput), "{:.1f}")
    put(f"hlTputRatioDep{tag}", ratio(at(2, "vl3", x, tput), at(2, "stock", x, tput)), "{:.1f}")
for tag, x in (("One", 1), ("Eight", 8), ("Sixteen", 16), ("ThirtyTwo", 32)):
    for s, label in (("Stock", "stock"), ("VL", "vl3")):
        put(f"hl{s}TputThreads{tag}", at(3, label, x, tput), "{:.1f}")
        put(f"hl{s}CommitThreads{tag}", at(3, label, x, commit_s))
    put(f"hlTputRatioThreads{tag}", ratio(at(3, "vl3", x, tput), at(3, "stock", x, tput)), "{:.1f}")
cl = [at(4, "vl1" if n == 1 else f"vl{n}", n, f) for n in (1, 3, 5, 7) for f in (commit_s,)]
cl = [c for c in cl if c is not None]
put("hlClusterCommitMin", min(cl) if cl else None)
put("hlClusterCommitMax", max(cl) if cl else None)
ct = [at(4, "vl1" if n == 1 else f"vl{n}", n, tput) for n in (1, 3, 5, 7)]
ct = [c for c in ct if c is not None]
lo, hi = macros["hlClusterCommitMin"], macros["hlClusterCommitMax"]
macros["hlClusterCommitRange"] = lo if lo == hi else f"{lo}--{hi}"
put("hlClusterTputMin", min(ct) if ct else None, "{:.1f}")
put("hlClusterTputMax", max(ct) if ct else None, "{:.1f}")
put("hlClusterStockCommit", at(4, "stock", 0, commit_s))
put("hlClusterStockTput", at(4, "stock", 0, tput), "{:.1f}")
pooled = lambda label, f: metric([r for (l, _), rs in runs[5].items() if l == label for r in rs], f)[0]
for s, label in (("Stock", "stock"), ("VL", "vl3")):
    v = pooled(label, abort_share)
    put(f"hl{s}AbortPct", None if v is None else 100 * v, "{:.0f}")
    put(f"hl{s}AbortTime", pooled(label, abort_s))
    put(f"hl{s}AllTime", pooled(label, all_s))
    put(f"hl{s}NoRetryTput", pooled(label, tput), "{:.1f}")
g6 = lambda mode, hot, clients: metric(bench[6].get((mode, hot, clients), []), lambda r: r["goodput_tps"])[0]
for tag, hot, clients in (("Spread", 4096, 64), ("OneTwoEight", 128, 64), ("Sixteen", 16, 64), ("Two", 2, 64),
                          ("Cap", 4096, 256), ("Storm", 2, 256)):
    put(f"hlSix{tag}Stock", g6("vanilla", hot, clients), "{:.1f}")
    put(f"hlSix{tag}VL", g6("vl", hot, clients), "{:.1f}")
    put(f"hlSix{tag}Ratio", ratio(g6("vl", hot, clients), g6("vanilla", hot, clients)), "{:.2f}" if tag in ("Spread", "Cap") else "{:.1f}")
p6 = lambda mode, hot, f: metric(bench[6].get((mode, hot, 64), []), f)[0]
# CPU of the peers per client-visible attempt at 2 hot accounts and 64 clients, and
# how many cores they kept busy (the gateway's own re-endorsements are inside one attempt)
def peer_cpu(r):
    return sum(v for k, v in r.get("cpu_seconds", {}).items() if "peer" in k)


two = bench[6].get(("vl", 2, 64), [])
put("hlSixTwoCpuPerAttempt", mean_sd([1000 * peer_cpu(r) / sum(r["attempts"].values()) for r in two if peer_cpu(r)])[0], "{:.1f}")
put("hlSixTwoCores", mean_sd([peer_cpu(r) / r["seconds"] for r in two if peer_cpu(r)])[0], "{:.1f}")
put("hlSixTwoRejectPct", mean_sd([100 * r["abort_rate"] for r in two])[0], "{:.0f}")
put("hlSixPnnStock", p6("vanilla", 2, lambda r: r["op_latency"]["p99_ms"] / 1000), "{:.1f}")
# costs: tail latency in the retry storm (2 hot accounts, 256 clients); peer CPU per committed
# transfer and median latency at capacity (4 096 hot accounts, 256 clients)
pw = lambda mode, hot, clients, f: metric(bench[6].get((mode, hot, clients), []), f)[0]
for s_, mode in (("Stock", "vanilla"), ("VL", "vl")):
    put(f"hlSixStormPnn{s_}", pw(mode, 2, 256, lambda r: r["op_latency"]["p99_ms"] / 1000), "{:.1f}")
    put(f"hlSixCapCpu{s_}", pw(mode, 4096, 256, lambda r: 1000 * peer_cpu(r) / r["valid"] if peer_cpu(r) and r["valid"] else None), "{:.1f}")
    put(f"hlSixCapPfifty{s_}", pw(mode, 4096, 256, lambda r: r["op_latency"]["p50_ms"]), "{:.0f}")
# transfers that gave up (after the benchmark's attempt limit) at 2 hot accounts, 64 clients, per run
put("hlSixTwoStockGaveUp", p6("vanilla", 2, lambda r: r.get("gave_up")), "{:.0f}")
put("hlSixTwoGaveUp", p6("vl", 2, lambda r: r.get("gave_up")), "{:.0f}")
put("hlSixPnnVL", p6("vl", 2, lambda r: r["op_latency"]["p99_ms"] / 1000), "{:.1f}")
# the same tail latencies counting the transfers that gave up or were unfinished at the end
# of the window, until then (op_latency_all; recorded by the benchmark since 2026-11-11)
for s_, mode in (("Stock", "vanilla"), ("VL", "vl")):
    put(f"hlSixPnnAll{s_}", p6(mode, 2, lambda r: r["op_latency_all"]["p99_ms"] / 1000 if "op_latency_all" in r else None), "{:.1f}")
    put(f"hlSixStormPnnAll{s_}", pw(mode, 2, 256, lambda r: r["op_latency_all"]["p99_ms"] / 1000 if "op_latency_all" in r else None), "{:.1f}")
put("hlSixJainStock", p6("vanilla", 2, lambda r: r["fairness"]))
put("hlSixJainVL", p6("vl", 2, lambda r: r["fairness"]))
leased = [r for (mode, _, _), rs in bench[7].items() if mode == "vl-leased" for r in rs]
for i, tag in enumerate(("Before", "Gap", "After")):
    put(f"hlFail{tag}", mean_sd([phases(r)[i] for r in leased])[0], "{:.0f}")
put("hlFailTakeover", mean_sd([r["new_leader_at_s"] - r["killed_at_s"] for r in leased if r.get("new_leader_at_s")])[0], "{:.1f}")
put("hlFailKillAt", mean_sd([r["killed_at_s"] for r in leased])[0], "{:.1f}")
put("hlFailLeaderAt", mean_sd([r["new_leader_at_s"] for r in leased if r.get("new_leader_at_s")])[0], "{:.1f}")
put("hlFailStock", metric([r for (mode, _, _), rs in bench[7].items() if mode == "vanilla" for r in rs], lambda r: r["goodput_tps"])[0], "{:.0f}")
for s, label in (("Stock", "stock"), ("VL", "vl3")):
    put(f"hl{s}CommitBatchTwo", at(9, label, "2s", commit_s))
    put(f"hl{s}TputBatchTwo", at(9, label, "2s", tput), "{:.1f}")
    for tag, hot in (("One", 1), ("Sixteen", 16)):
        put(f"hl{s}TputHot{tag}", at(10, label, hot, tput), "{:.1f}")
        put(f"hl{s}CommitHot{tag}", at(10, label, hot, commit_s))
        put(f"hl{s}RejHot{tag}", at(10, label, hot, rejects))
    put(f"hl{s}RejBatchTwo", at(9, label, "2s", rejects))
put("hlSpeedupBatchTwo", ratio(at(9, "vl3", "2s", tput), at(9, "stock", "2s", tput)), "{:.1f}")
for tag, hot in (("One", 1), ("Sixteen", 16)):
    put(f"hlSpeedupHot{tag}", ratio(at(10, "vl3", hot, tput), at(10, "stock", hot, tput)), "{:.1f}")
# throughput at 5 000 transactions, where the drain at the end of a run (the last,
# slowest transactions) weighs least
for tag, label in (("Stock", "stock"), ("VL", "vl3")):
    put(f"hl{tag}TputSteady", at(1, label, 5000, tput), "{:.1f}")
put("hlTputRatioSteady", ratio(at(1, "vl3", 5000, tput), at(1, "stock", 5000, tput)), "{:.1f}")
pick = lambda e, i: mean_sd([h[i] for (ee, c, _), h in hidden.items() if ee == e and c == 3])[0]
put("hlHiddenPerTx", pick(1, 0))
# the hidden count covers each whole experiment-1 run (1 000 to 5 000 transactions), so it
# is compared with stock Fabric's rejections over the same run (weighted by transactions)
def pooled_rejects(label):
    per_rep = defaultdict(lambda: [0.0, 0])
    for (l, x), rs in runs[1].items():
        if l != label:
            continue
        for r in rs:
            per_rep[r["seed"] // 1000][0] += r["rejects_per_tx"] * x
            per_rep[r["seed"] // 1000][1] += x
    return mean_sd([a / n for a, n in per_rep.values() if n])[0]
put("hlStockRejEOne", pooled_rejects("stock"))
put("hlHiddenRatio", ratio(pooled_rejects("stock"), pick(1, 0)), "{:.1f}")
put("hlFirstTryLo", None if pick(5, 1) is None else 100 * pick(5, 1), "{:.0f}")
put("hlFirstTryHi", None if pick(5, 2) is None else 100 * pick(5, 2), "{:.0f}")
# the realised share of dependent transactions against the nominal one (each point of a
# repetition has its own seed; the systems share it)
mixdev = [abs(100 * r["dependent"] / (r["committed"] + r["aborted"]) - r["point"]["dependency_pct"])
          for e in runs for rs in runs[e].values() for r in rs if r["point"]["dependency_pct"]]
put("hlMixDevMax", max(mixdev) if mixdev else None, "{:.1f}")
# Follow-up (--followup): the Gateway's re-endorsements off, experiments 11 to 13,
# against the same points with the default re-endorsements, experiments 1, 5 and 6.
# Same host, same seeds; vl3-r0 = cluster 3 with peer.shardLog.reserveConflictRetries 0.
good = lambda r: r["goodput_tps"]
cpu_attempt = lambda r: 1000 * peer_cpu(r) / sum(r["attempts"].values()) if peer_cpu(r) and r["attempts"] else None
cpu_commit = lambda r: 1000 * peer_cpu(r) / r["valid"] if peer_cpu(r) and r["valid"] else None
# experiments 11 to 13 come from --followup or from the campaign itself; their
# correctness checks are reported apart in either case
if not followup:
    fchecks = [c for c in checks if c[0].startswith(("e11-", "e12-", "e13-"))]
def seeded(e):
    """whether every benchmark record of experiment e carries its seed (runs from 2026-11-11 on)"""
    rs = [r for v in bench.get(e, {}).values() for r in v]
    return bool(rs) and all("seed" in r for r in rs)


if 11 in runs or 12 in runs or 13 in bench:
    out += ["## Experiments 11 to 13: the Gateway's re-endorsements off (peer.shardLog.reserveConflictRetries 0)", "",
            f"Results: `{followup or root}`. vl3 = cluster 3 with the default 2 re-endorsements (experiments 1, 5, 6 above); "
            "vl3-r0 = cluster 3 with none (experiments 11, 12, 13); same host. Experiments 11 and 12 replay the seeds of 1 and 5; "
            "experiments 6 and 13 run a fixed sequencer on one peer per organisation (the columns say vl3 for brevity)"
            + (" and replay the same seeds per repetition and workload." if seeded(6) and seeded(13) else
               ", and 13 runs its workloads in another order, so its clients' seeds differ from 6's."), "",
            "### With client retries (experiment 1 against 11)", "",
            "| transactions | stock commit (s) | vl3 commit (s) | vl3-r0 commit (s) | stock rejects/tx | vl3 rejects/tx | vl3-r0 rejects/tx | stock tput | vl3 tput | vl3-r0 tput |",
            "|---|---|---|---|---|---|---|---|---|---|"]
    rows = []
    for x in xs_of(11):
        sets = (runs[1].get(("stock", x), []), runs[1].get(("vl3", x), []), runs[11].get(("vl3", x), []))
        out.append(f"| {x} | " + " | ".join(fmt(*metric(rs, f), digits=d) for f, d in ((commit_s, 2), (rejects, 2), (tput, 1)) for rs in sets) + " |")
        rows.append([x] + [v for f in (commit_s, rejects, tput) for rs in sets for v in metric(rs, f)])
    write_csv("exp11_noretry.csv", ["transactions"] + [f"{l}_{k}{e}" for k in ("commit_s", "rejects", "tput")
                                                       for l in ("stock", "vl", "vl0") for e in ("", "_sd")], rows)
    out += ["", "### Each transaction sent once (experiment 5 against 12)", "",
            "| transactions | system | all (s) | committed (s) | aborted (s) | aborted share | tput (tx/s) |", "|---|---|---|---|---|---|---|"]
    rows = []
    for x in xs_of(12):
        sets = (("stock", runs[5].get(("stock", x), [])), ("vl3", runs[5].get(("vl3", x), [])), ("vl3-r0", runs[12].get(("vl3", x), [])))
        for l, rs in sets:
            out.append(f"| {x} | {l} | {fmt(*metric(rs, all_s))} | {fmt(*metric(rs, commit_s))} | {fmt(*metric(rs, abort_s))} | "
                       f"{fmt(*metric(rs, abort_share))} | {fmt(*metric(rs, tput), digits=1)} |")
        rows.append([x] + [v for f in (abort_share, abort_s, all_s, tput) for _, rs in sets for v in metric(rs, f)])
    write_csv("exp12_noretry.csv", ["transactions"] + [f"{l}_{k}{e}" for k in ("abort_share", "abort_s", "all_s", "tput")
                                                       for l in ("stock", "vl", "vl0") for e in ("", "_sd")], rows)
    out += ["", "### Contention and capacity (experiment 6 against 13; 30 s per workload)", "",
            "| hot | clients | stock goodput | vl3 goodput | vl3-r0 goodput | vl3-r0/stock | vl3 rejected attempts | vl3-r0 rejected attempts | "
            "vl3 peer CPU ms per attempt | vl3-r0 peer CPU ms per attempt | vl3 peer CPU ms per commit | vl3-r0 peer CPU ms per commit | vl3 p99 (s) | vl3-r0 p99 (s) |",
            "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    rows = []
    rej_share = lambda r: r["abort_rate"]
    p99 = lambda r: r["op_latency"]["p99_ms"] / 1000
    for hot, clients in sorted({(h, c) for (_, h, c) in bench[13]}, key=lambda k: (k[1], -k[0])):
        st, vl, z = (bench[6].get(("vanilla", hot, clients), []), bench[6].get(("vl", hot, clients), []),
                     bench[13].get(("vl", hot, clients), []))
        r0 = ratio(metric(z, good)[0], metric(st, good)[0])
        out.append(f"| {hot} | {clients} | {fmt(*metric(st, good), digits=1)} | {fmt(*metric(vl, good), digits=1)} | "
                   f"{fmt(*metric(z, good), digits=1)} | {fmt(r0)} | {fmt(*metric(vl, rej_share))} | {fmt(*metric(z, rej_share))} | "
                   f"{fmt(*metric(vl, cpu_attempt), digits=1)} | {fmt(*metric(z, cpu_attempt), digits=1)} | "
                   f"{fmt(*metric(vl, cpu_commit), digits=1)} | {fmt(*metric(z, cpu_commit), digits=1)} | "
                   f"{fmt(*metric(vl, p99))} | {fmt(*metric(z, p99))} |")
        rows.append([hot, clients] + [metric(rs, good)[0] for rs in (st, vl, z)] + [r0]
                    + [metric(rs, f)[0] for f in (rej_share, cpu_attempt, cpu_commit, p99) for rs in (vl, z)])
    write_csv("exp13_noretry.csv", ["hot", "clients", "stock", "vl", "vl0", "vl0_ratio", "vl_rejected", "vl0_rejected",
                                    "vl_cpu_ms_attempt", "vl0_cpu_ms_attempt", "vl_cpu_ms_commit", "vl0_cpu_ms_commit",
                                    "vl_p99_s", "vl0_p99_s"], rows)
    # the 64-client rows, for the contention chart beside exp6_hot64.csv
    write_csv("exp13_hot64.csv", ["hot", "stock", "vl", "vl0"], [[r[0], r[2], r[3], r[4]] for r in rows if r[1] == 64])
    bad_f = [c for c in fchecks if not c[2]]
    out += ["", f"Correctness of experiments 11 to 13 (included in the total below unless they came from --followup): {len(fchecks)} measured points; {sum(c[3] for c in fchecks)} account balances "
            f"checked on every peer; {len(bad_f)} with a failed check."] + [f"- FAILED: {c[0]} {c[1]}" for c in bad_f]
    out.append("")
z1 = lambda x, f: at(11, "vl3", x, f)
put("hlZeroCommit", z1(1000, commit_s))
put("hlZeroRej", z1(1000, rejects))
put("hlZeroTput", z1(1000, tput), "{:.1f}")
put("hlZeroTputSteady", z1(5000, tput), "{:.1f}")
put("hlZeroTputRatioSteady", ratio(z1(5000, tput), at(1, "stock", 5000, tput)), "{:.1f}")
put("hlZeroPnn", z1(1000, p99_s))
pooled12 = lambda f: metric([r for (l, _), rs in runs[12].items() if l == "vl3" for r in rs], f)[0]
v = pooled12(abort_share)
put("hlZeroAbortPct", None if v is None else 100 * v, "{:.0f}")
put("hlZeroAbortTime", pooled12(abort_s))
put("hlZeroAllTime", pooled12(all_s))
put("hlZeroNoRetryTput", pooled12(tput), "{:.1f}")
g13 = lambda hot, clients: metric(bench[13].get(("vl", hot, clients), []), good)[0]
for tag, hot, clients in (("Sixteen", 16, 64), ("Two", 2, 64), ("Cap", 4096, 256), ("Storm", 2, 256)):
    put(f"hlZeroSix{tag}", g13(hot, clients), "{:.1f}")
    put(f"hlZeroSix{tag}Ratio", ratio(g13(hot, clients), g6("vanilla", hot, clients)), "{:.2f}" if tag == "Cap" else "{:.1f}")
two0 = bench[13].get(("vl", 2, 64), [])
put("hlZeroSixTwoCpuPerAttempt", metric(two0, cpu_attempt)[0], "{:.1f}")
put("hlZeroSixTwoCpuPerCommit", metric(two0, cpu_commit)[0], "{:.0f}")
put("hlSixTwoCpuPerCommit", metric(two, cpu_commit)[0], "{:.0f}")
put("hlZeroSixTwoCores", mean_sd([peer_cpu(r) / r["seconds"] for r in two0 if peer_cpu(r)])[0], "{:.1f}")
put("hlZeroSixTwoRejectPct", mean_sd([100 * r["abort_rate"] for r in two0])[0], "{:.0f}")
put("hlZeroSixPnn", metric(two0, lambda r: r["op_latency"]["p99_ms"] / 1000)[0], "{:.1f}")
put("hlZeroSixTwoGaveUp", metric(two0, lambda r: r.get("gave_up"))[0], "{:.0f}")
put("hlFollowPoints", len(fchecks) if fchecks else None, "{}")
put("hlFollowBalances", sum(c[3] for c in fchecks) if fchecks else None, "{:,}")
macros["hlFollowBalances"] = macros["hlFollowBalances"].replace(",", "\\,")
put("hlFollowFailedChecks", len([c for c in fchecks if not c[2]]) if fchecks else None, "{}")
put("hlPoints", len(checks), "{}")
put("hlBalances", sum(c[3] for c in checks), "{:,}")
macros["hlBalances"] = macros["hlBalances"].replace(",", "\\,")
# a run whose checks fail keeps what it measured as <name>.failed.json (scripts/vl_experiments.sh)
failed_runs = sorted(os.path.basename(p) for p in glob.glob(os.path.join(root, "e*.failed.json")))
put("hlFailedRuns", len(failed_runs), "{}")
put("hlFailedChecks", len([c for c in checks if not c[2]]) + len(failed_runs), "{}")
with open(os.path.join(csv_dir, "headline.tex"), "w") as f:
    f.write("% written by hf/scripts/vl_experiments_analyze.py; do not edit\n")
    for k, v in macros.items():
        f.write(f"\\providecommand{{\\{k}}}{{}}\\renewcommand{{\\{k}}}{{{v}}}\n")

bad = [c for c in checks if not c[2]]
out += ["## Correctness", "",
        f"{len(checks)} measured points; {sum(c[3] for c in checks)} account balances checked on every peer; "
        f"{len(bad)} with a failed check (balances, conservation or equal commit hashes; "
        + ("the failover runs check all three on the surviving peers)." if seeded(7) else
           "the failover runs check balances and conservation on the surviving peers).")]
for c in bad:
    out.append(f"- FAILED: {c[0]} {c[1]}")
out += [f"- FAILED RUN (kept as {f}): a check failed; see its log" for f in failed_runs]
open(os.path.join(root, "summary.md"), "w").write("\n".join(out) + "\n")
print("\n".join(out))
