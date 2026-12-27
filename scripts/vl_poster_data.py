#!/usr/bin/env python3
#
# Copyright the Hyperledger Fabric contributors. All rights reserved.
#
# SPDX-License-Identifier: Apache-2.0
#
"""Writes the poster's chart data for the four-machine campaign, from its result files and
the analysis outputs (vl_four_machine_analyze.py, vl_compare_campaigns.py must run first).

  python3 vl_poster_data.py <four-machine results dir> <poster data dir>

  fm_e1.csv         transactions -> throughput (mean, sd) of stock Fabric, VL-3 (lease), VL-3 Raft
  fm_e6.csv         hot accounts (64 clients) -> goodput of stock, lease, Raft; lease/stock ratio
  fm_failover.csv   second -> committed transfers/s (mean over repetitions) of stock, lease, Raft
  fm_e2.csv         dependent share (%) -> throughput (mean, sd) of stock Fabric, VL-3, VL-1
  fm_campaigns.csv  point -> proposal/stock ratio of medians on one, two and four machines
"""
import csv
import glob
import json
import os
import re
import sys

RES, OUT = sys.argv[1], sys.argv[2]
AN = os.path.join(RES, "analysis")


def rows(name):
    return list(csv.DictReader(open(os.path.join(AN, name))))


def write(name, header, data):
    with open(os.path.join(OUT, name), "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(header)
        w.writerows(data)


# experiment 1 (stock, VL-3) and 14 (VL-3 Raft), throughput against transactions
e1, e14 = rows("e1.csv"), rows("e14.csv")
pick = lambda rs, sysname: {int(r["Transactions"]): (float(r["Throughput (tx/s) mean"]), float(r["Throughput (tx/s) sd"]))
                            for r in rs if r["system"] == sysname}
stock, vl3, raft = pick(e1, "Stock Fabric"), pick(e1, "VL-3"), pick(e14, "VL-3 Raft")
write("fm_e1.csv", ["txs", "stock", "stock_sd", "vl", "vl_sd", "raft", "raft_sd"],
      [[x, *stock[x], *vl3[x], *raft[x]] for x in sorted(stock)])

# experiment 6 and 15, goodput at 64 clients
g = {}
for name in ("e6.csv", "e15.csv"):
    for r in rows(name):
        if int(r["clients"]) == 64:
            g[(r["system"], int(r["hot"]))] = float(r["goodput mean"])
hots = [4096, 128, 16, 2]
write("fm_e6.csv", ["hot", "stock", "lease", "raft", "ratio"],
      [[h, g[("Stock", h)], g[("Lease (elected)", h)], g[("Raft", h)], round(g[("Lease (elected)", h)] / g[("Stock", h)], 1)]
       for h in hots])

# experiments 7 and 16, mean timelines
tl = {}
for mode, e in (("vanilla", 7), ("vl-leased", 7), ("vl-raft", 16)):
    runs = [json.load(open(f))[0]["timeline"] for f in sorted(glob.glob(os.path.join(RES, f"e{e}-{mode}-r*.json")))
            if re.fullmatch(rf"e{e}-{mode}-r\d+\.json", os.path.basename(f))]
    n = min(len(r) for r in runs)
    tl[mode] = [sum(r[i] for r in runs) / len(runs) for i in range(n)]
n = min(len(v) for v in tl.values())
write("fm_failover.csv", ["t", "stock", "lease", "raft"],
      [[i, round(tl["vanilla"][i], 2), round(tl["vl-leased"][i], 2), round(tl["vl-raft"][i], 2)] for i in range(n)])

# experiment 2: throughput against the share of dependent transactions (stock, VL-3, VL-1)
e2 = rows("e2.csv")
dep = lambda sysname: {int(r["Dependent transactions (%)"]): (float(r["Throughput (tx/s) mean"]), float(r["Throughput (tx/s) sd"]))
                       for r in e2 if r["system"] == sysname}
d_stock, d_vl3, d_vl1 = dep("Stock Fabric"), dep("VL-3"), dep("VL-1")
write("fm_e2.csv", ["dep", "stock", "stock_sd", "vl", "vl_sd", "vl1", "vl1_sd"],
      [[x, *d_stock[x], *d_vl3[x], *d_vl1[x]] for x in sorted(d_stock)])

# the proposal's advantage on one, two and four machines (ratios of medians, vl_compare_campaigns.py)
cmp = {}
for line in open(os.path.join(AN, "headline-cmp.tex")):
    m = re.search(r"\\renewcommand\{\\hl(Cmp[A-Za-z]+)\}\{([0-9.]+)\}", line)
    if m:
        cmp[m[1]] = float(m[2])
points = [("dep40", "CmpVLThreeOneZeroZeroZeroTx", "CmpStockFabricOneZeroZeroZeroTx"),
          ("hot16", "CmpLeaseOneSixHotSixFourClients", "CmpStockOneSixHotSixFourClients"),
          ("hot2", "CmpLeaseTwoHotSixFourClients", "CmpStockTwoHotSixFourClients")]
write("fm_campaigns.csv", ["point", "one", "two", "four"],
      [[p, *(round(cmp[a + t] / cmp[b + t], 1) for t in ("One", "Two", "Four"))] for p, a, b in points])
print(f"wrote fm_e1.csv, fm_e2.csv, fm_e6.csv, fm_failover.csv, fm_campaigns.csv to {OUT}")
