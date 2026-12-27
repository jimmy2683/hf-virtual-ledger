#!/usr/bin/env python3
#
# Copyright the Hyperledger Fabric contributors. All rights reserved.
#
# SPDX-License-Identifier: Apache-2.0
#
"""Per run of a distributed campaign, from the nodes' logs (<logs>/<run>.nodes.tar.gz):
how long after the Raft leader created a block each orderer wrote it, and which orderer
each peer fetched its blocks from.

  python3 vl_orderer_lag.py <logs dir> <output.csv> [address=name ...]

Each address=name maps a machine's IP address (as it appears in the peers' logs) to its
name; the machines' addresses must be IP addresses, not host names, or peers_fetching
cannot be attributed.

A peer fetches blocks from one orderer it picks at random; if that orderer writes blocks
late, the peer commits them late. Columns: run, orderer, its host, blocks, p50/p90/max
seconds from creation to written, and peers_fetching (how many peers' first block
receiver used it).
"""
import csv
import datetime as dt
import glob
import os
import re
import statistics
import sys
import tarfile

LOGS, OUT = sys.argv[1], sys.argv[2]
HOSTS = dict(a.split("=", 1) for a in sys.argv[3:]) or {
    "192.168.50.59": "vedan", "192.168.50.54": "varuna", "192.168.161.119": "ocs"}
ANSI = re.compile(r"\x1b\[[0-9;]*m")


def ts(line):
    return dt.datetime.strptime(line[11:23], "%H:%M:%S.%f")


rows = []
for path in sorted(glob.glob(os.path.join(LOGS, "*.nodes.tar.gz"))):
    run = os.path.basename(path)[: -len(".nodes.tar.gz")]
    created, written, host_of, fetch = {}, {}, {}, {}
    with tarfile.open(path) as tar:
        for m in tar.getmembers():
            if not m.isfile():
                continue
            node = os.path.basename(m.name)[:-4]
            machine = m.name.split("/")[-2]
            text = tar.extractfile(m).read().decode(errors="replace")
            if node.startswith("OrdererOrg."):
                host_of[node] = machine
                for line in text.splitlines():
                    if "testchannel" not in line:
                        continue
                    line = ANSI.sub("", line)
                    c = re.search(r"Created block \[(\d+)\]", line)
                    if c:
                        created[int(c[1])] = ts(line)
                    w = re.search(r"Writing block \[(\d+)\]", line)
                    if w:
                        written.setdefault(node, {})[int(w[1])] = ts(line)
            else:
                f = re.search(r"BlockReceiver starting channel=testchannel orderer-address=([0-9.]+):(\d+)", ANSI.sub("", text))
                if f:
                    fetch[node] = HOSTS.get(f[1], f[1])
    for node, blocks in sorted(written.items()):
        lags = sorted((t - created[b]).total_seconds() for b, t in blocks.items() if b in created)
        if not lags:
            continue
        machine = host_of.get(node, "?")
        rows.append([run, node, machine, len(lags), round(statistics.median(lags), 3),
                     round(lags[int(0.9 * (len(lags) - 1))], 3), round(lags[-1], 3),
                     sum(1 for h in fetch.values() if h == machine)])

with open(OUT, "w", newline="") as fh:
    w = csv.writer(fh)
    w.writerow(["run", "orderer", "host", "blocks", "lag_p50_s", "lag_p90_s", "lag_max_s", "peers_fetching"])
    w.writerows(rows)
print(f"wrote {OUT}: {len(rows)} rows from {len(set(r[0] for r in rows))} runs")
