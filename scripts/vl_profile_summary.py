#!/usr/bin/env python3
#
# Copyright the Hyperledger Fabric contributors. All rights reserved.
#
# SPDX-License-Identifier: Apache-2.0
#
# Summarises the CPU profiles taken by integration/vlbench (VL_BENCH_PROFILE): for the leader
# peer (Org1.peer0, the fixed sequencer in the benchmark's "vl" mode, also a gateway and an
# endorser) the total CPU and the cumulative time of the main components.
#
#   vl_profile_summary.py <profiles-dir> [--csv-dir DIR]
#
# <profiles-dir>/<tag>/ holds <mode>-Org1.peer0-hot<h>-clients<c>.pprof and result.json for
# tag vanilla, vl and vl-r0 (re-endorsements off). Writes <csv-dir>/profile.csv and
# <csv-dir>/headline-prof.tex (\hlProf... macros). Needs `go tool pprof`.
import glob
import json
import os
import re
import subprocess
import sys

root = sys.argv[1]
csv_dir = sys.argv[sys.argv.index("--csv-dir") + 1] if "--csv-dir" in sys.argv else root
COMPONENTS = {  # name -> regex of the function whose cumulative time is the component's
    "verify": r"^crypto/ecdsa\.Verify$",
    "reserve": r"^github\.com/hyperledger/fabric/internal/peer/shardlog\.verifyReservation$",
    "endorser": r"^github\.com/hyperledger/fabric/core/endorser\.\(\*Endorser\)\.ProcessProposal$",
    "gateway": r"^github\.com/hyperledger/fabric/internal/pkg/gateway\.\(\*Server\)\.Endorse$",
    "chaincode": r"^github\.com/hyperledger/fabric/core/chaincode\.\(\*ChaincodeSupport\)\.Execute$",
    "gc": r"^runtime\.gcBgMarkWorker$",
}


def profile(path):
    out = subprocess.run(["go", "tool", "pprof", "-top", "-cum", "-nodecount=2000", path],
                         capture_output=True, text=True, check=True).stdout
    m = re.search(r"Duration: ([\d.]+)s, Total samples = ([\d.]+)(ms|s)", out)
    dur, total = float(m[1]), float(m[2]) / (1000 if m[3] == "ms" else 1)
    comp = {k: 0.0 for k in COMPONENTS}
    for line in out.splitlines():
        f = line.split()
        if len(f) < 6 or not re.match(r"^[\d.]+(ms|s)$", f[3]):
            continue
        cum = float(f[3][:-2]) / 1000 if f[3].endswith("ms") else float(f[3][:-1])
        name = " ".join(f[5:])
        for k, rx in COMPONENTS.items():
            if re.match(rx, name) and comp[k] == 0.0:
                comp[k] = cum
    return dur, total, comp


rows, macros = [], {}
for tag, mtag in (("vanilla", "Stock"), ("vl", "VL"), ("vl-r0", "Zero")):
    files = glob.glob(os.path.join(root, tag, "*-Org1.peer0-hot*-clients*.pprof"))
    if not files:
        continue
    dur, total, comp = profile(files[0])
    res = json.load(open(os.path.join(root, tag, "result.json")))[0]
    good = res["goodput_tps"]
    rows.append([tag, dur, total, total / dur, good] + [comp[k] for k in COMPONENTS])
    macros[f"hlProf{mtag}Cores"] = f"{total / dur:.1f}"
    macros[f"hlProf{mtag}Goodput"] = f"{good:.1f}"
    macros[f"hlProf{mtag}CpuPerCommit"] = f"{1000 * total / (good * dur):.0f}" if good else "?"
    for k in COMPONENTS:
        macros[f"hlProf{mtag}{k.capitalize()}Pct"] = f"{100 * comp[k] / total:.0f}"
with open(os.path.join(csv_dir, "profile.csv"), "w") as f:
    f.write("tag,duration_s,cpu_s,cores,goodput_tps," + ",".join(f"{k}_s" for k in COMPONENTS) + "\n")
    for r in rows:
        f.write(",".join(f"{v:.3f}" if isinstance(v, float) else str(v) for v in r) + "\n")
with open(os.path.join(csv_dir, "headline-prof.tex"), "w") as f:
    f.write("% written by hf/scripts/vl_profile_summary.py; do not edit\n")
    for k, v in macros.items():
        f.write(f"\\providecommand{{\\{k}}}{{}}\\renewcommand{{\\{k}}}{{{v}}}\n")
for r in rows:
    print(r[0], f"cpu {r[2]:.1f}s over {r[1]:.0f}s = {r[3]:.2f} cores, goodput {r[4]:.1f}/s, ms CPU per commit "
          f"{1000 * r[2] / (r[4] * r[1]):.0f}" if r[4] else "", {k: f"{100 * v / r[2]:.0f}%" for k, v in zip(COMPONENTS, r[5:])})
