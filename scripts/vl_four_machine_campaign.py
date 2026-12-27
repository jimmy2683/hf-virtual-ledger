#!/usr/bin/env python3
#
# Copyright the Hyperledger Fabric contributors. All rights reserved.
#
# SPDX-License-Identifier: Apache-2.0
#
"""Four-machine campaign: every run is a multi-organisation Fabric network spread over
three servers, driven from this machine, which runs the clients.

  vedan   Org1's peers and orderer 1
  varuna  Org2's peers and orderer 2
  ocs     orderer 3
  here    the clients (the test process) and this driver

Every node listens on its own machine's network address; nodes and clients talk over
the real network, with no delay added and no tunnel (integration/vlbench/
distributed_test.go). Runs proceed in parallel lanes: each lane runs one network at a
time, with its own ports, its own CPUs on vedan and varuna (taskset) and its own SSH
connections; jobs are taken longest first.

Environment:
  BIN            the test binary (CGO_ENABLED=0)
  BUILD_SERVER   address of a running build server (VL_BENCH_SERVE_BUILDS)
  OUT, LOGS      results and logs directories
  LANES, REPS    parallel lanes (default 1: one network at a time), repetitions (default 5)
  VL_HOSTS_FILE  JSON list of the machines (default: vedan and varuna)
  VL_ORGS        2 (default) or 3 organisations, passed to every run
  EXPERIMENTS    which experiments (default all: 1-7, 9-16)
  ASKPASS        a program printing $VEDAN_PW, used to open password connections
  VL_PW_<host>   the password of a host that needs one (never written anywhere)
"""
import os
import queue
import re
import shutil
import signal
import subprocess
import sys
import tarfile
import threading
import time

import json

# the machines: name, user@address, node patterns, CPU threads available to the lanes (None: no pinning).
# VL_HOSTS_FILE names a JSON list of {"name", "target", "nodes", "cpus"} to use instead, e.g. cloud servers
# (hosts.cloud.example.json); the default is the university servers, ocs no longer used.
HOSTS = [
    ("vedan", "cs23btech11023@192.168.50.59", "OrdererOrg.orderer1,Org1.*", list(range(0, 48))),
    ("varuna", "cs23btech11048@192.168.50.54", "OrdererOrg.orderer2,OrdererOrg.orderer3,Org2.*",
     list(range(32, 64)) + list(range(96, 112))),
]
if os.environ.get("VL_HOSTS_FILE"):
    HOSTS = [(h["name"], h["target"], h["nodes"], h.get("cpus")) for h in json.load(open(os.environ["VL_HOSTS_FILE"]))]
HERE = os.path.dirname(os.path.abspath(__file__))
VLBENCH = os.path.join(HERE, "..", "integration", "vlbench")
BIN = os.environ["BIN"]
BUILD_SERVER = os.environ["BUILD_SERVER"]
OUT = os.environ["OUT"]
LOGS = os.environ["LOGS"]
LANES = int(os.environ.get("LANES", "1"))  # one network at a time unless asked
REPS = int(os.environ.get("REPS", "5"))
# PRESET=icdcs: the design an independent methodological review chose for the cloud campaign (2026-12-14):
# fewer points where a curve is flat, experiments 4, 9, 10 and 11 cut, and new experiments 21-24:
#   21  open-loop curves: offered rate (10 log-spaced rates per curve, 60 s each, in-flight cap 1024) on 4096,
#       16 and 2 hot accounts; stock, lease, Raft
#   22  block-time sweep: 100 ms to 2 s on 2 and 16 hot accounts (64 clients) and 4096 (256 clients), 60 s each
#   23  stock Fabric with tuned clients (exponential backoff): experiment 6's workloads and the 16-hot curve
#   24  repetitions 6-10 of experiment 2 at 0% and 40% dependency (small effects need more samples)
PRESET = os.environ.get("PRESET", "")
if PRESET not in ("", "icdcs"):
    sys.exit(f"unknown PRESET {PRESET}")
DEFAULT_EXPERIMENTS = "1 2 3 5 6 7 12 13 14 15 16 21 22 23 24" if PRESET == "icdcs" else "1 2 3 4 5 6 7 9 10 11 12 13 14 15 16"
EXPERIMENTS = [int(e) for e in os.environ.get("EXPERIMENTS", DEFAULT_EXPERIMENTS).split()]
ASKPASS = os.environ.get("ASKPASS", "")
CM = os.path.expanduser("~/.ssh/cm")
PORT_BASE, PORT_STRIDE = 21000, 100
os.makedirs(OUT, exist_ok=True)
os.makedirs(LOGS, exist_ok=True)

log_lock = threading.Lock()


def log(msg):
    line = time.strftime("%H:%M:%S ") + msg
    with log_lock:
        print(line, flush=True)
        with open(os.path.join(OUT, "campaign.log"), "a") as f:
            f.write(line + "\n")


# --- the experiments ------------------------------------------------------------------

TXS = (1000, 5000) if PRESET == "icdcs" else (1000, 2500, 5000, 7500, 10000)  # experiment 1's curve is flat


def txs_points(retry, txs=None):
    return ";".join(f"txs={t},dep=40,threads=32,retry={retry}" for t in (txs or TXS))


DEP_POINTS = ";".join(f"txs=1000,dep={d},threads=32" for d in (0, 20, 40, 60, 80, 100))
THREAD_POINTS = ";".join(f"txs=1000,dep=40,threads={t}" for t in
                         ((1, 8, 32, 128) if PRESET == "icdcs" else (1, 2, 4, 8, 16, 32, 64, 128)))


def log_rates(lo, hi, n=10):
    """n offered rates from lo to hi per second, evenly spaced on a log scale"""
    return [round(lo * (hi / lo) ** (i / (n - 1)), 2) for i in range(n)]


OPEN_LOOP = {4096: log_rates(50, 1000), 16: log_rates(5, 200), 2: log_rates(1, 64)}


def open_curve(hot, cap=1024):
    return ";".join(f"hot={hot},clients={cap},rate={r:g}" for r in OPEN_LOOP[hot])


SWEEP = "hot=2,clients=64;hot=16,clients=64;hot=4096,clients=256"
BLOCK_TIMES = ("100ms", "250ms", "500ms", "1s", "2s")
BASE = "txs=1000,dep=40,threads=32,retry=1"
HOT_POINTS = ";".join(f"txs=1000,dep=40,threads=32,hot={h}" for h in (1, 16, 256))
W6 = ("hot=4096,clients=1;hot=4096,clients=64;hot=128,clients=64;hot=16,clients=64;hot=2,clients=64;"
      "hot=4096,clients=256;hot=2,clients=256;hot=4096,clients=512;hot=2,clients=512")
W13 = "hot=16,clients=64;hot=2,clients=64;hot=4096,clients=256;hot=2,clients=256;hot=4096,clients=512;hot=2,clients=512"


def jobs():
    """(name, env, focus, estimated seconds) for every run"""
    out = []
    for r in range(1, REPS + 1):
        seed, bseed = 1000 * r + 1, 1000000 * r

        def exp(e, system, cluster, peers, points, est, **extra):
            name = f"e{e}-{system}-c{cluster}-r{r}"
            env = dict(VL_EXP_SYSTEM=system, VL_EXP_CLUSTER=str(cluster), VL_EXP_PEERS=str(peers), VL_EXP_POINTS=points,
                       VL_EXP_SEED=str(seed), VL_EXP_LABEL=name, VL_EXP_OUT=os.path.join(OUT, name + ".json.tmp"), **extra)
            out.append((name, env, "experiments", est))

        def bench(e, mode, est, tag="", **extra):
            name = f"e{e}-{tag + '-' if tag else ''}{mode}-r{r}"
            env = dict(VL_BENCH_MODE=mode, VL_BENCH_SEED=str(bseed), VL_BENCH_LABEL=name,
                       VL_BENCH_OUT=os.path.join(OUT, name + ".json.tmp"), **extra)
            out.append((name, env, "", est))

        three = [("vanilla", 0), ("vl", 1), ("vl", 3)]
        icdcs = PRESET == "icdcs"
        trio = ("vanilla", "vl-leased", "vl-raft")  # stock, lease, Raft
        for e in EXPERIMENTS:
            if e == 1:
                for s, c in three:
                    exp(1, s, c, 2, txs_points(1), 2200 if s == "vanilla" else 650)
            elif e == 2:
                for s, c in ([("vanilla", 0), ("vl", 3), ("vl-raft", 3)] if icdcs else three):
                    exp(2, s, c, 2, DEP_POINTS, 700 if s == "vanilla" else 300)
            elif e == 3:
                for s, c in ([("vanilla", 0), ("vl", 3)] if icdcs else three):
                    exp(3, s, c, 2, THREAD_POINTS, 2100)
            elif e == 4:
                for s, c in [("vanilla", 0), ("vl", 1), ("vl", 3), ("vl", 5), ("vl", 7), ("vl", 9)]:
                    exp(4, s, c, 5, BASE, 250)
            elif e == 5:
                for s, c in three:
                    exp(5, s, c, 2, txs_points(0, (5000,) if icdcs else None), 800 if s == "vanilla" else 650)
            elif e == 6:
                for m in ("vanilla", "vl", "vl-leased"):
                    bench(6, m, 400, VL_BENCH_WORKLOADS=W6, VL_BENCH_DURATION="30s")
            elif e == 7:
                for m in ("vanilla", "vl-leased"):
                    bench(7, m, 250, VL_BENCH_FAILOVER="1", VL_BENCH_DURATION="120s")
            elif e == 9:
                for s, c in [("vanilla", 0), ("vl", 3)]:
                    exp(9, s, c, 2, BASE, 400, VL_BENCH_BATCH="2s")
            elif e == 10:
                for s, c in [("vanilla", 0), ("vl", 3)]:
                    exp(10, s, c, 2, HOT_POINTS, 700 if s == "vanilla" else 300)
            elif e == 11:
                exp(11, "vl", 3, 2, txs_points(1), 650, VL_BENCH_RESERVE_RETRIES="0")
            elif e == 12:
                exp(12, "vl", 3, 2, txs_points(0, (5000,) if icdcs else None), 650, VL_BENCH_RESERVE_RETRIES="0")
            elif e == 13:
                bench(13, "vl", 300, VL_BENCH_WORKLOADS=W13, VL_BENCH_DURATION="30s", VL_BENCH_RESERVE_RETRIES="0")
            elif e == 14:  # stock Fabric and the lease mode at these points: experiment 1, same repetition
                exp(14, "vl-raft", 3, 2, txs_points(1), 650)
            elif e == 15:  # stock, fixed and lease at these workloads: experiment 6
                bench(15, "vl-raft", 400, VL_BENCH_WORKLOADS=W6, VL_BENCH_DURATION="30s")
            elif e == 16:  # stock and lease failover: experiment 7
                bench(16, "vl-raft", 250, VL_BENCH_FAILOVER="1", VL_BENCH_DURATION="120s")
            elif e == 21:
                for hot in OPEN_LOOP:
                    for m in trio:
                        bench(21, m, 900, tag=f"hot{hot}", VL_BENCH_WORKLOADS=open_curve(hot), VL_BENCH_DURATION="60s")
            elif e == 22:
                for bt in BLOCK_TIMES:
                    for m in trio:
                        bench(22, m, 300, tag=f"b{bt}", VL_BENCH_WORKLOADS=SWEEP, VL_BENCH_DURATION="60s", VL_BENCH_BATCH=bt)
            elif e == 23:
                bench(23, "vanilla", 400, tag="w6", VL_BENCH_WORKLOADS=W6, VL_BENCH_DURATION="30s", VL_BENCH_BACKOFF="exp")
                bench(23, "vanilla", 900, tag="hot16", VL_BENCH_WORKLOADS=open_curve(16), VL_BENCH_DURATION="60s",
                      VL_BENCH_BACKOFF="exp")
            elif e == 24:
                pass  # repetitions 6-10 below
            else:
                sys.exit(f"unknown experiment {e}")
    if 24 in EXPERIMENTS:  # experiment 2's small effects (0% and 40% dependency) get 5 more repetitions
        for r in range(REPS + 1, REPS + 6):
            for s, c in (("vanilla", 0), ("vl", 3), ("vl-raft", 3)):
                name = f"e24-{s}-c{c}-r{r}"
                env = dict(VL_EXP_SYSTEM=s, VL_EXP_CLUSTER=str(c), VL_EXP_PEERS="2",
                           VL_EXP_POINTS="txs=1000,dep=0,threads=32;txs=1000,dep=40,threads=32",
                           VL_EXP_SEED=str(1000 * r + 1), VL_EXP_LABEL=name, VL_EXP_OUT=os.path.join(OUT, name + ".json.tmp"))
                out.append((name, env, "experiments", 300))
    return out


# --- connections ----------------------------------------------------------------------

def cpath(lane, host):
    return os.path.join(CM, f"L{lane}-{host}")


def opts(lane, host):
    return ["-o", f"ControlPath={cpath(lane, host)}", "-o", "BatchMode=yes"]


def connected(lane, name, target):
    """the lane's master connection to a host, reopened if it dropped"""
    check = ["ssh", "-o", f"ControlPath={cpath(lane, name)}", "-O", "check", target]
    for attempt in range(20):
        if subprocess.run(check, capture_output=True).returncode == 0:
            return True
        pw = os.environ.get("VL_PW_" + name)
        env = dict(os.environ)
        cmd = ["ssh", "-o", f"ControlPath={cpath(lane, name)}", "-o", "ControlMaster=yes", "-o", "ControlPersist=yes",
               "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=8", "-o", "ConnectTimeout=10"]
        if pw:
            env.update(VEDAN_PW=pw, SSH_ASKPASS=ASKPASS, SSH_ASKPASS_REQUIRE="force", DISPLAY=":0")
            cmd += ["-o", "PreferredAuthentications=password,keyboard-interactive", "-o", "PubkeyAuthentication=no"]
        else:
            cmd += ["-o", "BatchMode=yes"]
        subprocess.run(cmd + ["-fN", target], env=env, stdin=subprocess.DEVNULL, capture_output=True, start_new_session=True)
        if subprocess.run(check, capture_output=True).returncode == 0:
            return True
        time.sleep(15)
    return False


def lane_cpus(lane, threads):
    if LANES == 1:
        return ",".join(str(c) for c in threads)
    per = len(threads) // LANES
    assert per >= 1, f"{LANES} lanes but only {len(threads)} CPU threads to share"
    return ",".join(str(c) for c in threads[lane * per:(lane + 1) * per])


# --- running a job --------------------------------------------------------------------

def cleanup(lane, logfile):
    """stop and remove whatever a run that did not finish left on the servers"""
    try:
        text = open(logfile, errors="replace").read()
    except OSError:
        return
    for d in sorted(set(re.findall(r"/var/tmp/vldist/vl[a-z]*\d+", text))):
        pattern = "[/]" + d[1:] + "/"
        for name, target, _, _ in HOSTS:
            subprocess.run(["ssh", *opts(lane, name), target, f"pkill -KILL -f '{pattern}'; sleep 1"], capture_output=True)
            subprocess.run(["ssh", *opts(lane, name), target, f"rm -rf '{d}'"], capture_output=True)
        shutil.rmtree(d, ignore_errors=True)


def run(lane, job):
    name, jenv, focus, est = job
    result = os.path.join(OUT, name + ".json")
    if os.path.exists(result) and os.path.getsize(result) > 0:
        return True
    for name_, target, _, _ in HOSTS:
        if not connected(lane, name_, target):
            log(f"L{lane} FAILED {name}: no connection to {name_}")
            return False
    keep = os.path.join(LOGS, "nodes-tmp", name)
    shutil.rmtree(keep, ignore_errors=True)
    env = dict(os.environ)
    for k in list(env):
        if k.startswith("VL_PW_"):
            del env[k]
    env.update(CGO_ENABLED="0", TMPDIR="/var/tmp/vldist", VL_BENCH_BUILD_SERVER=BUILD_SERVER,
               VL_BENCH_PORT_BASE=str(PORT_BASE + PORT_STRIDE * lane), VL_DIST_ORDERERS="3", VL_DIST_KEEP_LOGS=keep,
               VL_DIST_HOSTS=";".join(f"{n}={t}" for n, t, _, _ in HOSTS))
    for n, t, nodes, threads in HOSTS:
        env["VL_DIST_NODES_" + n] = nodes
        env["VL_DIST_SSH_" + n] = " ".join(opts(lane, n))
        if threads:
            env["VL_DIST_CPUS_" + n] = lane_cpus(lane, threads)
    env.update(jenv)
    args = [BIN, "-test.timeout", "0", "-ginkgo.timeout", "4h", "-ginkgo.v"]
    if focus:
        args += ["-ginkgo.focus", focus]
    logfile = os.path.join(LOGS, name + ".log")
    log(f"L{lane} run {name}")
    t0 = time.time()
    with open(logfile, "w") as lf:
        p = subprocess.Popen(args, cwd=VLBENCH, env=env, stdout=lf, stderr=subprocess.STDOUT, start_new_session=True)
        try:
            rc = p.wait(timeout=max(3 * est, 1800))
        except subprocess.TimeoutExpired:
            log(f"L{lane} TIMEOUT {name}; interrupting it")
            os.killpg(p.pid, signal.SIGINT)
            try:
                p.wait(timeout=120)
            except subprocess.TimeoutExpired:
                os.killpg(p.pid, signal.SIGKILL)
                p.wait()
            rc = -1
    tmp = os.path.join(OUT, name + ".json.tmp")
    ok = rc == 0 and os.path.exists(tmp) and os.path.getsize(tmp) > 0
    if ok:
        os.replace(tmp, result)
    elif os.path.exists(tmp):
        os.replace(tmp, os.path.join(OUT, name + ".failed.json"))
    if not ok:
        cleanup(lane, logfile)
    # keep the logs compressed
    subprocess.run(["gzip", "-f", logfile])
    if os.path.isdir(keep):
        with tarfile.open(os.path.join(LOGS, name + ".nodes.tar.gz"), "w:gz") as tar:
            tar.add(keep, arcname=name)
        shutil.rmtree(keep, ignore_errors=True)
    log(f"L{lane} {'done' if ok else 'FAILED'} {name} in {time.time() - t0:.0f}s (rc {rc})")
    return ok


def main():
    all_jobs = jobs()
    todo = [j for j in all_jobs if not os.path.exists(os.path.join(OUT, j[0] + ".json"))]
    if LANES == 1:
        # one network at a time: a seeded random order, so no system always runs first or last
        import random
        random.Random(int(os.environ.get("ORDER_SEED", "1"))).shuffle(todo)
    else:
        todo.sort(key=lambda j: -j[3])  # longest first
    log(f"campaign: {len(all_jobs)} runs, {len(todo)} to do, {LANES} lanes, estimated "
        f"{sum(j[3] for j in todo) / 3600:.1f} h of runs")
    q = queue.Queue()
    for j in todo:
        q.put((j, 0))
    pending = threading.Semaphore(0)
    lock = threading.Lock()
    left = [len(todo)]

    def worker(lane):
        time.sleep(8 * lane)  # staggered: the servers see one start-up at a time at first
        while True:
            with lock:
                if left[0] == 0:
                    return
            try:
                job, tries = q.get(timeout=5)
            except queue.Empty:
                continue
            ok = run(lane, job)
            if not ok and tries == 0:
                log(f"L{lane} will retry {job[0]}")
                q.put((job, 1))
                continue
            with lock:
                left[0] -= 1

    threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(LANES)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    failed = [j[0] for j in all_jobs if not os.path.exists(os.path.join(OUT, j[0] + ".json"))]
    # how late each orderer wrote blocks and which orderer each peer fetched them from, per run
    os.makedirs(os.path.join(OUT, "analysis"), exist_ok=True)
    addr = [f"{t.split('@')[-1]}={n}" for n, t, _, _ in HOSTS]
    subprocess.run([sys.executable, os.path.join(HERE, "vl_orderer_lag.py"), LOGS,
                    os.path.join(OUT, "analysis", "orderer-lag.csv"), *addr])
    log(f"campaign finished; {len(all_jobs) - len(failed)} of {len(all_jobs)} runs done" +
        (f"; missing: {' '.join(failed)}" if failed else ""))


if __name__ == "__main__":
    main()
