#!/bin/bash
# Start the campaign on vedan: three repetitions at once, each on its own cores of socket 0,
# with its own ports and its own temporary directory in memory (/dev/shm, tmpfs), like the
# laptop's /tmp. Usage: launch_lanes.sh <results dir>
set -e
R=$1
mkdir -p "$R"
rm -f "$R"/lane-r*.out "$R"/e*-r[123].log
cat > "$R/HOST" <<EOT
host: vedan.iith.ac.in, 2 x Intel Xeon E5-2690 v4 (2 x 14 cores, 56 threads), 188 GiB; $(uname -sr); $($HOME/sdk/go1.27.0/bin/go version | cut -d" " -f3-)
started: $(date -Iseconds)
code: the laptop working tree (COMMIT 5f16a1f plus the uncommitted changes of auditlog Entries 24-34 and the
VL_BENCH_PORT_BASE / REP_LIST harness options), copied with rsync.
layout: three repetitions run at the same time, one process each, on separate cores of socket 0 (4 cores and
their hyper-threads each, the size of the laptop CPU): r1 on CPUs 0-3,28-31 (ports from 30000), r2 on 4-7,32-35
(31000), r3 on 8-11,36-39 (32000). Ledgers and temporary files in /dev/shm (tmpfs), as on the laptop, whose
/tmp is tmpfs. Socket 1 is used for the test suites and the two-machine runs. The server is shared with other
users; their load at the start was about 1 thread.
EOT
echo 5f16a1f > "$R/COMMIT"
cd "$HOME/workspace/hf"
for lane in "1 0-3,28-31 30000" "2 4-7,32-35 31000" "3 8-11,36-39 32000"; do
	set -- $lane
	mkdir -p "/dev/shm/vl-r$1"
	setsid nohup taskset -c "$2" env PATH="$HOME/sdk/go1.27.0/bin:$PATH" GOTOOLCHAIN=local TMPDIR="/dev/shm/vl-r$1" \
		OUT="$R" REPS=3 REP_LIST="$1" VL_BENCH_PORT_BASE="$3" BIN="$HOME/workspace/runs/vlbench.test" \
		bash scripts/vl_experiments.sh > "$R/lane-r$1.out" 2>&1 < /dev/null &
done
sleep 3
cat "$R"/lane-r*.out
