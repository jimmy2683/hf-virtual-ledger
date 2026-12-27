#!/bin/bash
# CPU profiles at 2 hot accounts and 64 clients, 30 s: stock, VL, VL without Gateway
# re-endorsement. Pinned to 4 cores + hyper-threads of socket 1, ledgers in /dev/shm.
set -u
P=$HOME/workspace/results/2026-11-10-vedan-profiles
mkdir -p "$P" /dev/shm/vl-prof
cd "$HOME/workspace/hf/integration/vlbench"
for v in "vanilla:" "vl:" "vl:0"; do
	mode=${v%%:*} retries=${v#*:}
	tag=$mode${retries:+-r$retries}
	mkdir -p "$P/$tag"
	taskset -c 14-17,42-45 env PATH="$HOME/sdk/go1.27.0/bin:$PATH" GOTOOLCHAIN=local TMPDIR=/dev/shm/vl-prof \
		VL_BENCH_MODE=$mode VL_BENCH_WORKLOADS="hot=2,clients=64" VL_BENCH_DURATION=30s VL_BENCH_PORT_BASE=27000 \
		VL_BENCH_PROFILE="$P/$tag" VL_BENCH_OUT="$P/$tag/result.json" VL_BENCH_LABEL="profile-$tag" \
		${retries:+VL_BENCH_RESERVE_RETRIES=$retries} \
		"$HOME/workspace/runs/vlbench.test" -test.timeout 0 -ginkgo.timeout 1h -ginkgo.v > "$P/$tag/run.log" 2>&1
	echo "$(date +%T) profile $tag exit $?" >> "$P/progress.log"
	gzip -f "$P/$tag/run.log"
done
echo "$(date +%T) all done" >> "$P/progress.log"
