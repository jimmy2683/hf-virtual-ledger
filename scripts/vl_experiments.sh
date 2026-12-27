#!/usr/bin/env bash
#
# Copyright the Hyperledger Fabric contributors. All rights reserved.
#
# SPDX-License-Identifier: Apache-2.0
#
# Runs the Virtual Ledger experiment campaign on one host: every network is a set of
# native peer and orderer processes started by integration/vlbench (no Docker).
#
#   OUT=dir           results directory (default ./vlexp-results); a run whose JSON
#                     already exists is skipped, so an interrupted campaign resumes
#   REPS=n            repetitions (default 1); repetition r uses transaction-mix seed
#                     1000*r+1 for every system, so systems see the same transactions
#   REP_LIST="r ..."  run only these repetitions (default 1..REPS), for example one per
#                     process when several run in parallel, each on its own cores and with
#                     its own VL_BENCH_PORT_BASE
#   EXPERIMENTS="..." which experiments (default "1 2 3 4 5 6 7 9 10 11 12 13"; 8 and 17, which
#                     added a simulated network delay, are withdrawn: real distance is measured by
#                     scripts/vl_distributed_campaign.sh):
#      1  commit time and rejects vs transactions 1000..5000 (dep 40%, 32 threads)
#      2  ... vs dependency 0..50% (1000 transactions, 32 threads)
#      3  ... vs threads 1..32 (1000 transactions, dep 40%)
#      4  ... vs sequencer cluster size 1, 3, 5, 7 (eight peers)
#      5  response time without retries vs transactions 1000..5000
#      6  the earlier contention benchmark, re-run after the security hardening
#      7  leader failover
#      9  Fabric's default 2 s batch timeout
#      10 size of the hot-key set (1 and 16 hot accounts)
#      11 experiment 1 with the Gateway's re-endorsements off
#         (peer.shardLog.reserveConflictRetries 0): every reservation conflict
#         goes to the client, which retries it
#      12 experiment 5 with the Gateway's re-endorsements off: each transaction is
#         endorsed once, so the abort share is the first-try conflict share
#      13 experiment 6's contended and capacity workloads with the Gateway's
#         re-endorsements off
#      14 the Raft mode against the lease mode and stock Fabric, at experiment 1's
#         points (three candidates; the Raft group's data in the peers' directories)
#      15 experiment 6's workloads, Raft against leases and stock Fabric (the two
#         peers of the benchmark network form the group)
#      16 leader failover, Raft against leases and stock Fabric
#   BIN=path          a prebuilt test binary (default: built here)
#
# Systems: vanilla = stock Fabric; vl-c<N> = the Virtual Ledger with the shard
# leader elected among N sequencer candidates (cluster size N) with leases;
# vl-raft-c<N> = the same N candidates forming a Raft group that replicates the log.
set -euo pipefail

here=$(cd "$(dirname "$0")/.." && pwd)
OUT=$(mkdir -p "${OUT:-./vlexp-results}" && cd "${OUT:-./vlexp-results}" && pwd)
REPS=${REPS:-1}
EXPERIMENTS=${EXPERIMENTS:-"1 2 3 4 5 6 7 9 10 11 12 13"}
REP_LIST=${REP_LIST:-$(seq 1 "${REPS}")}
if [[ -z ${BIN:-} ]]; then
	BIN="${OUT}/vlbench.test"
	(cd "${here}" && go test -c -o "${BIN}" ./integration/vlbench)
fi
cd "${here}/integration/vlbench"

ginkgo=(-test.timeout 0 -ginkgo.timeout 8h -ginkgo.v)

# exp <name> <system> <cluster> <peers per org> <points> [env...]
exp() {
	local name=$1 system=$2 cluster=$3 peers=$4 points=$5
	shift 5
	local file="${OUT}/${name}.json"
	if [[ -s ${file} ]]; then
		echo "skip ${name}"
		return 0
	fi
	echo "$(date +%T) run ${name}"
	if env "$@" VL_EXP_SYSTEM="${system}" VL_EXP_CLUSTER="${cluster}" VL_EXP_PEERS="${peers}" \
		VL_EXP_POINTS="${points}" VL_EXP_OUT="${file}.tmp" VL_EXP_SEED="${seed}" VL_EXP_LABEL="${name}" \
		"${BIN}" "${ginkgo[@]}" -ginkgo.focus "experiments" >"${OUT}/${name}.log" 2>&1; then
		mv "${file}.tmp" "${file}"
	else
		echo "FAILED ${name} (see ${OUT}/${name}.log)"
		keep_failed "${file}"
	fi
}

# keep_failed keeps what a failed run measured, with its checks' outcome, as
# <name>.failed.json, so that a failure is recorded rather than lost; a re-run then
# repeats only the runs without a <name>.json
keep_failed() {
	if [[ -s $1.tmp ]]; then mv "$1.tmp" "${1%.json}.failed.json"; fi
}

# ordered <rep> <systems...>: the systems in the given order in odd repetitions
# and reversed in even ones, so that stock Fabric does not always run first
ordered() {
	local r=$1
	shift
	if ((r % 2 == 0)); then
		local out=()
		for ((i = $#; i >= 1; i--)); do out+=("${!i}"); done
		echo "${out[@]}"
	else
		echo "$@"
	fi
}

# bench <name> <mode> [env...]: the original benchmarks (results in their own format)
bench() {
	local name=$1 mode=$2
	shift 2
	local file="${OUT}/${name}.json"
	if [[ -s ${file} ]]; then
		echo "skip ${name}"
		return 0
	fi
	echo "$(date +%T) run ${name}"
	if env "$@" VL_BENCH_MODE="${mode}" VL_BENCH_OUT="${file}.tmp" VL_BENCH_LABEL="${name}" VL_BENCH_SEED="${bench_seed}" \
		"${BIN}" "${ginkgo[@]}" >"${OUT}/${name}.log" 2>&1; then
		mv "${file}.tmp" "${file}"
	else
		echo "FAILED ${name} (see ${OUT}/${name}.log)"
		keep_failed "${file}"
	fi
}

txs_points() { # retry
	local out=""
	for t in 1000 2000 3000 4000 5000; do out+="txs=${t},dep=40,threads=32,retry=$1;"; done
	echo "${out%;}"
}
dep_points="txs=1000,dep=0,threads=32;txs=1000,dep=10,threads=32;txs=1000,dep=20,threads=32;txs=1000,dep=30,threads=32;txs=1000,dep=40,threads=32;txs=1000,dep=50,threads=32"
thread_points="txs=1000,dep=40,threads=1;txs=1000,dep=40,threads=2;txs=1000,dep=40,threads=4;txs=1000,dep=40,threads=8;txs=1000,dep=40,threads=16;txs=1000,dep=40,threads=32"
base="txs=1000,dep=40,threads=32,retry=1"

for rep in ${REP_LIST}; do
	seed=$((1000 * rep + 1))
	# the contention and failover benchmarks add the workload to it (seedFor), so
	# a workload's mix is the same in experiments 6 and 13 and differs per repetition
	bench_seed=$((1000000 * rep))
	for e in ${EXPERIMENTS}; do
		case ${e} in
		1)
			for s in $(ordered "${rep}" vanilla:0 vl:1 vl:3); do exp "e1-${s/:/-c}-r${rep}" "${s%:*}" "${s#*:}" 2 "$(txs_points 1)"; done
			;;
		2)
			for s in $(ordered "${rep}" vanilla:0 vl:1 vl:3); do exp "e2-${s/:/-c}-r${rep}" "${s%:*}" "${s#*:}" 2 "${dep_points}"; done
			;;
		3)
			for s in $(ordered "${rep}" vanilla:0 vl:1 vl:3); do exp "e3-${s/:/-c}-r${rep}" "${s%:*}" "${s#*:}" 2 "${thread_points}"; done
			;;
		4)
			for s in $(ordered "${rep}" vanilla:0 vl:1 vl:3 vl:5 vl:7); do exp "e4-${s/:/-c}-r${rep}" "${s%:*}" "${s#*:}" 4 "${base}"; done
			;;
		5)
			for s in $(ordered "${rep}" vanilla:0 vl:1 vl:3); do exp "e5-${s/:/-c}-r${rep}" "${s%:*}" "${s#*:}" 2 "$(txs_points 0)"; done
			;;
		6)
			wl="hot=4096,clients=1;hot=4096,clients=64;hot=128,clients=64;hot=16,clients=64;hot=2,clients=64;hot=4096,clients=256;hot=2,clients=256"
			for m in $(ordered "${rep}" vanilla vl vl-leased); do bench "e6-${m}-r${rep}" "${m}" VL_BENCH_WORKLOADS="${wl}" VL_BENCH_DURATION=30s; done
			;;
		7)
			for m in $(ordered "${rep}" vanilla vl-leased); do bench "e7-${m}-r${rep}" "${m}" VL_BENCH_FAILOVER=1 VL_BENCH_DURATION=60s; done
			;;
		9)
			for s in $(ordered "${rep}" vanilla:0 vl:3); do exp "e9-${s/:/-c}-r${rep}" "${s%:*}" "${s#*:}" 2 "${base}" VL_BENCH_BATCH=2s; done
			;;
		11)
			exp "e11-vl-c3-r${rep}" vl 3 2 "$(txs_points 1)" VL_BENCH_RESERVE_RETRIES=0
			;;
		12)
			exp "e12-vl-c3-r${rep}" vl 3 2 "$(txs_points 0)" VL_BENCH_RESERVE_RETRIES=0
			;;
		13)
			bench "e13-vl-r${rep}" vl VL_BENCH_WORKLOADS="hot=16,clients=64;hot=2,clients=64;hot=4096,clients=256;hot=2,clients=256" \
				VL_BENCH_DURATION=30s VL_BENCH_RESERVE_RETRIES=0
			;;
		10)
			for s in $(ordered "${rep}" vanilla:0 vl:3); do exp "e10-${s/:/-c}-r${rep}" "${s%:*}" "${s#*:}" 2 "txs=1000,dep=40,threads=32,hot=1;txs=1000,dep=40,threads=32,hot=16"; done
			;;
		14)
			for s in $(ordered "${rep}" vanilla:0 vl:3 vl-raft:3); do exp "e14-${s/:/-c}-r${rep}" "${s%:*}" "${s#*:}" 2 "$(txs_points 1)"; done
			;;
		15)
			wl="hot=4096,clients=1;hot=4096,clients=64;hot=128,clients=64;hot=16,clients=64;hot=2,clients=64;hot=4096,clients=256;hot=2,clients=256"
			for m in $(ordered "${rep}" vanilla vl-leased vl-raft); do bench "e15-${m}-r${rep}" "${m}" VL_BENCH_WORKLOADS="${wl}" VL_BENCH_DURATION=30s; done
			;;
		16)
			for m in $(ordered "${rep}" vanilla vl-leased vl-raft); do bench "e16-${m}-r${rep}" "${m}" VL_BENCH_FAILOVER=1 VL_BENCH_DURATION=60s; done
			;;
		*)
			echo "unknown experiment ${e}" >&2
			exit 1
			;;
		esac
	done
done
echo "$(date +%T) done; results in ${OUT}"
