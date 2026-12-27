#!/usr/bin/env bash
#
# Copyright the Hyperledger Fabric contributors. All rights reserved.
#
# SPDX-License-Identifier: Apache-2.0
#
# Distributed campaign: each run's network spans two machines. Run it on the machine
# that reaches the other one (here: the laptop, behind address translation, reaches
# the server). Nothing is simulated: no delay is added; the nodes of each
# organisation run on its own machine, with its own CPUs, disk and clock, and every
# message between the organisations crosses the real network (forwarded through one
# SSH connection, see integration/vlbench/distributed_test.go).
#
#   REMOTE=user@host        the other machine
#   SSH_OPTS="-o ControlPath=..."   an open SSH master connection to it
#   REMOTE_CPUS=list        CPUs the remote nodes may use (taskset)
#   OUT=dir  REPS=3  EXPERIMENTS="18 19 20"
#   VEDAN_PW (optional)     if set, a dropped master connection is reopened with it
#                           through SSH_ASKPASS (ASKPASS=path); it is never written
#
# Placement: the server runs Org1's peers and two of the three Raft orderers; this
# machine runs Org2's peers, the third orderer and the clients.
#   18  experiment 1's base point at 0% and 40% dependency (1000 transactions, 32
#       threads): stock Fabric, the lease mode (three candidates) and the Raft mode
#   19  experiment 6's contention workloads: stock, fixed sequencer, lease, Raft
#   20  leader failover: stock, lease, Raft (the clients use Org2 peer1's gateway)
set -uo pipefail

here=$(cd "$(dirname "$0")/.." && pwd)
: "${REMOTE:?set REMOTE}" "${SSH_OPTS:?set SSH_OPTS}"
OUT=$(mkdir -p "${OUT:-./vldist-results}" && cd "${OUT:-./vldist-results}" && pwd)
REPS=${REPS:-3}
EXPERIMENTS=${EXPERIMENTS:-"18 19 20"}
REMOTE_CPUS=${REMOTE_CPUS:-}
export CGO_ENABLED=0 # the binaries run on both machines
export TMPDIR=${TMPDIR_DIST:-/var/tmp/vldist}
mkdir -p "${TMPDIR}"
BIN="${OUT}/vlbench-dist.test"
(cd "${here}" && go test -c -o "${BIN}" ./integration/vlbench) || exit 1
cd "${here}/integration/vlbench"

log() { echo "$(date +%T) $*" | tee -a "${OUT}/campaign.log"; }

# connected makes sure the master connection is up, reopening it if it dropped; while the
# network is down it retries for up to ten minutes rather than failing every run
connected() {
	local opts
	# a master is reopened with the password, so without BatchMode (ssh keeps the first value of an option)
	opts=$(sed 's/-o BatchMode=yes//g' <<<"${SSH_OPTS}")
	for _ in $(seq 1 20); do
		# shellcheck disable=SC2086
		if ssh ${SSH_OPTS} -O check "${REMOTE}" 2>/dev/null; then return 0; fi
		if [[ -z ${VEDAN_PW:-} || -z ${ASKPASS:-} ]]; then
			log "the connection to ${REMOTE} is down"
			return 1
		fi
		log "reopening the connection to ${REMOTE}"
		# shellcheck disable=SC2086
		SSH_ASKPASS="${ASKPASS}" SSH_ASKPASS_REQUIRE=force DISPLAY=:0 setsid ssh ${opts} -o ControlMaster=yes -o ControlPersist=yes \
			-o ServerAliveInterval=15 -o ServerAliveCountMax=8 -o PreferredAuthentications=password -o PubkeyAuthentication=no \
			-o ConnectTimeout=10 -fN "${REMOTE}" </dev/null
		# shellcheck disable=SC2086
		if ssh ${SSH_OPTS} -O check "${REMOTE}" 2>/dev/null; then
			# nodes an interrupted run left running there
			# shellcheck disable=SC2086
			ssh ${SSH_OPTS} "${REMOTE}" 'pkill -f "[/]var/tmp/vldist/vl"; sleep 1'
			# shellcheck disable=SC2086
			ssh ${SSH_OPTS} "${REMOTE}" 'rm -rf /var/tmp/vldist/vl* /var/tmp/vldist/gexec_artifacts*'
			return 0
		fi
		sleep 30
	done
	log "the connection to ${REMOTE} could not be reopened"
	return 1
}

rtt() { ping -c 5 -q "${REMOTE#*@}" 2>/dev/null | awk -F/ '/rtt/ {print $5 " ms (min " $4 ", max " $6 ")"}'; }

# below Linux's ephemeral range (32768-60999 on both machines): a listener there can collide with
# the local port of an outgoing connection ("address already in use")
PORT_BASE=${PORT_BASE:-21000}
common=(VL_DIST_REMOTE="${REMOTE}" VL_DIST_SSH="${SSH_OPTS}" VL_DIST_REMOTE_CPUS="${REMOTE_CPUS}" VL_DIST_ORDERERS=3
	VL_BENCH_PORT_BASE="${PORT_BASE}")
ginkgo=(-test.timeout 0 -ginkgo.timeout 4h -ginkgo.v)

# run <name> [VAR=value... | -flag value...]: one run, skipped if its result exists; a failed
# run is kept as <name>.failed.json. Assignments go to the environment, flags to the test binary.
run() {
	local name=$1
	shift
	local vars=() flags=()
	while (($#)); do
		case $1 in
		-*)
			flags+=("$1" "$2")
			shift 2
			;;
		*)
			vars+=("$1")
			shift
			;;
		esac
	done
	local file="${OUT}/${name}.json"
	if [[ -s ${file} ]]; then
		echo "skip ${name}"
		return 0
	fi
	if ! connected; then
		log "FAILED ${name}: no connection"
		return 1
	fi
	log "run ${name} (round trip to ${REMOTE#*@}: $(rtt))"
	if env "${common[@]}" "${vars[@]}" VL_DIST_KEEP_LOGS="${OUT}/remote-logs/${name}" "${BIN}" "${ginkgo[@]}" "${flags[@]}" >"${OUT}/${name}.log" 2>&1; then
		if [[ -s ${file}.tmp ]]; then
			mv "${file}.tmp" "${file}"
			log "done ${name}"
		else
			log "FAILED ${name}: no result written (see ${name}.log)"
		fi
	else
		[[ -s ${file}.tmp ]] && mv "${file}.tmp" "${OUT}/${name}.failed.json"
		log "FAILED ${name} (see ${name}.log)"
	fi
}

# ordered <rep> <items...>: as given in odd repetitions, reversed in even ones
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

org1_peers="OrdererOrg.orderer1,OrdererOrg.orderer2,Org1.peer0,Org1.peer1"
for rep in $(seq 1 "${REPS}"); do
	seed=$((1000 * rep + 1))
	bench_seed=$((1000000 * rep))
	for e in ${EXPERIMENTS}; do
		case ${e} in
		18)
			for s in $(ordered "${rep}" vanilla:0 vl:3 vl-raft:3); do
				run "e18-${s/:/-c}-r${rep}" VL_DIST_REMOTE_NODES="${org1_peers}" VL_EXP_SYSTEM="${s%:*}" VL_EXP_CLUSTER="${s#*:}" \
					VL_EXP_PEERS=2 VL_EXP_POINTS="txs=1000,dep=0,threads=32,retry=1;txs=1000,dep=40,threads=32,retry=1" \
					VL_EXP_SEED="${seed}" VL_EXP_LABEL="e18-${s/:/-c}-r${rep}" VL_EXP_OUT="${OUT}/e18-${s/:/-c}-r${rep}.json.tmp" \
					-ginkgo.focus experiments
			done
			;;
		19)
			for m in $(ordered "${rep}" vanilla vl vl-leased vl-raft); do
				run "e19-${m}-r${rep}" VL_DIST_REMOTE_NODES="OrdererOrg.orderer1,OrdererOrg.orderer2,Org1.peer0" VL_BENCH_MODE="${m}" \
					VL_BENCH_WORKLOADS="hot=4096,clients=64;hot=16,clients=64;hot=2,clients=64;hot=4096,clients=256" \
					VL_BENCH_DURATION=30s VL_BENCH_SEED="${bench_seed}" VL_BENCH_LABEL="e19-${m}-r${rep}" \
					VL_BENCH_OUT="${OUT}/e19-${m}-r${rep}.json.tmp"
			done
			;;
		20)
			for m in $(ordered "${rep}" vanilla vl-leased vl-raft); do
				run "e20-${m}-r${rep}" VL_DIST_REMOTE_NODES="${org1_peers}" VL_BENCH_FAILOVER=1 VL_BENCH_MODE="${m}" \
					VL_BENCH_DURATION=60s VL_BENCH_SEED="${bench_seed}" VL_BENCH_LABEL="e20-${m}-r${rep}" \
					VL_BENCH_OUT="${OUT}/e20-${m}-r${rep}.json.tmp"
			done
			;;
		*)
			echo "unknown experiment ${e}" >&2
			exit 1
			;;
		esac
	done
done
log "campaign finished; results in ${OUT}"
