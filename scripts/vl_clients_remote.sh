#!/usr/bin/env bash
#
# Copyright the Hyperledger Fabric contributors. All rights reserved.
#
# SPDX-License-Identifier: Apache-2.0
#
# Two-machine runs: the Fabric network (orderer, every peer, leader election) runs on a remote
# machine, started by integration/vlbench in serve mode (VL_EXP_SERVE); the clients run here, as
# vlload workers, one per organisation, each with that organisation's identity at its gateway
# (as the single-host benchmark's clients do). Every connection goes from this machine to the
# remote one, through forward tunnels of an SSH master connection, so nothing on this machine
# accepts connections and nothing on the remote machine listens beyond its loopback.
#
# Run on the load host:
#   TARGET=user@host SSH_OPTS="-o ControlPath=... -o UserKnownHostsFile=..." \
#   REMOTE_REPO=workspace/hf2m REMOTE_BIN=workspace/runs/vlbench-2m.test \
#   REMOTE_CPUS=14-19,42-47 REMOTE_TMP=/dev/shm/vl-2m PORT_BASE=26000 \
#   REMOTE_ENV='PATH=$HOME/sdk/go/bin:$PATH' \
#   VLLOAD=./vlload OUT=results/two-machine REPS=5 scripts/vl_clients_remote.sh
#
#   SYSTEMS="vanilla vl"   systems (vl: leader elected among CLUSTER candidates, default 3);
#                          the order alternates between repetitions
#   WORKLOADS="4096:64 128:64 16:64 2:64 4096:256 2:256"   hot accounts:clients
#   DURATION=30s           measured window per workload
# A run whose network does not come up, or whose verification fails, is recorded as FAILED.
set -uo pipefail

: "${TARGET:?}" "${REMOTE_BIN:?}" "${VLLOAD:?}" "${OUT:?}"
SSH_OPTS=${SSH_OPTS:-}
REMOTE_REPO=${REMOTE_REPO:-workspace/hf}
REMOTE_CPUS=${REMOTE_CPUS:-14-19,42-47}
REMOTE_TMP=${REMOTE_TMP:-/dev/shm/vl-2m}
# extra environment on the remote side, expanded there (for example a Go toolchain on PATH)
REMOTE_ENV=${REMOTE_ENV:-}
PORT_BASE=${PORT_BASE:-26000}
REPS=${REPS:-5}
REP_LIST=${REP_LIST:-$(seq 1 "${REPS}")}
SYSTEMS=${SYSTEMS:-"vanilla vl"}
CLUSTER=${CLUSTER:-3}
WORKLOADS=${WORKLOADS:-"4096:64 128:64 16:64 2:64 4096:256 2:256"}
DURATION=${DURATION:-30s}
mkdir -p "${OUT}"
OUT=$(cd "${OUT}" && pwd)

rsh() { ssh -n ${SSH_OPTS} -o BatchMode=yes "${TARGET}" "$@"; }
fwd() { ssh -n ${SSH_OPTS} -o BatchMode=yes -O "$1" -L "127.0.0.1:$2:127.0.0.1:$2" "${TARGET}" 2>/dev/null; }
say() { echo "$(date +%T) $*" | tee -a "${OUT}/campaign.log"; }

# one network: start it remotely, run every workload against it, verify, tear down
network_run() {
	local sys=$1 rep=$2 name="${1}-r${2}"
	local dir="${OUT}/${name}"
	if [[ -s ${dir}/done ]]; then
		say "skip ${name}"
		return 0
	fi
	mkdir -p "${dir}"
	# the test network's credentials, private keys included, stay out of the
	# results: a private temporary directory, removed when the run ends
	local creds
	creds=$(mktemp -d)
	chmod 700 "${creds}"
	# shellcheck disable=SC2064 # expand now: the trap runs after creds is out of scope
	trap "rm -rf '${creds}'" RETURN
	local sdir="${REMOTE_TMP}/serve-${name}-$$"
	say "start ${name} on ${TARGET} (CPUs ${REMOTE_CPUS})"
	rsh "mkdir -p ${sdir} && cd ${REMOTE_REPO}/integration/vlbench && { setsid nohup taskset -c ${REMOTE_CPUS} env ${REMOTE_ENV} TMPDIR=${REMOTE_TMP} \
		VL_EXP_SYSTEM=${sys} VL_EXP_CLUSTER=${CLUSTER} VL_EXP_PEERS=2 VL_EXP_SERVE=${sdir} VL_BENCH_PORT_BASE=${PORT_BASE} \
		\$HOME/${REMOTE_BIN} -test.timeout 0 -ginkgo.timeout 6h -ginkgo.v -ginkgo.focus experiments > ${sdir}/network.log 2>&1 < /dev/null & echo \$! > ${sdir}/pid; }"
	local waited=0
	until rsh "test -s ${sdir}/ready.json"; do
		if ! rsh "kill -0 \$(cat ${sdir}/pid) 2>/dev/null"; then
			say "FAILED ${name}: the network did not come up"
			rsh "tail -40 ${sdir}/network.log" > "${dir}/network-tail.log" 2>&1
			return 1
		fi
		sleep 5
		waited=$((waited + 5))
		if ((waited > 900)); then
			say "FAILED ${name}: no ready.json after 15 min"
			return 1
		fi
	done
	rsh "cat ${sdir}/ready.json" > "${dir}/ready.json"
	# credentials: each organisation's User1 identity and the TLS CA bundle
	python3 - "${dir}/ready.json" > "${dir}/files.txt" <<'EOF'
import json, sys
r = json.load(open(sys.argv[1]))
files = [r["tls_ca"]] + [g[k] for g in r["gateways"] for k in ("cert", "key")]
print("\n".join(files))
EOF
	local i=0
	while read -r f; do
		rsh "cat '${f}'" > "${creds}/f${i}.pem"
		i=$((i + 1))
	done < "${dir}/files.txt"
	read -r -a ports < <(python3 -c "import json,sys; print(' '.join(str(p['port']) for p in json.load(open(sys.argv[1]))['peers']))" "${dir}/ready.json")
	for p in "${ports[@]}"; do fwd forward "${p}" || say "WARNING: tunnel to port ${p} failed"; done
	# gw<k>: port, MSP ID, cert file, key file of gateway k
	mapfile -t gws < <(python3 -c "
import json, sys
r = json.load(open(sys.argv[1]))
for k, g in enumerate(r['gateways']):
    print(g['port'], g['msp_id'], 'f%d.pem' % (1 + 2 * k), 'f%d.pem' % (2 + 2 * k))
" "${dir}/ready.json")
	local verify_gws
	verify_gws=$(python3 -c "import json,sys; print(','.join('%s=127.0.0.1:%d' % (p['id'], p['port']) for p in json.load(open(sys.argv[1]))['peers']))" "${dir}/ready.json")
	local tlsca="${creds}/f0.pem" channel cc
	read -r channel cc < <(python3 -c "import json,sys; r=json.load(open(sys.argv[1])); print(r['channel'], r['chaincode'])" "${dir}/ready.json")
	read -r g1port g1msp g1cert g1key <<< "${gws[0]}"
	say "${name}: network ready (leader: $(python3 -c "import json,sys; print(json.load(open(sys.argv[1])).get('leader') or 'none')" "${dir}/ready.json")); warming up"
	# warm up every organisation's gateway, as the benchmark on one machine does
	local wpids=() wk=0
	for g in "${gws[@]}"; do
		read -r port msp cert key <<< "${g}"
		"${VLLOAD}" run -gateways "127.0.0.1:${port}" -msp-id "${msp}" -cert "${creds}/${cert}" -key "${creds}/${key}" \
			-tls-ca "${tlsca}" -channel "${channel}" -chaincode "${cc}" -clients 2 -hot 4096 -duration 5s -prefix "warm-${name}-$$-${wk}-" -worker "warmup-${msp}" \
			-out "${dir}/warmup-${msp}.json" > "${dir}/warmup-${msp}.log" 2>&1 &
		wpids+=($!)
		wk=$((wk + 1))
	done
	for pid in "${wpids[@]}"; do wait "${pid}" || say "WARNING: a warm-up failed (${dir}/warmup-*.log)"; done
	local ok=1 k=0
	for wl in ${WORKLOADS}; do
		local hot=${wl%%:*} clients=${wl#*:}
		local w="w${k}-hot${hot}-c${clients}"
		local prefix="${name}-${w}-$$-" start
		start=$(date -u -d '+4 seconds' +%Y-%m-%dT%H:%M:%SZ)
		local pids=() j=0
		for g in "${gws[@]}"; do
			read -r port msp cert key <<< "${g}"
			"${VLLOAD}" run -gateways "127.0.0.1:${port}" -msp-id "${msp}" -cert "${creds}/${cert}" -key "${creds}/${key}" \
				-tls-ca "${tlsca}" -channel "${channel}" -chaincode "${cc}" -clients $((clients / ${#gws[@]})) -hot "${hot}" -duration "${DURATION}" -prefix "${prefix}" \
				-start-at "${start}" -seed $((1000 * rep + 10 * k + j)) -worker "${msp}" -out "${dir}/${w}-${msp}.json" \
				> "${dir}/${w}-${msp}.log" 2>&1 &
			pids+=($!)
			j=$((j + 1))
		done
		local failed=0
		for pid in "${pids[@]}"; do wait "${pid}" || failed=1; done
		if ((failed)); then
			say "FAILED ${name} ${w}: a worker failed (${dir}/${w}-*.log)"
			ok=0
		else
			"${VLLOAD}" merge "${dir}/${w}"-*MSP.json > "${dir}/${w}-summary.json" 2> "${dir}/${w}-merge.log" || ok=0
			"${VLLOAD}" verify -gateways "${verify_gws}" -msp-id "${g1msp}" -cert "${creds}/${g1cert}" -key "${creds}/${g1key}" \
				-tls-ca "${tlsca}" -channel "${channel}" -chaincode "${cc}" "${dir}/${w}"-*MSP.json > "${dir}/${w}-verify.json" 2> "${dir}/${w}-verify.log" || ok=0
			say "${name} ${w}: $(python3 -c "
import json, sys
s = json.load(open(sys.argv[1])); v = json.load(open(sys.argv[2]))
print('goodput %.1f/s, aborts %.2f, fairness %.2f, verify ok=%s' % (s['goodputPerSecond'], s['abortRate'], s['fairness'], v.get('ok')))
" "${dir}/${w}-summary.json" "${dir}/${w}-verify.json" 2>/dev/null || echo 'no summary')"
		fi
		k=$((k + 1))
	done
	rsh "touch ${sdir}/done"
	local waited=0
	while rsh "kill -0 \$(cat ${sdir}/pid) 2>/dev/null" && ((waited < 180)); do sleep 3; waited=$((waited + 3)); done
	for p in "${ports[@]}"; do fwd cancel "${p}"; done
	rsh "gzip -c ${sdir}/network.log" > "${dir}/network.log.gz"
	rsh "rm -rf ${sdir}"
	if ((ok)); then
		date -Iseconds > "${dir}/done"
		say "done ${name}"
	else
		say "FAILED ${name}"
	fi
}

for rep in ${REP_LIST}; do
	systems=${SYSTEMS}
	# alternate the order of the systems between repetitions
	if ((rep % 2 == 0)); then systems=$(echo "${SYSTEMS}" | tr ' ' '\n' | tac | tr '\n' ' '); fi
	for sys in ${systems}; do
		network_run "${sys}" "${rep}"
	done
done
say "campaign done; results in ${OUT}"
