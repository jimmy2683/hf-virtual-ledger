#!/usr/bin/env bash
#
# Copyright the Hyperledger Fabric contributors. All rights reserved.
#
# SPDX-License-Identifier: Apache-2.0
#
# Runs one Virtual Ledger load experiment across several load hosts with vlload,
# then merges the workers' results and verifies every peer's state.
#
#   LOAD_HOSTS="lg1 lg2 lg3"            ssh-reachable load generator hosts
#   GATEWAYS="peer0.org1:7051,peer0.org2:9051"   endpoints the workers spread over
#   PEERS="org1=peer0.org1:7051,org2=peer0.org2:9051"   verified after the run
#   CRED_DIR=/path/on/every/host        holds cert.pem, key.pem, tls-ca.pem
#   MSP_ID=Org1MSP  CLIENTS=64  HOT=2  DURATION=60s  RATE=0  LABEL=vl-on
#   OUT=./results                       local directory for the results
#
# The vlload binary is copied to each host. Every worker uses the same account
# prefix (fresh per run, so verification starts from known balances) and starts
# at the same instant (-start-at); clocks should be NTP-synchronised.
set -euo pipefail

: "${LOAD_HOSTS:?set LOAD_HOSTS}" "${GATEWAYS:?set GATEWAYS}" "${PEERS:?set PEERS}" "${CRED_DIR:?set CRED_DIR}"
MSP_ID=${MSP_ID:-Org1MSP}
CLIENTS=${CLIENTS:-64}
HOT=${HOT:-2}
DURATION=${DURATION:-60s}
RATE=${RATE:-0}
LABEL=${LABEL:-run}
OUT=${OUT:-./results}
BIN=${BIN:-./vlload}

prefix="acct-${LABEL}-$(date +%s)-"
start_at=$(date -u -d '+20 seconds' +%Y-%m-%dT%H:%M:%SZ)
run_dir="${OUT}/${LABEL}-$(date +%Y%m%dT%H%M%S)"
mkdir -p "${run_dir}"
creds=(-msp-id "${MSP_ID}" -cert "${CRED_DIR}/cert.pem" -key "${CRED_DIR}/key.pem" -tls-ca "${CRED_DIR}/tls-ca.pem")

echo "run ${run_dir}: prefix ${prefix}, start ${start_at}, hosts ${LOAD_HOSTS}"
seed=1
pids=()
for host in ${LOAD_HOSTS}; do
	scp -q "${BIN}" "${host}:/tmp/vlload"
	ssh "${host}" /tmp/vlload run -gateways "${GATEWAYS}" "${creds[@]}" \
		-worker "${host}" -seed "${seed}" -clients "${CLIENTS}" -hot "${HOT}" -rate "${RATE}" \
		-prefix "${prefix}" -duration "${DURATION}" -start-at "${start_at}" \
		>"${run_dir}/${host}.json" &
	pids+=($!)
	seed=$((seed + 1))
done
for pid in "${pids[@]}"; do
	wait "${pid}"
done

"${BIN}" merge "${run_dir}"/*.json >"${run_dir}/summary.json"
"${BIN}" verify -gateways "${PEERS}" "${creds[@]}" "${run_dir}"/*.json >"${run_dir}/verify.json"
echo "summary: ${run_dir}/summary.json; verification passed: ${run_dir}/verify.json"
