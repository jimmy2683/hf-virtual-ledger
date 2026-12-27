#!/usr/bin/env bash
# Verification for the Virtual Ledger issue fixes.
#   verify.sh quick  -> build everything, compile every test, vet, race-test the VL packages
#   verify.sh full   -> go test ./... (no race), summary of failing packages
set -uo pipefail
cd "$HOME/workspace/hf2m"
mode=${1:-quick}
mkdir -p "${VERIFY_OUT:-$HOME/workspace/results/2026-11-10-vedan-tests}"

VL_PKGS=(
  ./core/ledger/speculative/
  ./internal/peer/shardlog/...
  ./core/endorser/...
  ./internal/pkg/gateway/...
  ./core/committer/txvalidator/v20/...
  ./core/ledger/kvledger/txmgmt/validation/
  ./core/ledger/kvledger/txmgmt/rwsetutil/
  ./core/ledger/kvledger/tests/
  ./core/ledger/kvledger/
  ./common/capabilities/
  ./internal/peer/node/
  ./internal/vlload/
  ./cmd/vlload/
)

# tests that need a Docker daemon (CouchDB containers); none is available here
DOCKER_ONLY='CouchDB|Couch|TestValidatorBulkLoadingOfCache|TestInitLedgerPanicWithV13Data'

if [[ $mode == quick ]]; then
  rc=0
  echo "== go build ./... (minus core/handlers/endorsement/plugin, a -buildmode=plugin package)"
  go build $(go list -f '{{if .GoFiles}}{{.ImportPath}}{{end}}' ./... | grep -v '/core/handlers/endorsement/plugin$') || rc=1
  echo "== compile all test packages (go test -run '^$' ./...)"
  if ! go test -count=1 -run '^$' ./... > ${VERIFY_OUT:-$HOME/workspace/results/2026-11-10-vedan-tests}/compile.txt 2>&1; then
    grep -v '^ok\|no test files' ${VERIFY_OUT:-$HOME/workspace/results/2026-11-10-vedan-tests}/compile.txt | head -40; echo "test compile FAILED"; rc=1
  else echo "all test packages compile"; fi
  echo "== go vet (VL packages)"
  go vet "${VL_PKGS[@]}" || rc=1
  echo "== go test -race (VL packages; CouchDB tests skipped: no Docker)"
  race=${VERIFY_OUT:-$HOME/workspace/results/2026-11-10-vedan-tests}/race.txt
  rrc=0
  go test -race -count=1 -skip "$DOCKER_ONLY" "${VL_PKGS[@]}" > "$race" 2>&1 || { rrc=1; rc=1; }
  grep -a -E '^(ok|FAIL|--- FAIL|panic|WARNING: DATA RACE)' "$race"
  [[ $rrc == 1 ]] && echo "VL race tests FAILED (see $race)"
  echo "== quick verify exit: $rc"
  exit $rc
fi

if [[ $mode == full ]]; then
  out=${2:-${VERIFY_OUT:-$HOME/workspace/results/2026-11-10-vedan-tests}/full.txt}
  # FULL_EXCLUDE: a regex of packages to leave out (run on their own instead)
  go test -count=1 -timeout 20m $(go list ./... | grep -v -E "${FULL_EXCLUDE:-^$}") > "$out" 2>&1
  echo "== packages ok:   $(grep -c '^ok' "$out")"
  echo "== packages FAIL: $(grep -c '^FAIL\s' "$out")"
  grep '^FAIL\s' "$out" | sort
  exit 0
fi
