#!/bin/bash
# Wait for the CPU profiles to finish, then run every test suite on vedan (no Docker here either):
# verify.sh quick, verify.sh full (without the two integration suites), integration/speculative.
# Pinned to socket 0 (CPUs 0-13,28-41), half the machine; the server is shared.
set -u
P=$HOME/workspace/results/2026-11-10-vedan-profiles/progress.log
until grep -q "all done" "$P" 2>/dev/null; do sleep 10; done
T=$HOME/workspace/results/2026-11-10-vedan-tests
mkdir -p "$T"
export PATH="$HOME/sdk/go1.27.0/bin:$PATH" GOTOOLCHAIN=local TMPDIR=/dev/shm/vl-tests
mkdir -p /dev/shm/vl-tests
say() { echo "$(date +%T) $*" >> "$T/progress.log"; }
cd "$HOME/workspace/hf2m"
say "verify quick"
VERIFY_OUT=$T taskset -c 0-13,28-41 bash "$HOME/workspace/runs/verify.sh" quick > "$T/verify-quick.txt" 2>&1
say "verify quick exit $?"
say "verify full"
VERIFY_OUT=$T FULL_EXCLUDE='/integration/(speculative|vlbench)$' taskset -c 0-13,28-41 bash "$HOME/workspace/runs/verify.sh" full "$T/full.txt" > "$T/verify-full-summary.txt" 2>&1
say "verify full: $(head -2 "$T/verify-full-summary.txt" | tr '\n' ' ')"
say "integration/speculative"
taskset -c 0-13,28-41 go test -count=1 -v -timeout 90m ./integration/speculative/ -ginkgo.v > "$T/integration-speculative.txt" 2>&1
say "integration/speculative exit $?"
rm -rf /dev/shm/vl-tests
say "all done"
