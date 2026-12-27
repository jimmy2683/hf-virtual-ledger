#!/usr/bin/env bash
#
# Copyright the Hyperledger Fabric contributors. All rights reserved.
#
# SPDX-License-Identifier: Apache-2.0
#
# Checks and prepares the machines of a distributed campaign before any run, so that a
# campaign does not fail, or measure something else, because of a machine's setup.
#
#   vl_cloud_prepare.sh hosts.json [port]
#
# hosts.json is the campaign's VL_HOSTS_FILE (a list of {"name", "target", ...}; an
# optional "ssh" gives ssh options, e.g. "-o ControlPath=..."). For every machine it
# reports CPU model and count, memory, the free disk and the file system type of
# /var/tmp, whether the clock is synchronised, and whether rsync, python3 and taskset
# exist (the harness uses all three), and it creates /var/tmp/vldist. Then every machine
# listens on <port> (default 21999, in the campaign's port range) for a few seconds and
# every other machine connects to it: a firewall that blocks the range shows up here.
# It changes nothing else and installs nothing. ssh options in "ssh" are split on spaces.
set -uo pipefail

hosts=${1:?usage: vl_cloud_prepare.sh hosts.json [port]}
port=${2:-21999}
mapfile -t rows < <(python3 -c '
import json, sys
for h in json.load(open(sys.argv[1])):
    print(h["name"], h["target"], h.get("ssh", ""), sep="\t")' "$hosts")
((${#rows[@]})) || { echo "no machines read from ${hosts}"; exit 1; }

sshto() { # sshto <ssh options> <target> <script>
	# shellcheck disable=SC2086
	ssh -n -o BatchMode=yes -o ConnectTimeout=10 -o ClearAllForwardings=yes $1 "$2" "$3"
}

status=0
addrs=()
for row in "${rows[@]}"; do
	IFS=$'\t' read -r name target opts <<<"$row"
	addrs+=("${target#*@}")
	echo "== ${name} (${target})"
	if ! out=$(sshto "$opts" "$target" '
		echo "cpu: $(nproc) x $(grep -m1 "model name" /proc/cpuinfo | cut -d: -f2 | sed "s/^ //")"
		echo "memory: $(free -g | awk "NR==2{print \$2}") GiB"
		mkdir -p /var/tmp/vldist && chmod 700 /var/tmp/vldist || echo "run area: MISSING (cannot create /var/tmp/vldist)"
		echo "run area: $(df -Pm /var/tmp/vldist | awk "NR==2{print \$4}") MB free, $(df -PT /var/tmp/vldist | awk "NR==2{print \$2}")"
		echo "clock synchronised: $(timedatectl show -p NTPSynchronized --value 2>/dev/null || echo unknown)"
		for t in rsync python3 taskset; do command -v $t >/dev/null && echo "$t: yes" || echo "$t: MISSING"; done
	' 2>&1); then
		echo "  cannot log in: ${out}"
		status=1
		continue
	fi
	echo "${out}" | sed 's/^/  /'
	grep -q MISSING <<<"${out}" && status=1
	grep -q 'synchronised: no' <<<"${out}" && status=1
done

echo "== reachability on port ${port}"
listener='import socket,time
s=socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); s.bind(("0.0.0.0", PORT)); s.listen(64); s.settimeout(1)
end=time.time()+SECS
while time.time()<end:
    try: s.accept()[0].close()
    except OSError: pass'
n=${#rows[@]}
# every machine checks every address one after another, up to 3 s each, plus ssh time
secs=$((15 + 3 * n * n + 5 * n))
for row in "${rows[@]}"; do
	IFS=$'\t' read -r name target opts <<<"$row"
	code=${listener//PORT/${port}}
	sshto "$opts" "$target" "setsid python3 -c '${code//SECS/${secs}}' >/dev/null 2>/var/tmp/vldist/.listen.err < /dev/null &" >/dev/null 2>&1
done
sleep 2
for row in "${rows[@]}"; do # a listener that could not bind (port in use) says so here
	IFS=$'\t' read -r name target opts <<<"$row"
	err=$(sshto "$opts" "$target" "cat /var/tmp/vldist/.listen.err 2>/dev/null")
	[[ -n ${err} ]] && { echo "  ${name}: cannot listen on ${port}: ${err}"; status=1; }
done
for row in "${rows[@]}"; do
	IFS=$'\t' read -r name target opts <<<"$row"
	if ! res=$(sshto "$opts" "$target" "for a in ${addrs[*]}; do timeout 3 python3 -c 'import socket,sys; socket.create_connection((sys.argv[1], ${port}), 2)' \$a 2>/dev/null && echo -n \"\$a ok  \" || echo -n \"\$a BLOCKED  \"; done"); then
		echo "  from ${name}: cannot log in"
		status=1
		continue
	fi
	echo "  from ${name}: ${res}"
	# every address must answer
	[[ $(grep -o ' ok ' <<<" ${res} " | wc -l) -eq ${n} ]] || status=1
done
[[ ${status} == 0 ]] && echo "ready" || echo "NOT READY: fix what is marked above"
exit ${status}
