#!/bin/bash
# stop every benchmark process of this account and remove its temporary files
pkill -INT -u "$USER" -f 'runs/vlbench[.]test'
for i in $(seq 1 25); do
	pgrep -u "$USER" -f 'gexec_artifacts|runs/vlbench[.]test' >/dev/null || break
	sleep 1
done
pkill -KILL -u "$USER" -f 'gexec_artifacts|runs/vlbench[.]test'
sleep 1
echo "processes left: $(pgrep -u "$USER" -f 'gexec_artifacts|runs/vlbench[.]test|vl_experiments[.]sh' | wc -l)"
for d in /tmp /dev/shm/vl-*; do
	[ -d "$d" ] || continue
	n=$(find "$d" -maxdepth 1 -user "$USER" \( -name 'vlexp*' -o -name 'gexec_artifacts*' -o -name 'vlbench*' \) | wc -l)
	find "$d" -maxdepth 1 -user "$USER" \( -name 'vlexp*' -o -name 'gexec_artifacts*' -o -name 'vlbench*' \) -exec rm -rf {} +
	echo "removed $n temporary directories in $d"
done
