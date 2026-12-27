#!/bin/bash
# stop only the two-machine runs' processes (vlbench-2m.test and the nodes it started under
# /dev/shm/vl-2m); the campaign lanes (runs/vlbench.test, /dev/shm/vl-r*) are left alone
pkill -INT -u "$USER" -f 'runs/vlbench-2m[.]test'
for i in $(seq 1 25); do pgrep -u "$USER" -f 'vl-2m/gexec_artifacts|runs/vlbench-2m[.]test' >/dev/null || break; sleep 1; done
pkill -KILL -u "$USER" -f 'vl-2m/gexec_artifacts|runs/vlbench-2m[.]test'
echo "2m processes left: $(pgrep -u "$USER" -f 'vl-2m/gexec_artifacts|runs/vlbench-2m[.]test' | wc -l)"
echo "lane processes: $(pgrep -u "$USER" -f 'runs/vlbench[.]test' | wc -l)"
rm -rf /dev/shm/vl-2m/serve-* /dev/shm/vl-2m/vlexp* /dev/shm/vl-2m/gexec_artifacts*
