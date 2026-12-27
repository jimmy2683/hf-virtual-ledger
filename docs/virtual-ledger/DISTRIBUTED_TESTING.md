# Virtual Ledger: distributed evaluation with vlload

This guide runs the Virtual Ledger evaluation on separate machines, with network latency between
organisations, and compares it against stock Fabric on the same network. It replaces the
single-host benchmark (`integration/vlbench`) for anything that claims distributed performance.

## Why vlload and not Caliper

Hyperledger Caliper is still maintained (releases 0.7.0 and 0.7.1; its Fabric connector based on
the old Node "Network SDK" is deprecated, the Gateway connector is current). It measures generic
submit throughput, but this evaluation needs what Caliper does not record:

- every attempt classified by cause: `MVCC_READ_CONFLICT`, `SPECULATIVE_READ_CONFLICT`, a
  reservation conflict (`endorse:Aborted`), other endorsement, submit and status failures;
- closed-loop clients that retry a transfer until it commits, so that goodput, latency including
  retries, attempts per commit and per-client fairness (Jain's index) are measured;
- a correctness check after every run: every peer holds the same balances, money is conserved,
  and every account equals what the workers' committed transfers make it.

`vlload` (`cmd/vlload`, library `internal/vlload`) does exactly that, speaks the Fabric Gateway
gRPC API directly with the client's MSP identity, and needs no SDK.

## Topology

| Machine | Runs |
| --- | --- |
| orderer host (1 or 3) | ordering service (Raft; 3 nodes to test leader forwarding) |
| org1 host | peer0.org1 (sequencer or lease candidate), CA |
| org2 host | peer0.org2 (lease candidate) |
| org3 host (optional) | peer0.org3 (third lease candidate, so a majority survives one crash) |
| 2 to 4 load hosts | `vlload run`, one worker each |

Every peer and the orderer on its own machine; load hosts separate from peers, so that load
generation does not take CPU from the system under test. Synchronise clocks with NTP: workers
start together at `-start-at`, and lease safety assumes bounded clock-rate drift.

## Turning the Virtual Ledger on and off

Two switches, both needed to run the Virtual Ledger flow:

1. **Per peer (environment):** `CORE_PEER_SHARDLOG_ENABLED=true` plus the shard list
   `CORE_PEER_SHARDLOG_SHARDS="mychannel=bank"`, and either
   `CORE_PEER_SHARDLOG_SEQUENCER_ENABLED=true` on one peer with
   `CORE_PEER_SHARDLOG_SEQUENCER_ADDRESS` on the others, or `peer.shardLog.candidates` in
   `core.yaml` for elected leaders (pin each with `signCertFile`). With
   `CORE_PEER_SHARDLOG_ENABLED=false` (the default) the peer runs stock Fabric's endorser and
   Gateway code paths.
2. **Per channel (configuration):** the application capabilities `V2_5` and
   `VL_SPECULATIVE_READS`. Commit-time validation follows the channel, never the environment,
   because every peer of a channel must validate identically; without the capability, validation
   is stock Fabric's.

For the baseline, run the same network with `CORE_PEER_SHARDLOG_ENABLED=false` on every peer
(the capability may stay on; with no peer speculating it changes nothing), and for a strict
upstream baseline, an unmodified Fabric build at `fa3476f84`.

Deploy the bank chaincode (`integration/chaincode/bank`) with the endorsement policy
`AND('Org1MSP.peer','Org2MSP.peer')`. Enable NodeOUs in every organisation's MSP: reservations
must be endorsed by peers.

## One run

```
LOAD_HOSTS="lg1 lg2" \
GATEWAYS="peer0.org1:7051,peer0.org2:9051" \
PEERS="org1=peer0.org1:7051,org2=peer0.org2:9051" \
CRED_DIR=/opt/vlload/creds MSP_ID=Org1MSP \
CLIENTS=32 HOT=2 DURATION=60s LABEL=vl-on \
scripts/vl_distributed_run.sh
```

Each worker writes its result; `summary.json` holds goodput, abort rate, attempts per commit, the
outcome mix, latency percentiles (with and without retries), fairness and a per-second timeline;
`verify.json` must say `"ok": true`. A run whose verification fails is not reported.

Open loop: `RATE=500` starts 500 transfers per second whatever the system's speed; arrivals that
find every client busy are counted as `dropped`, which locates capacity.

## Experiment matrix

| Factor | Levels |
| --- | --- |
| System | stock Fabric (fa3476f84); this branch, flag off; this branch, flag on (fixed sequencer); flag on (elected leaders) |
| Contention | 4096, 128, 16, 2 hot accounts |
| Load | 64 and 256 clients in total (closed loop); open loop at 50% and 100% of stock capacity |
| Block cutting | 500 ms and 2 s batch timeout |
| Faults | none; sequencer or leader killed at 1/3 of the run; one non-confirming client |
| Repetitions | 5 per cell, interleaved across systems, mean with 95% confidence intervals |

Record, besides `vlload`'s results, the CPU time of every peer and orderer process (for example
`pidstat -u 1 -p <pid>`), so that the cost per committed transaction can be compared.

## Status

`vlload` is unit-tested against an in-process gateway that models stock Fabric's MVCC (two workers
on shared hot accounts, merge, verification of divergence and lost transfers, open-loop capacity,
reservation conflicts). The distributed procedure above has not yet been run: it needs the
machines and Docker, which the development host did not have.

## Open-loop load, client backoff, cloud preparation (2026-12-14)

- **Open loop:** a contention workload may set `rate=<n>` (transfers per second, fractional allowed), e.g.
  `VL_BENCH_WORKLOADS="hot=16,clients=1024,rate=25"`. Transfers then arrive as a Poisson process drawn from the
  workload's seed (every system is offered the same transfers at the same instants); `clients` caps how many are in
  flight, and an arrival beyond the cap is counted as dropped, not sent. Results add `offered` and `dropped`;
  fairness is 0 (an open loop has no lasting clients). Closed-loop workloads are unchanged.
- **Client retry policy:** `VL_BENCH_BACKOFF=exp` gives exponential backoff with full jitter (uniform in
  [0, min(2 s, 10 ms x 2^(attempt-1))]) instead of 1-20 ms jitter, for a tuned stock Fabric baseline; recorded as
  `backoff` in every result.
- **Driver:** `hf/scripts/vl_four_machine_campaign.py` takes `VL_HOSTS_FILE`, runs one network at a time by default
  in a seeded random order (`ORDER_SEED`), and `PRESET=icdcs` selects the evaluation plan of `ICDCS_PLAN.md`
  (experiments 21-24: open-loop curves, block-time sweep, stock with backoff, extra repetitions).
- **`hf/scripts/vl_cloud_prepare.sh hosts.json`:** checks every machine (CPU, memory, free disk and file system of
  the run area, clock sync, rsync, python3, taskset), creates `/var/tmp/vldist`, and checks that every machine
  reaches every other on the campaign's port range; prints "ready" or what to fix, and changes nothing else.

## Three organisations (`VL_ORGS=3`)

All three suites (experiments, contention benchmark, failover) take `VL_ORGS` (2, the default, or 3). With 3,
Org3 joins the channel with the same number of peers as the others, the endorsement policy names all three
(`AND('Org1MSP.peer','Org2MSP.peer','Org3MSP.peer')`), each organisation's peer0 is a gateway (client threads are
spread over them), sequencer candidates alternate over the three organisations (failover: one per organisation),
and the fixed sequencer stays on Org1's peer with the other two forwarding to it. nwo's three-organisation network
leaves Org3 without node OUs, so a policy naming `Org3MSP.peer` could never be met; `baseConfig` turns them on.
Checked on one machine (2026-12-14): stock Fabric, the fixed sequencer, the lease mode and the Raft mode, the
contention benchmark and a Raft failover each committed with every balance, conservation and commit-hash check
passing; the two-organisation default is unchanged.

## Four machines, every organisation on its own server (campaign of 2026-11-12)

The harness now places every node on one of several machines, and every node listens on its machine's own
network address: nodes on different machines talk to each other directly, and the clients reach every node
directly. No delay is added and no tunnel carries Fabric traffic; SSH only copies files, starts and stops the
nodes, and reads their logs and CPU time. This replaces the forwarded-port mode described in the next section.

| Machine | Role in every run |
| --- | --- |
| vedan (192.168.50.59; 2x Xeon E5-2690 v4, 56 threads) | Org1's peers and orderer 1 |
| varuna (192.168.50.54; 2x EPYC 7452, 128 threads; shared with another user's jobs) | Org2's peers and orderer 2 |
| ocs (192.168.161.119; Xeon Gold 6338, 4 CPUs; a live web and database server) | orderer 3 |
| laptop (Wi-Fi) | the clients (the test process) and the campaign driver |

Endorsement needs both organisations and ordering needs two of the three orderers, so every transaction crosses
the network between the servers, and every client request crosses the laptop's Wi-Fi.

| Variable | Meaning |
| --- | --- |
| `VL_DIST_HOSTS` | `name=user@address;...` the machines |
| `VL_DIST_NODES_<name>` | node IDs placed there; a pattern such as `Org1.*` matches every peer of Org1 |
| `VL_DIST_SSH_<name>` | ssh options for it, typically the `ControlPath` of an open connection |
| `VL_DIST_CPUS_<name>` | optional `taskset` CPU list for its nodes |
| `VL_DIST_ORDERERS` | size of the channel's Raft ordering cluster |
| `VL_DIST_MIN_FREE_MB` | a run is refused if a machine has less free disk (default 1500) |
| `VL_DIST_WAL_SEGMENT_MB` | the orderers' Raft WAL segment size (etcd's default 64 MB is preallocated per orderer) |
| `VL_DIST_KEEP_LOGS` | where to keep the nodes' logs (one directory per machine) |
| `VL_BENCH_BUILD_SERVER` | a running build server (`VL_BENCH_SERVE_BUILDS=1`), so parallel runs share one set of binaries |

How it works:

- `nwo.Network.Hosts` maps a node to its machine's address; the generated `core.yaml`, `orderer.yaml`,
  `configtx.yaml` (anchor peers, orderer endpoints, Raft consenters) and the address helpers use it, and the
  machine's address is added to the node's TLS certificate. Without `Hosts` every node is on `127.0.0.1`, as before.
- The chaincode runs on its peer's machine and its listener stays on `127.0.0.1`. The binary chaincode builder's
  scripts read JSON with `jq`, which varuna lacks (and we cannot install there); the run's copy of the builder
  reads it with `python3` instead.
- The network directory has the same absolute path on every machine (`/var/tmp/vldist`); one shared copy of the
  binaries per machine is hard-linked into each run's directory.
- `scripts/vl_four_machine_campaign.py` runs 16 networks at a time (lanes), each with its own ports, its own three
  CPU threads on vedan and on varuna and its own SSH connections, longest runs first; a failed run is kept as
  `.failed.json` and retried once. `scripts/vl_four_machine_analyze.py` summarises the results.
- ocs has 4.6 GB of free disk for 16 orderers at once, so every orderer (on all three servers, for every system
  alike) uses 8 MB Raft WAL segments instead of etcd's 64 MB.

## Two machines, every node placed (experiments 18-20)

This mode has been replaced by the four-machine mode above; the description is kept for the results of 2026-11-11.

The integration harness could place any orderer or peer on a second machine
(`integration/vlbench/distributed_test.go`); the experiment, benchmark and failover suites all use it. The
network is generated here as usual; with `VL_DIST_REMOTE` set, the nodes named in `VL_DIST_REMOTE_NODES` are
started on that machine, as their own processes with their own CPUs, disk and clock, and the rest, with the
clients, run here. No delay is added: every message between the organisations crosses the real network.

| Variable | Meaning |
| --- | --- |
| `VL_DIST_REMOTE` | `user@host` of the other machine |
| `VL_DIST_SSH` | ssh options, typically the `ControlPath` of an open master connection |
| `VL_DIST_REMOTE_NODES` | node IDs to run there, e.g. `OrdererOrg.orderer1,OrdererOrg.orderer2,Org1.peer0,Org1.peer1` |
| `VL_DIST_REMOTE_CPUS` | optional `taskset` CPU list for the remote nodes |
| `VL_DIST_ORDERERS` | size of the channel's Raft ordering cluster (default 1) |
| `VL_DIST_KEEP_LOGS` | where to keep the remote nodes' logs |

How it works:

- The network directory has the **same absolute path on both machines** (`TMPDIR=/var/tmp/vldist`), so the
  generated configuration needs no rewriting; it is copied with rsync, together with the peer and orderer
  binaries and the chaincode binary (`CGO_ENABLED=0`, so they run on both machines).
- Every node listens on `127.0.0.1` of its own machine; the peers' address auto-detection is off and their
  chaincode listener is bound to `127.0.0.1`, so nothing listens on either machine's network. The ports of the
  remote nodes are forwarded here (`ssh -L`) and those of the local nodes there (`ssh -R`) through one SSH
  connection, so each node reaches every other at the same address and the TLS certificates need no host names.
  This is needed because the server cannot reach a laptop behind address translation. The bytes cross the
  network inside SSH: encrypted once more and multiplexed on one TCP connection, which is not how a production
  deployment would connect, but nothing is simulated.
- Remote nodes are started over SSH (`setsid`, pinned with `taskset`), watched for their start message, stopped
  with `kill`, and their CPU time is read from `/proc` there and added to the run's CPU accounting. At the end
  the forwards are cancelled, the logs fetched, and the remote copy removed.
- `scripts/vl_distributed_campaign.sh` runs experiments 18 (experiment 1's base point at 0% and 40%
  dependency), 19 (the contention benchmark) and 20 (failover) with three repetitions, alternating the order of
  the systems, measuring the round trip before every run and reopening a dropped master connection. A run that
  fails, for example because the Wi-Fi dropped, is kept as `.failed.json` and not used.

Placement used: Org1's peers and orderers 1 and 2 of the three-node Raft ordering cluster on the server; Org2's
peers, orderer 3 and the clients on the laptop. Endorsement needs both organisations, so every transaction
crosses the network; ordering needs two of the three orderers, so a block is cut on the server and fetched by the
laptop's peers over the network.
