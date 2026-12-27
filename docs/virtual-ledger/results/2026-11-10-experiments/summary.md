# Virtual Ledger experiment campaign

Results: `/home/jimmy2683/Hyperledger/hf/docs/virtual-ledger/results/2026-11-10-experiments`. Mean ± sample standard deviation over repetitions (n per cell in brackets).
stock = original Fabric; vl = Virtual Ledger, sequencer cluster of 3; vl1 = cluster of 1; vlN = cluster of N.

## Experiment 1: vs number of transactions (dep 40%, 32 threads, retries)

| transactions | stock commit (s) | stock rejects/tx | stock tput (tx/s) | vl1 commit (s) | vl1 rejects/tx | vl1 tput (tx/s) | vl3 commit (s) | vl3 rejects/tx | vl3 tput (tx/s) |
|---|---|---|---|---|---|---|---|---|---|
| 1000 | 1.81 ± 0.11 [3] | 2.18 ± 0.13 | 16.4 ± 1.3 | 0.58 ± 0.01 [3] | 0.09 ± 0.00 | 53.5 ± 0.6 | 0.59 ± 0.00 [3] | 0.09 ± 0.01 | 53.5 ± 0.3 |
| 2000 | 1.93 ± 0.09 [3] | 2.33 ± 0.14 | 16.0 ± 0.9 | 0.58 ± 0.01 [3] | 0.08 ± 0.01 | 54.3 ± 0.5 | 0.59 ± 0.01 [3] | 0.08 ± 0.01 | 54.2 ± 0.5 |
| 3000 | 1.90 ± 0.06 [3] | 2.33 ± 0.05 | 16.5 ± 0.4 | 0.59 ± 0.01 [3] | 0.09 ± 0.00 | 54.4 ± 0.5 | 0.59 ± 0.01 [3] | 0.09 ± 0.00 | 54.4 ± 0.5 |
| 4000 | 1.87 ± 0.01 [3] | 2.29 ± 0.03 | 16.8 ± 0.2 | 0.59 ± 0.01 [3] | 0.09 ± 0.01 | 54.5 ± 0.6 | 0.59 ± 0.01 [3] | 0.09 ± 0.01 | 54.6 ± 0.6 |
| 5000 | 1.89 ± 0.03 [3] | 2.30 ± 0.10 | 16.7 ± 0.4 | 0.59 ± 0.01 [3] | 0.09 ± 0.01 | 54.3 ± 0.6 | 0.59 ± 0.01 [3] | 0.09 ± 0.01 | 54.3 ± 0.5 |

## Experiment 2: vs dependency (1000 transactions, 32 threads, retries)

| dependency_pct | stock commit (s) | stock rejects/tx | stock tput (tx/s) | vl1 commit (s) | vl1 rejects/tx | vl1 tput (tx/s) | vl3 commit (s) | vl3 rejects/tx | vl3 tput (tx/s) |
|---|---|---|---|---|---|---|---|---|---|
| 0 | 0.57 ± 0.01 [3] | 0.00 ± 0.00 | 54.5 ± 0.5 | 0.59 ± 0.01 [3] | 0.00 ± 0.00 | 53.3 ± 0.6 | 0.59 ± 0.01 [3] | 0.00 ± 0.00 | 53.4 ± 0.7 |
| 10 | 0.62 ± 0.02 [3] | 0.08 ± 0.02 | 47.8 ± 1.0 | 0.59 ± 0.01 [3] | 0.00 ± 0.00 | 53.4 ± 0.9 | 0.58 ± 0.00 [3] | 0.00 ± 0.00 | 53.6 ± 0.4 |
| 20 | 0.99 ± 0.03 [3] | 0.73 ± 0.06 | 28.8 ± 2.0 | 0.59 ± 0.01 [3] | 0.01 ± 0.00 | 53.4 ± 0.6 | 0.59 ± 0.01 [3] | 0.01 ± 0.00 | 53.5 ± 0.7 |
| 30 | 1.35 ± 0.06 [3] | 1.36 ± 0.14 | 21.9 ± 0.8 | 0.59 ± 0.01 [3] | 0.04 ± 0.01 | 53.3 ± 0.9 | 0.59 ± 0.01 [3] | 0.04 ± 0.01 | 53.4 ± 0.7 |
| 40 | 1.83 ± 0.10 [3] | 2.19 ± 0.18 | 16.3 ± 0.8 | 0.59 ± 0.01 [3] | 0.08 ± 0.01 | 53.2 ± 0.7 | 0.58 ± 0.00 [3] | 0.08 ± 0.01 | 53.7 ± 0.4 |
| 50 | 2.29 ± 0.04 [3] | 3.01 ± 0.04 | 13.2 ± 0.2 | 0.59 ± 0.01 [3] | 0.16 ± 0.01 | 53.3 ± 0.8 | 0.59 ± 0.01 [3] | 0.15 ± 0.01 | 53.3 ± 0.6 |

## Experiment 3: vs client threads (1000 transactions, dep 40%, retries)

| threads | stock commit (s) | stock rejects/tx | stock tput (tx/s) | vl1 commit (s) | vl1 rejects/tx | vl1 tput (tx/s) | vl3 commit (s) | vl3 rejects/tx | vl3 tput (tx/s) |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 0.52 ± 0.00 [3] | 0.00 ± 0.00 | 1.9 ± 0.0 | 0.52 ± 0.00 [3] | 0.00 ± 0.00 | 1.9 ± 0.0 | 0.52 ± 0.00 [3] | 0.00 ± 0.00 | 1.9 ± 0.0 |
| 2 | 0.53 ± 0.00 [3] | 0.02 ± 0.00 | 3.8 ± 0.0 | 0.52 ± 0.00 [3] | 0.00 ± 0.00 | 3.8 ± 0.0 | 0.52 ± 0.00 [3] | 0.00 ± 0.00 | 3.8 ± 0.0 |
| 4 | 0.56 ± 0.00 [3] | 0.07 ± 0.01 | 7.1 ± 0.0 | 0.53 ± 0.00 [3] | 0.00 ± 0.00 | 7.6 ± 0.0 | 0.53 ± 0.00 [3] | 0.00 ± 0.00 | 7.6 ± 0.0 |
| 8 | 0.66 ± 0.03 [3] | 0.25 ± 0.05 | 12.0 ± 0.5 | 0.54 ± 0.00 [3] | 0.00 ± 0.00 | 14.9 ± 0.0 | 0.54 ± 0.00 [3] | 0.00 ± 0.00 | 14.9 ± 0.0 |
| 16 | 0.97 ± 0.04 [3] | 0.78 ± 0.08 | 16.1 ± 0.8 | 0.55 ± 0.00 [3] | 0.02 ± 0.01 | 28.7 ± 0.1 | 0.55 ± 0.00 [3] | 0.02 ± 0.01 | 28.7 ± 0.0 |
| 32 | 1.87 ± 0.03 [3] | 2.29 ± 0.04 | 15.8 ± 0.5 | 0.58 ± 0.00 [3] | 0.09 ± 0.00 | 53.7 ± 0.0 | 0.58 ± 0.00 [3] | 0.09 ± 0.00 | 53.7 ± 0.1 |

## Experiment 4: vs sequencer cluster size (8 peers, 1000 transactions, dep 40%, 32 threads)

| cluster_size | stock commit (s) | stock rejects/tx | stock tput (tx/s) | vl1 commit (s) | vl1 rejects/tx | vl1 tput (tx/s) | vl3 commit (s) | vl3 rejects/tx | vl3 tput (tx/s) | vl5 commit (s) | vl5 rejects/tx | vl5 tput (tx/s) | vl7 commit (s) | vl7 rejects/tx | vl7 tput (tx/s) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 0 | 1.92 ± 0.08 [3] | 2.18 ± 0.13 | 15.5 ± 0.8 | – [0] | – | – | – [0] | – | – | – [0] | – | – | – [0] | – | – |
| 1 | – [0] | – | – | 0.62 ± 0.00 [3] | 0.08 ± 0.00 | 50.7 ± 0.1 | – [0] | – | – | – [0] | – | – | – [0] | – | – |
| 3 | – [0] | – | – | – [0] | – | – | 0.62 ± 0.00 [3] | 0.08 ± 0.00 | 50.5 ± 0.0 | – [0] | – | – | – [0] | – | – |
| 5 | – [0] | – | – | – [0] | – | – | – [0] | – | – | 0.62 ± 0.00 [3] | 0.08 ± 0.01 | 50.6 ± 0.1 | – [0] | – | – |
| 7 | – [0] | – | – | – [0] | – | – | – [0] | – | – | – [0] | – | – | 0.62 ± 0.00 [3] | 0.07 ± 0.00 | 50.5 ± 0.1 |

## Experiment 5: response time without retries (dep 40%, 32 threads)

| transactions | system | all (s) | committed (s) | aborted (s) | aborted share | tput (tx/s) |
|---|---|---|---|---|---|---|
| 1000 | stock | 0.57 ± 0.00 | 0.57 ± 0.00 | 0.57 ± 0.00 | 0.27 ± 0.02 | 39.7 ± 0.9 |
| 1000 | vl3 | 0.54 ± 0.01 | 0.57 ± 0.00 | 0.09 ± 0.00 | 0.08 ± 0.01 | 54.6 ± 0.2 |
| 1000 | vl1 | 0.54 ± 0.00 | 0.58 ± 0.00 | 0.10 ± 0.00 | 0.08 ± 0.00 | 54.5 ± 0.3 |
| 2000 | stock | 0.57 ± 0.00 | 0.57 ± 0.00 | 0.57 ± 0.00 | 0.27 ± 0.01 | 40.5 ± 0.4 |
| 2000 | vl3 | 0.54 ± 0.01 | 0.57 ± 0.00 | 0.09 ± 0.00 | 0.08 ± 0.01 | 54.4 ± 0.4 |
| 2000 | vl1 | 0.54 ± 0.00 | 0.58 ± 0.00 | 0.10 ± 0.00 | 0.07 ± 0.00 | 54.5 ± 0.2 |
| 3000 | stock | 0.57 ± 0.00 | 0.57 ± 0.00 | 0.57 ± 0.00 | 0.27 ± 0.00 | 40.5 ± 0.1 |
| 3000 | vl3 | 0.54 ± 0.00 | 0.57 ± 0.00 | 0.10 ± 0.00 | 0.08 ± 0.00 | 54.4 ± 0.0 |
| 3000 | vl1 | 0.54 ± 0.00 | 0.58 ± 0.00 | 0.09 ± 0.00 | 0.07 ± 0.00 | 54.7 ± 0.1 |
| 4000 | stock | 0.57 ± 0.00 | 0.57 ± 0.00 | 0.57 ± 0.00 | 0.28 ± 0.00 | 40.4 ± 0.2 |
| 4000 | vl3 | 0.54 ± 0.00 | 0.58 ± 0.00 | 0.09 ± 0.00 | 0.08 ± 0.01 | 54.6 ± 0.2 |
| 4000 | vl1 | 0.54 ± 0.00 | 0.58 ± 0.00 | 0.10 ± 0.00 | 0.08 ± 0.00 | 54.6 ± 0.1 |
| 5000 | stock | 0.57 ± 0.00 | 0.57 ± 0.00 | 0.57 ± 0.00 | 0.27 ± 0.01 | 40.5 ± 0.7 |
| 5000 | vl3 | 0.54 ± 0.00 | 0.58 ± 0.00 | 0.10 ± 0.00 | 0.08 ± 0.00 | 54.5 ± 0.1 |
| 5000 | vl1 | 0.54 ± 0.01 | 0.57 ± 0.01 | 0.09 ± 0.00 | 0.08 ± 0.00 | 54.9 ± 0.5 |

## Experiment 8: one-way delay between nodes (dep 40%, 1000 transactions, 32 threads)

| delay | system | commit (s) | rejects/tx | tput (tx/s) |
|---|---|---|---|---|
| 10ms | stock | 2.00 ± 0.08 | 2.18 ± 0.13 | 14.8 ± 0.8 |
| 10ms | vl3 | 0.65 ± 0.00 | 0.08 ± 0.01 | 47.9 ± 0.2 |
| 25ms | stock | 2.39 ± 0.10 | 2.18 ± 0.13 | 12.4 ± 0.7 |
| 25ms | vl3 | 0.65 ± 0.02 | 0.07 ± 0.01 | 48.2 ± 1.6 |
| 50ms | stock | 3.04 ± 0.12 | 2.18 ± 0.13 | 9.7 ± 0.5 |
| 50ms | vl3 | 0.86 ± 0.01 | 0.07 ± 0.02 | 35.9 ± 0.7 |

## Experiment 9: Fabric's default 2 s batch timeout

| batch | system | commit (s) | rejects/tx | tput (tx/s) |
|---|---|---|---|---|
| 2s | stock | 6.56 ± 0.28 | 2.18 ± 0.13 | 4.5 ± 0.3 |
| 2s | vl3 | 2.08 ± 0.00 | 0.09 ± 0.00 | 15.0 ± 0.0 |

## Experiment 10: size of the hot-key set (dep 40%)

| hot | system | commit (s) | rejects/tx | tput (tx/s) |
|---|---|---|---|---|
| 1 | stock | 6.86 ± 0.33 | 11.18 ± 0.62 | 4.5 ± 0.2 |
| 1 | vl3 | 0.58 ± 0.00 | 0.50 ± 0.05 | 53.6 ± 0.1 |
| 16 | stock | 0.73 ± 0.01 | 0.27 ± 0.02 | 41.9 ± 0.0 |
| 16 | vl3 | 0.59 ± 0.01 | 0.00 ± 0.00 | 53.4 ± 0.5 |

## Experiment 6: the earlier contention benchmark, after the hardening (30 s per workload)

| hot | clients | stock goodput | vl goodput | vl-leased goodput | vl/stock | stock p99 (s) | vl p99 (s) | stock fairness | vl fairness |
|---|---|---|---|---|---|---|---|---|---|
| 4096 | 1 | 1.9 ± 0.0 | 1.9 ± 0.0 | 1.9 ± 0.0 | 0.99 | 0.52 ± 0.00 | 0.52 ± 0.00 | 1.00 ± 0.00 | 1.00 ± 0.00 |
| 4096 | 64 | 103.7 ± 0.3 | 104.5 ± 0.0 | 104.5 ± 0.0 | 1.01 | 1.19 ± 0.00 | 0.64 ± 0.00 | 1.00 ± 0.00 | 1.00 ± 0.00 |
| 128 | 64 | 50.9 ± 0.5 | 104.5 ± 0.0 | 103.8 ± 1.2 | 2.05 | 5.36 ± 0.03 | 0.65 ± 0.00 | 0.97 ± 0.01 | 1.00 ± 0.00 |
| 16 | 64 | 11.7 ± 0.2 | 103.1 ± 1.2 | 103.1 ± 1.2 | 8.81 | 22.68 ± 0.91 | 0.65 ± 0.00 | 0.69 ± 0.03 | 1.00 ± 0.00 |
| 2 | 64 | 1.7 ± 0.0 | 44.1 ± 0.4 | 43.1 ± 0.7 | 25.97 | 27.31 ± 2.56 | 4.67 ± 0.07 | 0.18 ± 0.04 | 0.94 ± 0.03 |
| 4096 | 256 | 877.9 ± 36.9 | 745.2 ± 1.7 | 756.7 ± 14.5 | 0.85 | 0.81 ± 0.03 | 0.59 ± 0.02 | 1.00 ± 0.00 | 1.00 ± 0.00 |
| 2 | 256 | 5.2 ± 0.1 | 10.1 ± 0.4 | 10.1 ± 0.2 | 1.93 | 10.81 ± 0.33 | 11.88 ± 0.60 | 0.32 ± 0.01 | 0.54 ± 0.04 |

## Experiment 7: leader failover (mean goodput over the run)

- vanilla (hot 16, 32 clients): 11.1 ± 0.1 transfers/s over 3 run(s)
  - e7-vanilla-r1: killed Org1.peer0 at 20.0 s; goodput before 10.7/s, after 11.1/s
  - e7-vanilla-r2: killed Org1.peer0 at 20.0 s; goodput before 11.2/s, after 10.9/s
  - e7-vanilla-r3: killed Org1.peer0 at 20.0 s; goodput before 11.1/s, after 11.2/s
- vl-leased (hot 16, 32 clients): 50.2 ± 0.4 transfers/s over 3 run(s)
  - e7-vl-leased-r1: killed Org2.peer0 at 20.0 s; new leader Org1.peer1 at 25.6 s; goodput before 54.4/s, until the new leader 10.8/s, after 54.8/s
  - e7-vl-leased-r2: killed Org2.peer0 at 20.0 s; new leader Org1.peer1 at 25.2 s; goodput before 52.8/s, until the new leader 15.8/s, after 55.5/s
  - e7-vl-leased-r3: killed Org2.peer0 at 20.0 s; new leader Org1.peer1 at 26.7 s; goodput before 54.4/s, until the new leader 11.1/s, after 55.3/s

## Conflicts the client does not see (from the peers' logs; the gateway that reaches the leader over the network)

| experiment | cluster | rep | reservation conflicts per committed tx | first-try conflict share (bounds) |
|---|---|---|---|---|
| 1 | 1 | 1 | 0.56 | 22–36% |
| 1 | 1 | 2 | 0.59 | 23–37% |
| 1 | 1 | 3 | 0.68 | 25–40% |
| 1 | 3 | 1 | 0.62 | 24–39% |
| 1 | 3 | 2 | 0.60 | 23–37% |
| 1 | 3 | 3 | 0.61 | 23–38% |
| 5 | 1 | 1 | 0.56 | 21–34% |
| 5 | 1 | 2 | 0.55 | 21–34% |
| 5 | 1 | 3 | 0.61 | 23–37% |
| 5 | 3 | 1 | 0.53 | 20–32% |
| 5 | 3 | 2 | 0.57 | 21–34% |
| 5 | 3 | 3 | 0.58 | 22–35% |

## Experiments 11 to 13: the Gateway's re-endorsements off (peer.shardLog.reserveConflictRetries 0)

Results: `/home/jimmy2683/Hyperledger/hf/docs/virtual-ledger/results/2026-11-10-followup`. vl3 = cluster 3 with the default 2 re-endorsements (experiments 1, 5, 6 above); vl3-r0 = cluster 3 with none (experiments 11, 12, 13); same host, same transaction-mix seeds.

### With client retries (experiment 1 against 11)

| transactions | stock commit (s) | vl3 commit (s) | vl3-r0 commit (s) | stock rejects/tx | vl3 rejects/tx | vl3-r0 rejects/tx | stock tput | vl3 tput | vl3-r0 tput |
|---|---|---|---|---|---|---|---|---|---|
| 1000 | 1.81 ± 0.11 | 0.59 ± 0.00 | 0.58 ± 0.02 | 2.18 ± 0.13 | 0.09 ± 0.01 | 0.53 ± 0.02 | 16.4 ± 1.3 | 53.5 ± 0.3 | 54.2 ± 1.4 |
| 2000 | 1.93 ± 0.09 | 0.59 ± 0.01 | 0.59 ± 0.02 | 2.33 ± 0.14 | 0.08 ± 0.01 | 0.53 ± 0.02 | 16.0 ± 0.9 | 54.2 ± 0.5 | 54.0 ± 1.6 |
| 3000 | 1.90 ± 0.06 | 0.59 ± 0.01 | 0.59 ± 0.01 | 2.33 ± 0.05 | 0.09 ± 0.00 | 0.54 ± 0.01 | 16.5 ± 0.4 | 54.4 ± 0.5 | 53.9 ± 1.3 |
| 4000 | 1.87 ± 0.01 | 0.59 ± 0.01 | 0.59 ± 0.02 | 2.29 ± 0.03 | 0.09 ± 0.01 | 0.54 ± 0.01 | 16.8 ± 0.2 | 54.6 ± 0.6 | 54.4 ± 1.8 |
| 5000 | 1.89 ± 0.03 | 0.59 ± 0.01 | 0.59 ± 0.01 | 2.30 ± 0.10 | 0.09 ± 0.01 | 0.53 ± 0.03 | 16.7 ± 0.4 | 54.3 ± 0.5 | 54.0 ± 1.0 |

### Each transaction sent once (experiment 5 against 12)

| transactions | system | all (s) | committed (s) | aborted (s) | aborted share | tput (tx/s) |
|---|---|---|---|---|---|---|
| 1000 | stock | 0.57 ± 0.00 | 0.57 ± 0.00 | 0.57 ± 0.00 | 0.27 ± 0.02 | 39.7 ± 0.9 |
| 1000 | vl3 | 0.54 ± 0.01 | 0.57 ± 0.00 | 0.09 ± 0.00 | 0.08 ± 0.01 | 54.6 ± 0.2 |
| 1000 | vl3-r0 | 0.44 ± 0.01 | 0.56 ± 0.02 | 0.05 ± 0.02 | 0.24 ± 0.02 | 54.2 ± 2.0 |
| 2000 | stock | 0.57 ± 0.00 | 0.57 ± 0.00 | 0.57 ± 0.00 | 0.27 ± 0.01 | 40.5 ± 0.4 |
| 2000 | vl3 | 0.54 ± 0.01 | 0.57 ± 0.00 | 0.09 ± 0.00 | 0.08 ± 0.01 | 54.4 ± 0.4 |
| 2000 | vl3-r0 | 0.44 ± 0.02 | 0.56 ± 0.02 | 0.05 ± 0.01 | 0.24 ± 0.01 | 55.2 ± 2.7 |
| 3000 | stock | 0.57 ± 0.00 | 0.57 ± 0.00 | 0.57 ± 0.00 | 0.27 ± 0.00 | 40.5 ± 0.1 |
| 3000 | vl3 | 0.54 ± 0.00 | 0.57 ± 0.00 | 0.10 ± 0.00 | 0.08 ± 0.00 | 54.4 ± 0.0 |
| 3000 | vl3-r0 | 0.44 ± 0.02 | 0.56 ± 0.02 | 0.05 ± 0.02 | 0.24 ± 0.00 | 55.4 ± 2.4 |
| 4000 | stock | 0.57 ± 0.00 | 0.57 ± 0.00 | 0.57 ± 0.00 | 0.28 ± 0.00 | 40.4 ± 0.2 |
| 4000 | vl3 | 0.54 ± 0.00 | 0.58 ± 0.00 | 0.09 ± 0.00 | 0.08 ± 0.01 | 54.6 ± 0.2 |
| 4000 | vl3-r0 | 0.44 ± 0.02 | 0.56 ± 0.02 | 0.05 ± 0.01 | 0.24 ± 0.00 | 55.3 ± 2.1 |
| 5000 | stock | 0.57 ± 0.00 | 0.57 ± 0.00 | 0.57 ± 0.00 | 0.27 ± 0.01 | 40.5 ± 0.7 |
| 5000 | vl3 | 0.54 ± 0.00 | 0.58 ± 0.00 | 0.10 ± 0.00 | 0.08 ± 0.00 | 54.5 ± 0.1 |
| 5000 | vl3-r0 | 0.44 ± 0.01 | 0.56 ± 0.01 | 0.06 ± 0.01 | 0.24 ± 0.01 | 55.0 ± 1.0 |

### Contention and capacity (experiment 6 against 13; 30 s per workload)

| hot | clients | stock goodput | vl3 goodput | vl3-r0 goodput | vl3-r0/stock | vl3 rejected attempts | vl3-r0 rejected attempts | vl3 peer CPU ms per attempt | vl3-r0 peer CPU ms per attempt | vl3 peer CPU ms per commit | vl3-r0 peer CPU ms per commit | vl3 p99 (s) | vl3-r0 p99 (s) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 16 | 64 | 11.7 ± 0.2 | 103.1 ± 1.2 | 97.6 ± 18.7 | 8.34 | 0.54 ± 0.00 | 0.81 ± 0.02 | 15.1 ± 0.0 | 6.1 ± 0.6 | 33.7 ± 0.3 | 33.0 ± 6.5 | 0.65 ± 0.00 | 1.60 ± 1.30 |
| 2 | 64 | 1.7 ± 0.0 | 44.1 ± 0.4 | 30.2 ± 12.3 | 17.77 | 0.91 ± 0.00 | 0.97 ± 0.00 | 11.7 ± 0.0 | 4.8 ± 0.5 | 138.4 ± 1.3 | 159.2 ± 34.6 | 4.67 ± 0.07 | 3.79 ± 1.25 |
| 4096 | 256 | 877.9 ± 36.9 | 745.2 ± 1.7 | 561.7 ± 131.0 | 0.64 | 0.05 ± 0.02 | 0.11 ± 0.01 | 7.4 ± 0.1 | 7.6 ± 0.6 | 7.9 ± 0.1 | 8.6 ± 0.6 | 0.59 ± 0.02 | 0.89 ± 0.19 |
| 2 | 256 | 5.2 ± 0.1 | 10.1 ± 0.4 | 6.6 ± 2.4 | 1.27 | 0.99 ± 0.00 | 0.99 ± 0.00 | 5.5 ± 0.1 | 4.1 ± 0.4 | 628.6 ± 19.3 | 725.8 ± 80.7 | 11.88 ± 0.60 | 12.65 ± 4.58 |

Correctness of experiments 11 to 13 (included in the total below unless they came from --followup): 42 measured points; 146130 account balances checked on every peer; 0 with a failed check.

## Correctness

318 measured points; 746447 account balances checked on every peer; 0 with a failed check (balances, conservation or equal commit hashes; the failover runs check balances and conservation on the surviving peers).
