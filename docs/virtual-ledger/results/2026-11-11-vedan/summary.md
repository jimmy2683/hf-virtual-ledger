# Virtual Ledger experiment campaign

Results: `/home/jimmy2683/Hyperledger/hf/docs/virtual-ledger/results/2026-11-11-vedan`. Mean ± sample standard deviation over repetitions (n per cell in brackets).
stock = original Fabric; vl = Virtual Ledger, sequencer cluster of 3; vl1 = cluster of 1; vlN = cluster of N.

## Experiment 1: vs number of transactions (dep 40%, 32 threads, retries)

| transactions | stock commit (s) | stock rejects/tx | stock tput (tx/s) | vl1 commit (s) | vl1 rejects/tx | vl1 tput (tx/s) | vl3 commit (s) | vl3 rejects/tx | vl3 tput (tx/s) |
|---|---|---|---|---|---|---|---|---|---|
| 1000 | 1.73 ± 0.07 [3] | 2.18 ± 0.13 | 17.1 ± 0.9 | 0.55 ± 0.00 [3] | 0.08 ± 0.00 | 56.5 ± 0.1 | 0.55 ± 0.00 [3] | 0.08 ± 0.00 | 56.4 ± 0.1 |
| 2000 | 1.82 ± 0.07 [3] | 2.33 ± 0.14 | 17.0 ± 0.8 | 0.56 ± 0.00 [3] | 0.08 ± 0.01 | 57.2 ± 0.1 | 0.56 ± 0.00 [3] | 0.08 ± 0.01 | 57.1 ± 0.0 |
| 3000 | 1.81 ± 0.03 [3] | 2.33 ± 0.05 | 17.3 ± 0.2 | 0.55 ± 0.00 [3] | 0.08 ± 0.00 | 57.5 ± 0.1 | 0.56 ± 0.00 [3] | 0.08 ± 0.00 | 57.5 ± 0.1 |
| 4000 | 1.79 ± 0.02 [3] | 2.29 ± 0.03 | 17.6 ± 0.2 | 0.56 ± 0.00 [3] | 0.09 ± 0.01 | 57.6 ± 0.0 | 0.56 ± 0.00 [3] | 0.08 ± 0.01 | 57.6 ± 0.1 |
| 5000 | 1.80 ± 0.05 [3] | 2.30 ± 0.10 | 17.5 ± 0.6 | 0.56 ± 0.00 [3] | 0.08 ± 0.01 | 57.3 ± 0.1 | 0.56 ± 0.00 [3] | 0.08 ± 0.01 | 57.3 ± 0.1 |

## Experiment 2: vs dependency (1000 transactions, 32 threads, retries)

| dependency_pct | stock commit (s) | stock rejects/tx | stock tput (tx/s) | vl1 commit (s) | vl1 rejects/tx | vl1 tput (tx/s) | vl3 commit (s) | vl3 rejects/tx | vl3 tput (tx/s) |
|---|---|---|---|---|---|---|---|---|---|
| 0 | 0.55 ± 0.00 [3] | 0.00 ± 0.00 | 57.0 ± 0.2 | 0.56 ± 0.00 [3] | 0.00 ± 0.00 | 56.1 ± 0.2 | 0.56 ± 0.00 [3] | 0.00 ± 0.00 | 56.3 ± 0.1 |
| 10 | 0.60 ± 0.01 [3] | 0.08 ± 0.02 | 49.8 ± 0.8 | 0.56 ± 0.00 [3] | 0.00 ± 0.00 | 56.1 ± 0.3 | 0.56 ± 0.00 [3] | 0.00 ± 0.00 | 56.3 ± 0.2 |
| 20 | 0.95 ± 0.04 [3] | 0.73 ± 0.06 | 30.0 ± 2.4 | 0.56 ± 0.00 [3] | 0.01 ± 0.00 | 56.1 ± 0.2 | 0.56 ± 0.00 [3] | 0.01 ± 0.00 | 56.2 ± 0.1 |
| 30 | 1.29 ± 0.07 [3] | 1.36 ± 0.14 | 22.9 ± 1.1 | 0.56 ± 0.00 [3] | 0.04 ± 0.00 | 56.2 ± 0.1 | 0.56 ± 0.00 [3] | 0.03 ± 0.00 | 56.3 ± 0.1 |
| 40 | 1.74 ± 0.10 [3] | 2.20 ± 0.18 | 17.0 ± 0.8 | 0.56 ± 0.00 [3] | 0.08 ± 0.01 | 56.2 ± 0.1 | 0.56 ± 0.00 [3] | 0.08 ± 0.01 | 56.3 ± 0.1 |
| 50 | 2.18 ± 0.02 [3] | 3.02 ± 0.04 | 13.8 ± 0.1 | 0.56 ± 0.00 [3] | 0.15 ± 0.01 | 56.3 ± 0.2 | 0.55 ± 0.00 [3] | 0.14 ± 0.02 | 56.5 ± 0.1 |

## Experiment 3: vs client threads (1000 transactions, dep 40%, retries)

| threads | stock commit (s) | stock rejects/tx | stock tput (tx/s) | vl1 commit (s) | vl1 rejects/tx | vl1 tput (tx/s) | vl3 commit (s) | vl3 rejects/tx | vl3 tput (tx/s) |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 0.51 ± 0.00 [3] | 0.00 ± 0.00 | 1.9 ± 0.0 | 0.52 ± 0.00 [3] | 0.00 ± 0.00 | 1.9 ± 0.0 | 0.52 ± 0.00 [3] | 0.00 ± 0.00 | 1.9 ± 0.0 |
| 2 | 0.52 ± 0.00 [3] | 0.02 ± 0.00 | 3.8 ± 0.0 | 0.52 ± 0.00 [3] | 0.00 ± 0.00 | 3.9 ± 0.0 | 0.52 ± 0.00 [3] | 0.00 ± 0.00 | 3.9 ± 0.0 |
| 4 | 0.56 ± 0.00 [3] | 0.07 ± 0.01 | 7.2 ± 0.1 | 0.52 ± 0.00 [3] | 0.00 ± 0.00 | 7.7 ± 0.0 | 0.52 ± 0.00 [3] | 0.00 ± 0.00 | 7.7 ± 0.0 |
| 8 | 0.65 ± 0.03 [3] | 0.25 ± 0.05 | 12.2 ± 0.5 | 0.53 ± 0.00 [3] | 0.00 ± 0.00 | 15.2 ± 0.0 | 0.53 ± 0.00 [3] | 0.00 ± 0.00 | 15.1 ± 0.0 |
| 16 | 0.95 ± 0.04 [3] | 0.78 ± 0.08 | 16.5 ± 0.8 | 0.54 ± 0.00 [3] | 0.02 ± 0.01 | 29.5 ± 0.0 | 0.54 ± 0.00 [3] | 0.02 ± 0.01 | 29.5 ± 0.1 |
| 32 | 1.79 ± 0.02 [3] | 2.29 ± 0.04 | 16.4 ± 0.5 | 0.56 ± 0.00 [3] | 0.08 ± 0.01 | 56.2 ± 0.3 | 0.56 ± 0.00 [3] | 0.08 ± 0.00 | 56.3 ± 0.1 |

## Experiment 4: vs sequencer cluster size (8 peers, 1000 transactions, dep 40%, 32 threads)

| cluster_size | stock commit (s) | stock rejects/tx | stock tput (tx/s) | vl1 commit (s) | vl1 rejects/tx | vl1 tput (tx/s) | vl3 commit (s) | vl3 rejects/tx | vl3 tput (tx/s) | vl5 commit (s) | vl5 rejects/tx | vl5 tput (tx/s) | vl7 commit (s) | vl7 rejects/tx | vl7 tput (tx/s) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 0 | 1.81 ± 0.07 [3] | 2.18 ± 0.13 | 16.4 ± 0.9 | – [0] | – | – | – [0] | – | – | – [0] | – | – | – [0] | – | – |
| 1 | – [0] | – | – | 0.58 ± 0.00 [3] | 0.07 ± 0.01 | 53.9 ± 0.1 | – [0] | – | – | – [0] | – | – | – [0] | – | – |
| 3 | – [0] | – | – | – [0] | – | – | 0.58 ± 0.00 [3] | 0.07 ± 0.00 | 53.8 ± 0.2 | – [0] | – | – | – [0] | – | – |
| 5 | – [0] | – | – | – [0] | – | – | – [0] | – | – | 0.58 ± 0.00 [3] | 0.08 ± 0.00 | 53.8 ± 0.2 | – [0] | – | – |
| 7 | – [0] | – | – | – [0] | – | – | – [0] | – | – | – [0] | – | – | 0.58 ± 0.00 [3] | 0.07 ± 0.01 | 53.8 ± 0.1 |

## Experiment 5: response time without retries (dep 40%, 32 threads)

| transactions | system | all (s) | committed (s) | aborted (s) | aborted share | tput (tx/s) |
|---|---|---|---|---|---|---|
| 1000 | stock | 0.55 ± 0.00 | 0.55 ± 0.00 | 0.55 ± 0.00 | 0.27 ± 0.02 | 41.3 ± 0.9 |
| 1000 | vl3 | 0.52 ± 0.00 | 0.55 ± 0.00 | 0.07 ± 0.00 | 0.07 ± 0.01 | 56.5 ± 0.6 |
| 1000 | vl1 | 0.52 ± 0.00 | 0.55 ± 0.00 | 0.07 ± 0.00 | 0.07 ± 0.01 | 56.9 ± 0.8 |
| 2000 | stock | 0.55 ± 0.00 | 0.55 ± 0.00 | 0.55 ± 0.00 | 0.27 ± 0.01 | 42.1 ± 0.4 |
| 2000 | vl3 | 0.52 ± 0.00 | 0.55 ± 0.00 | 0.07 ± 0.00 | 0.07 ± 0.01 | 57.4 ± 0.1 |
| 2000 | vl1 | 0.52 ± 0.00 | 0.55 ± 0.00 | 0.07 ± 0.00 | 0.07 ± 0.01 | 57.2 ± 0.3 |
| 3000 | stock | 0.55 ± 0.00 | 0.55 ± 0.00 | 0.55 ± 0.00 | 0.27 ± 0.00 | 42.2 ± 0.2 |
| 3000 | vl3 | 0.52 ± 0.00 | 0.55 ± 0.00 | 0.07 ± 0.00 | 0.07 ± 0.00 | 57.2 ± 0.1 |
| 3000 | vl1 | 0.52 ± 0.00 | 0.55 ± 0.00 | 0.07 ± 0.00 | 0.07 ± 0.00 | 57.3 ± 0.3 |
| 4000 | stock | 0.55 ± 0.00 | 0.55 ± 0.00 | 0.55 ± 0.00 | 0.28 ± 0.00 | 42.2 ± 0.3 |
| 4000 | vl3 | 0.51 ± 0.00 | 0.55 ± 0.00 | 0.07 ± 0.00 | 0.08 ± 0.00 | 57.4 ± 0.1 |
| 4000 | vl1 | 0.51 ± 0.00 | 0.55 ± 0.00 | 0.07 ± 0.00 | 0.07 ± 0.01 | 57.4 ± 0.1 |
| 5000 | stock | 0.55 ± 0.00 | 0.55 ± 0.00 | 0.55 ± 0.00 | 0.27 ± 0.01 | 42.2 ± 0.7 |
| 5000 | vl3 | 0.51 ± 0.00 | 0.55 ± 0.00 | 0.07 ± 0.00 | 0.07 ± 0.01 | 57.4 ± 0.1 |
| 5000 | vl1 | 0.51 ± 0.00 | 0.55 ± 0.00 | 0.07 ± 0.00 | 0.07 ± 0.01 | 57.5 ± 0.2 |

## Experiment 9: Fabric's default 2 s batch timeout

| batch | system | commit (s) | rejects/tx | tput (tx/s) |
|---|---|---|---|---|
| 2s | stock | 6.50 ± 0.27 | 2.18 ± 0.13 | 4.6 ± 0.3 |
| 2s | vl3 | 2.06 ± 0.00 | 0.08 ± 0.00 | 15.2 ± 0.0 |

## Experiment 10: size of the hot-key set (dep 40%)

| hot | system | commit (s) | rejects/tx | tput (tx/s) |
|---|---|---|---|---|
| 1 | stock | 6.62 ± 0.33 | 11.18 ± 0.62 | 4.7 ± 0.2 |
| 1 | vl3 | 0.55 ± 0.00 | 0.48 ± 0.04 | 56.5 ± 0.3 |
| 16 | stock | 0.70 ± 0.01 | 0.27 ± 0.02 | 43.5 ± 0.1 |
| 16 | vl3 | 0.56 ± 0.00 | 0.00 ± 0.00 | 56.2 ± 0.1 |

## Experiment 6: the earlier contention benchmark, after the hardening (30 s per workload)

| hot | clients | stock goodput | vl goodput | vl-leased goodput | vl/stock | stock p99 (s) | vl p99 (s) | stock fairness | vl fairness |
|---|---|---|---|---|---|---|---|---|---|
| 4096 | 1 | 1.9 ± 0.0 | 1.9 ± 0.0 | 1.9 ± 0.0 | 1.00 | 0.52 ± 0.00 | 0.52 ± 0.00 | 1.00 ± 0.00 | 1.00 ± 0.00 |
| 4096 | 64 | 108.2 ± 1.0 | 110.9 ± 0.0 | 110.9 ± 0.0 | 1.03 | 1.14 ± 0.00 | 0.60 ± 0.01 | 1.00 ± 0.00 | 1.00 ± 0.00 |
| 128 | 64 | 53.7 ± 0.3 | 110.9 ± 0.0 | 110.9 ± 0.0 | 2.07 | 5.11 ± 0.01 | 0.59 ± 0.00 | 0.97 ± 0.00 | 1.00 ± 0.00 |
| 16 | 64 | 12.1 ± 0.2 | 110.9 ± 0.0 | 110.9 ± 0.0 | 9.17 | 22.52 ± 3.23 | 0.60 ± 0.01 | 0.77 ± 0.05 | 1.00 ± 0.00 |
| 2 | 64 | 1.8 ± 0.0 | 37.2 ± 0.5 | 37.3 ± 0.8 | 20.77 | 27.02 ± 0.28 | 5.71 ± 0.02 | 0.25 ± 0.04 | 0.94 ± 0.01 |
| 4096 | 256 | 737.4 ± 11.5 | 624.0 ± 15.3 | 641.0 ± 12.0 | 0.85 | 0.95 ± 0.01 | 0.76 ± 0.12 | 1.00 ± 0.00 | 1.00 ± 0.00 |
| 2 | 256 | 4.4 ± 0.1 | 9.2 ± 0.1 | 9.2 ± 0.1 | 2.11 | 13.30 ± 0.59 | 15.12 ± 0.24 | 0.30 ± 0.01 | 0.51 ± 0.02 |

## Experiment 7: leader failover (mean goodput over the run)

- vanilla (hot 16, 32 clients): 11.2 ± 0.1 transfers/s over 3 run(s)
  - e7-vanilla-r1: killed Org1.peer0 at 20.0 s; goodput before 11.6/s, after 11.1/s
  - e7-vanilla-r2: killed Org1.peer0 at 20.0 s; goodput before 11.3/s, after 11.1/s
  - e7-vanilla-r3: killed Org1.peer0 at 20.0 s; goodput before 11.2/s, after 11.3/s
- vl-leased (hot 16, 32 clients): 53.3 ± 0.7 transfers/s over 3 run(s)
  - e7-vl-leased-r1: killed Org2.peer0 at 20.0 s; new leader Org1.peer1 at 25.4 s; goodput before 56.0/s, until the new leader 15.7/s, after 57.6/s
  - e7-vl-leased-r2: killed Org1.peer1 at 20.0 s; new leader Org2.peer0 at 26.8 s; goodput before 57.6/s, until the new leader 13.1/s, after 58.3/s
  - e7-vl-leased-r3: killed Org1.peer0 at 20.0 s; new leader Org1.peer1 at 25.0 s; goodput before 57.6/s, until the new leader 18.3/s, after 58.4/s

## Conflicts the client does not see (from the peers' logs; the gateway that reaches the leader over the network)

| experiment | cluster | rep | leader | gateways counted | reservation conflicts per committed tx | first-try conflict share (bounds) |
|---|---|---|---|---|---|---|
| 1 | 1 | 1 | Org1.peer0 | Org2.peer0 | 0.58 | 22–37% |
| 1 | 1 | 2 | Org1.peer0 | Org2.peer0 | 0.59 | 23–37% |
| 1 | 1 | 3 | Org1.peer0 | Org2.peer0 | 0.63 | 24–38% |
| 1 | 3 | 1 | Org2.peer0 | Org1.peer0 | 0.55 | 22–35% |
| 1 | 3 | 2 | Org1.peer1 | Org1.peer0+Org2.peer0 | 0.56 | 22–36% |
| 1 | 3 | 3 | Org1.peer0 | Org2.peer0 | 0.62 | 24–38% |
| 5 | 1 | 1 | Org1.peer0 | Org2.peer0 | 0.54 | 21–34% |
| 5 | 1 | 2 | Org1.peer0 | Org2.peer0 | 0.53 | 21–34% |
| 5 | 1 | 3 | Org1.peer0 | Org2.peer0 | 0.57 | 22–35% |
| 5 | 3 | 1 | Org2.peer0 | Org1.peer0 | 0.49 | 19–31% |
| 5 | 3 | 2 | Org1.peer1 | Org1.peer0+Org2.peer0 | 0.51 | 20–33% |
| 5 | 3 | 3 | Org1.peer0 | Org2.peer0 | 0.58 | 22–36% |

## Experiments 11 to 13: the Gateway's re-endorsements off (peer.shardLog.reserveConflictRetries 0)

Results: `/home/jimmy2683/Hyperledger/hf/docs/virtual-ledger/results/2026-11-11-vedan`. vl3 = cluster 3 with the default 2 re-endorsements (experiments 1, 5, 6 above); vl3-r0 = cluster 3 with none (experiments 11, 12, 13); same host. Experiments 11 and 12 replay the seeds of 1 and 5; experiments 6 and 13 run a fixed sequencer on one peer per organisation (the columns say vl3 for brevity) and replay the same seeds per repetition and workload.

### With client retries (experiment 1 against 11)

| transactions | stock commit (s) | vl3 commit (s) | vl3-r0 commit (s) | stock rejects/tx | vl3 rejects/tx | vl3-r0 rejects/tx | stock tput | vl3 tput | vl3-r0 tput |
|---|---|---|---|---|---|---|---|---|---|
| 1000 | 1.73 ± 0.07 | 0.55 ± 0.00 | 0.56 ± 0.00 | 2.18 ± 0.13 | 0.08 ± 0.00 | 0.50 ± 0.02 | 17.1 ± 0.9 | 56.4 ± 0.1 | 56.2 ± 0.1 |
| 2000 | 1.82 ± 0.07 | 0.56 ± 0.00 | 0.56 ± 0.00 | 2.33 ± 0.14 | 0.08 ± 0.01 | 0.50 ± 0.02 | 17.0 ± 0.8 | 57.1 ± 0.0 | 57.0 ± 0.1 |
| 3000 | 1.81 ± 0.03 | 0.56 ± 0.00 | 0.56 ± 0.00 | 2.33 ± 0.05 | 0.08 ± 0.00 | 0.52 ± 0.01 | 17.3 ± 0.2 | 57.5 ± 0.1 | 57.3 ± 0.1 |
| 4000 | 1.79 ± 0.02 | 0.56 ± 0.00 | 0.56 ± 0.00 | 2.29 ± 0.03 | 0.08 ± 0.01 | 0.53 ± 0.02 | 17.6 ± 0.2 | 57.6 ± 0.1 | 57.4 ± 0.2 |
| 5000 | 1.80 ± 0.05 | 0.56 ± 0.00 | 0.56 ± 0.00 | 2.30 ± 0.10 | 0.08 ± 0.01 | 0.51 ± 0.03 | 17.5 ± 0.6 | 57.3 ± 0.1 | 57.2 ± 0.1 |

### Each transaction sent once (experiment 5 against 12)

| transactions | system | all (s) | committed (s) | aborted (s) | aborted share | tput (tx/s) |
|---|---|---|---|---|---|---|
| 1000 | stock | 0.55 ± 0.00 | 0.55 ± 0.00 | 0.55 ± 0.00 | 0.27 ± 0.02 | 41.3 ± 0.9 |
| 1000 | vl3 | 0.52 ± 0.00 | 0.55 ± 0.00 | 0.07 ± 0.00 | 0.07 ± 0.01 | 56.5 ± 0.6 |
| 1000 | vl3-r0 | 0.42 ± 0.01 | 0.55 ± 0.00 | 0.03 ± 0.00 | 0.24 ± 0.01 | 56.2 ± 1.1 |
| 2000 | stock | 0.55 ± 0.00 | 0.55 ± 0.00 | 0.55 ± 0.00 | 0.27 ± 0.01 | 42.1 ± 0.4 |
| 2000 | vl3 | 0.52 ± 0.00 | 0.55 ± 0.00 | 0.07 ± 0.00 | 0.07 ± 0.01 | 57.4 ± 0.1 |
| 2000 | vl3-r0 | 0.42 ± 0.00 | 0.54 ± 0.00 | 0.03 ± 0.00 | 0.24 ± 0.01 | 57.0 ± 0.4 |
| 3000 | stock | 0.55 ± 0.00 | 0.55 ± 0.00 | 0.55 ± 0.00 | 0.27 ± 0.00 | 42.2 ± 0.2 |
| 3000 | vl3 | 0.52 ± 0.00 | 0.55 ± 0.00 | 0.07 ± 0.00 | 0.07 ± 0.00 | 57.2 ± 0.1 |
| 3000 | vl3-r0 | 0.42 ± 0.00 | 0.55 ± 0.00 | 0.03 ± 0.00 | 0.24 ± 0.00 | 56.9 ± 0.3 |
| 4000 | stock | 0.55 ± 0.00 | 0.55 ± 0.00 | 0.55 ± 0.00 | 0.28 ± 0.00 | 42.2 ± 0.3 |
| 4000 | vl3 | 0.51 ± 0.00 | 0.55 ± 0.00 | 0.07 ± 0.00 | 0.08 ± 0.00 | 57.4 ± 0.1 |
| 4000 | vl3-r0 | 0.42 ± 0.00 | 0.55 ± 0.00 | 0.03 ± 0.00 | 0.24 ± 0.00 | 57.1 ± 0.0 |
| 5000 | stock | 0.55 ± 0.00 | 0.55 ± 0.00 | 0.55 ± 0.00 | 0.27 ± 0.01 | 42.2 ± 0.7 |
| 5000 | vl3 | 0.51 ± 0.00 | 0.55 ± 0.00 | 0.07 ± 0.00 | 0.07 ± 0.01 | 57.4 ± 0.1 |
| 5000 | vl3-r0 | 0.42 ± 0.01 | 0.55 ± 0.00 | 0.03 ± 0.00 | 0.24 ± 0.01 | 57.3 ± 0.2 |

### Contention and capacity (experiment 6 against 13; 30 s per workload)

| hot | clients | stock goodput | vl3 goodput | vl3-r0 goodput | vl3-r0/stock | vl3 rejected attempts | vl3-r0 rejected attempts | vl3 peer CPU ms per attempt | vl3-r0 peer CPU ms per attempt | vl3 peer CPU ms per commit | vl3-r0 peer CPU ms per commit | vl3 p99 (s) | vl3-r0 p99 (s) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 16 | 64 | 12.1 ± 0.2 | 110.9 ± 0.0 | 110.9 ± 0.0 | 9.17 | 0.53 ± 0.00 | 0.79 ± 0.00 | 14.2 ± 0.1 | 6.0 ± 0.0 | 31.1 ± 0.2 | 29.6 ± 0.0 | 0.60 ± 0.01 | 0.60 ± 0.00 |
| 2 | 64 | 1.8 ± 0.0 | 37.2 ± 0.5 | 40.3 ± 1.1 | 22.55 | 0.91 ± 0.00 | 0.96 ± 0.00 | 14.0 ± 0.1 | 5.0 ± 0.0 | 163.9 ± 1.4 | 144.8 ± 3.6 | 5.71 ± 0.02 | 2.60 ± 0.01 |
| 4096 | 256 | 737.4 ± 11.5 | 624.0 ± 15.3 | 633.3 ± 4.3 | 0.86 | 0.06 ± 0.05 | 0.11 ± 0.02 | 8.8 ± 0.3 | 8.2 ± 0.1 | 9.5 ± 0.2 | 9.3 ± 0.1 | 0.76 ± 0.12 | 0.74 ± 0.05 |
| 2 | 256 | 4.4 ± 0.1 | 9.2 ± 0.1 | 9.1 ± 0.2 | 2.09 | 0.99 ± 0.00 | 0.99 ± 0.00 | 6.8 ± 0.2 | 4.4 ± 0.0 | 710.7 ± 8.5 | 702.1 ± 12.6 | 15.12 ± 0.24 | 9.14 ± 0.14 |

Correctness of experiments 11 to 13 (included in the total below unless they came from --followup): 42 measured points; 146167 account balances checked on every peer; 0 with a failed check.

## Correctness

342 measured points; 864585 account balances checked on every peer; 0 with a failed check (balances, conservation or equal commit hashes; the failover runs check all three on the surviving peers).
