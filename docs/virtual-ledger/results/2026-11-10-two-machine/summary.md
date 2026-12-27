# Two-machine runs: /home/jimmy2683/Hyperledger/hf/docs/virtual-ledger/results/2026-11-10-two-machine

Network on vedan (orderer, 4 peers), clients on the laptop (vlload, one worker per organisation), every connection through SSH forward tunnels. Mean ± sample standard deviation over repetitions [n]; only runs whose verification passed on every peer are counted.

| hot | clients | stock goodput | vl goodput | vl/stock | stock aborts | vl aborts | stock attempts/commit | vl attempts/commit | stock fairness | vl fairness | stock p50 / p99 (ms) | vl p50 / p99 (ms) | stock endorse p50 (ms) | vl endorse p50 (ms) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 4096 | 64 | 102.6 ± 2.5 [5] | 104.5 ± 2.6 [5] | 1.02 | 0.03 ± 0.00 | 0.00 ± 0.00 | 1.03 ± 0.00 | 1.00 ± 0.00 | 1.00 ± 0.00 | 1.00 ± 0.00 | 593 / 1202 | 601 / 686 | 45.9 | 62.4 |
| 128 | 64 | 49.1 ± 2.2 [5] | 105.0 ± 2.8 [5] | 2.14 | 0.52 ± 0.01 | 0.05 ± 0.00 | 2.09 ± 0.02 | 1.06 ± 0.01 | 0.96 ± 0.00 | 1.00 ± 0.00 | 634 / 5677 | 602 / 686 | 42.9 | 68.7 |
| 16 | 64 | 11.2 ± 0.1 [5] | 104.9 ± 2.8 [5] | 9.34 | 0.89 ± 0.00 | 0.52 ± 0.00 | 9.31 ± 0.11 | 2.07 ± 0.01 | 0.71 ± 0.05 | 1.00 ± 0.00 | 1696 / 24435 | 602 / 687 | 37.4 | 49.1 |
| 2 | 64 | 1.7 ± 0.0 [5] | 39.5 ± 0.5 [5] | 23.62 | 0.98 ± 0.00 | 0.90 ± 0.00 | 64.02 ± 0.02 | 10.04 ± 0.11 | 0.26 ± 0.02 | 0.97 ± 0.01 | 4315 / 29365 | 1060 / 6470 | 37.7 | 64.5 |
| 4096 | 256 | 609.2 ± 11.0 [5] | 536.0 ± 8.0 [5] | 0.88 | 0.16 ± 0.00 | 0.00 ± 0.00 | 1.20 ± 0.00 | 1.00 ± 0.00 | 1.00 ± 0.00 | 1.00 ± 0.00 | 379 / 1148 | 477 / 768 | 112.7 | 172.0 |
| 2 | 256 | 3.7 ± 0.1 [5] | 13.0 ± 0.5 [5] | 3.54 | 1.00 ± 0.00 | 0.97 ± 0.00 | 202.82 ± 2.66 | 34.97 ± 1.48 | 0.24 ± 0.02 | 0.59 ± 0.03 | 9801 / 29172 | 7656 / 28469 | 104.5 | 245.3 |

Verification: 60 of 60 workload runs passed on every peer (identical balances, money conserved, every account equal to the committed transfers).
