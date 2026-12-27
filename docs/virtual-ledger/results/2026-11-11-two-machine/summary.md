# Two-machine runs: /home/jimmy2683/Hyperledger/hf/docs/virtual-ledger/results/2026-11-11-two-machine

Network on vedan (orderer, 4 peers), clients on the laptop (vlload, one worker per organisation), every connection through SSH forward tunnels. Mean ± sample standard deviation over repetitions [n]; only runs whose verification passed on every peer are counted.

| hot | clients | stock goodput | vl goodput | vl/stock | stock aborts | vl aborts | stock attempts/commit | vl attempts/commit | stock fairness | vl fairness | stock p50 / p99 (ms) | vl p50 / p99 (ms) | stock endorse p50 (ms) | vl endorse p50 (ms) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 4096 | 64 | 102.6 ± 1.9 [5] | 103.7 ± 1.9 [5] | 1.01 | 0.03 ± 0.01 | 0.00 ± 0.00 | 1.03 ± 0.01 | 1.00 ± 0.00 | 1.00 ± 0.00 | 1.00 ± 0.00 | 593 / 1193 | 601 / 792 | 46.5 | 62.6 |
| 128 | 64 | 51.1 ± 1.3 [5] | 105.0 ± 1.0 [5] | 2.05 | 0.52 ± 0.00 | 0.05 ± 0.00 | 2.07 ± 0.02 | 1.05 ± 0.00 | 0.97 ± 0.01 | 1.00 ± 0.00 | 621 / 5538 | 599 / 699 | 43.8 | 71.7 |
| 16 | 64 | 11.3 ± 0.7 [5] | 104.9 ± 3.2 [5] | 9.27 | 0.89 ± 0.00 | 0.51 ± 0.01 | 9.23 ± 0.10 | 2.05 ± 0.03 | 0.72 ± 0.04 | 1.00 ± 0.00 | 1568 / 22887 | 596 / 765 | 38.9 | 51.6 |
| 2 | 64 | 1.7 ± 0.0 [5] | 39.8 ± 1.0 [5] | 23.77 | 0.98 ± 0.00 | 0.90 ± 0.00 | 64.04 ± 0.07 | 9.85 ± 0.21 | 0.26 ± 0.04 | 0.96 ± 0.02 | 2172 / 28577 | 1056 / 5883 | 38.6 | 64.8 |
| 4096 | 256 | 591.7 ± 37.0 [5] | 519.1 ± 28.0 [5] | 0.88 | 0.16 ± 0.01 | 0.00 ± 0.00 | 1.20 ± 0.01 | 1.00 ± 0.00 | 1.00 ± 0.00 | 1.00 ± 0.00 | 388 / 1214 | 485 / 865 | 116.3 | 181.1 |
| 2 | 256 | 3.3 ± 0.6 [5] | 13.0 ± 0.7 [5] | 3.98 | 1.00 ± 0.00 | 0.97 ± 0.00 | 203.81 ± 5.59 | 35.68 ± 2.71 | 0.22 ± 0.03 | 0.60 ± 0.03 | 6390 / 18330 | 7224 / 26457 | 109.8 | 235.4 |

Verification: 60 of 60 workload runs passed on every peer (identical balances, money conserved, every account equal to the committed transfers).
