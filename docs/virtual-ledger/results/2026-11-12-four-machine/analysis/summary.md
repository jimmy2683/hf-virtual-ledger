# Four-machine campaign: results

Result files: `/home/jimmy2683/Hyperledger/hf/docs/virtual-ledger/results/2026-11-12-four-machine`. Every number below is computed from them by `scripts/vl_four_machine_analyze.py`.

**Correctness:** 730 of 730 measured points passed every check (balances on every peer, money conserved, equal commit hashes on every peer).

**Runs that failed** (kept as `.failed.json`, not in the numbers): e11-vl-c3-r1.failed.json, e14-vl-raft-c3-r5.failed.json, e15-vl-raft-r1.failed.json, e6-vanilla-r2.failed.json, e6-vanilla-r3.failed.json, e6-vl-r3.failed.json


## Experiment 1: transactions (dependency 40%, 32 threads, retries on)

![](e1-tput.png) ![](e1-commit.png) ![](e1-rej.png)

| System | Transactions | n | Throughput (tx/s) | Mean commit time (ms) | Rejects per transaction |
|---|---|---|---|---|---|
| Stock Fabric | 1000 | 5 | 16.4 ± 0.7 | 1807 ± 65 | 2.27 ± 0.13 |
| Stock Fabric | 2500 | 5 | 16.6 ± 0.4 | 1878 ± 37 | 2.41 ± 0.11 |
| Stock Fabric | 5000 | 5 | 16.6 ± 0.3 | 1896 ± 39 | 2.42 ± 0.06 |
| Stock Fabric | 7500 | 5 | 16.9 ± 0.4 | 1880 ± 48 | 2.41 ± 0.09 |
| Stock Fabric | 10000 | 5 | 16.9 ± 0.2 | 1884 ± 23 | 2.43 ± 0.07 |
| VL-1 | 1000 | 5 | 50.2 ± 6.3 | 634 ± 94 | 0.07 ± 0.01 |
| VL-1 | 2500 | 5 | 49.9 ± 9.1 | 658 ± 159 | 0.06 ± 0.00 |
| VL-1 | 5000 | 5 | 51.5 ± 5.7 | 626 ± 81 | 0.06 ± 0.01 |
| VL-1 | 7500 | 5 | 51.0 ± 8.0 | 643 ± 127 | 0.07 ± 0.01 |
| VL-1 | 10000 | 5 | 50.6 ± 6.4 | 641 ± 98 | 0.06 ± 0.01 |
| VL-3 | 1000 | 5 | 52.0 ± 1.5 | 603 ± 17 | 0.06 ± 0.01 |
| VL-3 | 2500 | 5 | 53.8 ± 0.8 | 588 ± 9 | 0.06 ± 0.01 |
| VL-3 | 5000 | 5 | 54.2 ± 0.7 | 588 ± 8 | 0.06 ± 0.00 |
| VL-3 | 7500 | 5 | 54.0 ± 0.7 | 591 ± 8 | 0.07 ± 0.01 |
| VL-3 | 10000 | 5 | 53.4 ± 1.4 | 598 ± 16 | 0.06 ± 0.01 |

Throughput against stock Fabric (geometric mean of per-repetition ratios, 95% interval; Welch p on the raw values):

| System | Transactions | ratio | 95% interval | p |
|---|---|---|---|---|
| VL-1 | 1000 | 3.04× | 2.59–3.55 | 0.0003 |
| VL-1 | 2500 | 2.97× | 2.27–3.87 | 0.0012 |
| VL-1 | 5000 | 3.08× | 2.67–3.56 | 0.0002 |
| VL-1 | 7500 | 2.99× | 2.35–3.79 | 0.0007 |
| VL-1 | 10000 | 2.98× | 2.48–3.59 | 0.0003 |
| VL-3 | 1000 | 3.16× | 2.94–3.41 | < 0.0001 |
| VL-3 | 2500 | 3.25× | 3.17–3.33 | < 0.0001 |
| VL-3 | 5000 | 3.26× | 3.17–3.36 | < 0.0001 |
| VL-3 | 7500 | 3.20× | 3.07–3.34 | < 0.0001 |
| VL-3 | 10000 | 3.17× | 3.08–3.26 | < 0.0001 |


## Experiment 2: dependency (1000 transactions, 32 threads)

![](e2-tput.png) ![](e2-commit.png) ![](e2-rej.png)

| System | Dependent transactions (%) | n | Throughput (tx/s) | Mean commit time (ms) | Rejects per transaction |
|---|---|---|---|---|---|
| Stock Fabric | 0 | 5 | 54.6 ± 0.7 | 573 ± 8 | 0.00 ± 0.00 |
| Stock Fabric | 20 | 5 | 30.7 ± 1.9 | 943 ± 38 | 0.84 ± 0.40 |
| Stock Fabric | 40 | 5 | 15.9 ± 0.2 | 1850 ± 50 | 2.88 ± 1.33 |
| Stock Fabric | 60 | 5 | 10.6 ± 0.9 | 2880 ± 214 | 5.33 ± 2.73 |
| Stock Fabric | 80 | 5 | 7.9 ± 0.2 | 3828 ± 138 | 7.47 ± 3.96 |
| Stock Fabric | 100 | 5 | 6.4 ± 0.7 | 4859 ± 517 | 10.59 ± 7.46 |
| VL-1 | 0 | 5 | 49.5 ± 2.7 | 635 ± 35 | 0.00 ± 0.00 |
| VL-1 | 20 | 5 | 50.6 ± 1.8 | 620 ± 23 | 0.01 ± 0.00 |
| VL-1 | 40 | 5 | 46.1 ± 6.7 | 696 ± 124 | 0.08 ± 0.03 |
| VL-1 | 60 | 5 | 49.4 ± 2.3 | 635 ± 30 | 0.19 ± 0.02 |
| VL-1 | 80 | 5 | 49.7 ± 2.9 | 631 ± 36 | 0.38 ± 0.02 |
| VL-1 | 100 | 5 | 48.3 ± 1.8 | 650 ± 24 | 0.63 ± 0.02 |
| VL-3 | 0 | 5 | 49.3 ± 2.6 | 635 ± 35 | 0.00 ± 0.00 |
| VL-3 | 20 | 5 | 49.8 ± 1.2 | 630 ± 16 | 0.01 ± 0.00 |
| VL-3 | 40 | 5 | 49.8 ± 0.7 | 631 ± 9 | 0.07 ± 0.01 |
| VL-3 | 60 | 5 | 50.3 ± 2.1 | 623 ± 27 | 0.19 ± 0.01 |
| VL-3 | 80 | 5 | 49.4 ± 1.5 | 636 ± 20 | 0.39 ± 0.01 |
| VL-3 | 100 | 5 | 46.6 ± 1.0 | 672 ± 15 | 0.66 ± 0.02 |

Throughput against stock Fabric (geometric mean of per-repetition ratios, 95% interval; Welch p on the raw values):

| System | Dependent transactions (%) | ratio | 95% interval | p |
|---|---|---|---|---|
| VL-1 | 0 | 0.90× | 0.84–0.97 | 0.0111 |
| VL-1 | 20 | 1.65× | 1.49–1.83 | < 0.0001 |
| VL-1 | 40 | 2.87× | 2.39–3.46 | 0.0005 |
| VL-1 | 60 | 4.67× | 3.97–5.49 | < 0.0001 |
| VL-1 | 80 | 6.26× | 5.80–6.76 | < 0.0001 |
| VL-1 | 100 | 7.54× | 6.43–8.85 | < 0.0001 |
| VL-3 | 0 | 0.90× | 0.85–0.96 | 0.0088 |
| VL-3 | 20 | 1.62× | 1.51–1.74 | < 0.0001 |
| VL-3 | 40 | 3.13× | 3.10–3.17 | < 0.0001 |
| VL-3 | 60 | 4.76× | 4.09–5.54 | < 0.0001 |
| VL-3 | 80 | 6.23× | 5.83–6.66 | < 0.0001 |
| VL-3 | 100 | 7.28× | 6.33–8.37 | < 0.0001 |


## Experiment 3: client threads (1000 transactions, dependency 40%)

![](e3-tput.png) ![](e3-commit.png) ![](e3-rej.png)

| System | Client threads | n | Throughput (tx/s) | Mean commit time (ms) | Rejects per transaction |
|---|---|---|---|---|---|
| Stock Fabric | 1 | 5 | 1.9 ± 0.0 | 531 ± 7 | 0.00 ± 0.00 |
| Stock Fabric | 2 | 5 | 3.7 ± 0.1 | 539 ± 8 | 0.02 ± 0.01 |
| Stock Fabric | 4 | 5 | 7.0 ± 0.1 | 571 ± 6 | 0.07 ± 0.01 |
| Stock Fabric | 8 | 5 | 11.9 ± 0.4 | 668 ± 23 | 0.24 ± 0.05 |
| Stock Fabric | 16 | 5 | 15.6 ± 0.8 | 1001 ± 50 | 0.84 ± 0.14 |
| Stock Fabric | 32 | 5 | 15.8 ± 0.9 | 1873 ± 86 | 2.35 ± 0.24 |
| Stock Fabric | 64 | 5 | 15.4 ± 0.9 | 3593 ± 158 | 4.97 ± 0.13 |
| Stock Fabric | 128 | 5 | 27.4 ± 3.7 | 2899 ± 549 | 7.84 ± 0.30 |
| VL-1 | 1 | 5 | 1.9 ± 0.0 | 536 ± 6 | 0.00 ± 0.00 |
| VL-1 | 2 | 5 | 3.7 ± 0.1 | 534 ± 7 | 0.00 ± 0.00 |
| VL-1 | 4 | 5 | 7.5 ± 0.1 | 536 ± 5 | 0.00 ± 0.00 |
| VL-1 | 8 | 5 | 14.6 ± 0.2 | 548 ± 7 | 0.00 ± 0.00 |
| VL-1 | 16 | 5 | 28.1 ± 0.2 | 565 ± 4 | 0.02 ± 0.00 |
| VL-1 | 32 | 5 | 54.5 ± 0.6 | 575 ± 7 | 0.07 ± 0.01 |
| VL-1 | 64 | 5 | 97.5 ± 4.1 | 637 ± 27 | 0.20 ± 0.01 |
| VL-1 | 128 | 5 | 253.9 ± 25.7 | 488 ± 38 | 0.57 ± 0.02 |
| VL-3 | 1 | 5 | 1.8 ± 0.1 | 546 ± 16 | 0.00 ± 0.00 |
| VL-3 | 2 | 5 | 3.7 ± 0.1 | 543 ± 13 | 0.00 ± 0.00 |
| VL-3 | 4 | 5 | 7.3 ± 0.2 | 545 ± 13 | 0.00 ± 0.00 |
| VL-3 | 8 | 5 | 14.2 ± 0.5 | 562 ± 21 | 0.00 ± 0.00 |
| VL-3 | 16 | 5 | 27.4 ± 2.0 | 584 ± 47 | 0.01 ± 0.01 |
| VL-3 | 32 | 5 | 50.1 ± 3.0 | 629 ± 40 | 0.05 ± 0.02 |
| VL-3 | 64 | 5 | 95.3 ± 7.8 | 657 ± 57 | 0.17 ± 0.03 |
| VL-3 | 128 | 5 | 200.5 ± 18.2 | 592 ± 52 | 0.56 ± 0.08 |

Throughput against stock Fabric (geometric mean of per-repetition ratios, 95% interval; Welch p on the raw values):

| System | Client threads | ratio | 95% interval | p |
|---|---|---|---|---|
| VL-1 | 1 | 0.99× | 0.99–0.99 | 0.2119 |
| VL-1 | 2 | 1.01× | 1.00–1.03 | 0.2795 |
| VL-1 | 4 | 1.07× | 1.05–1.09 | < 0.0001 |
| VL-1 | 8 | 1.23× | 1.17–1.28 | < 0.0001 |
| VL-1 | 16 | 1.80× | 1.69–1.91 | < 0.0001 |
| VL-1 | 32 | 3.45× | 3.19–3.73 | < 0.0001 |
| VL-1 | 64 | 6.32× | 5.69–7.03 | < 0.0001 |
| VL-1 | 128 | 9.29× | 7.34–11.77 | < 0.0001 |
| VL-3 | 1 | 0.97× | 0.94–1.01 | 0.0927 |
| VL-3 | 2 | 0.99× | 0.96–1.02 | 0.5886 |
| VL-3 | 4 | 1.05× | 1.01–1.09 | 0.0076 |
| VL-3 | 8 | 1.19× | 1.10–1.29 | < 0.0001 |
| VL-3 | 16 | 1.75× | 1.51–2.02 | < 0.0001 |
| VL-3 | 32 | 3.17× | 2.98–3.36 | < 0.0001 |
| VL-3 | 64 | 6.17× | 5.58–6.82 | < 0.0001 |
| VL-3 | 128 | 7.35× | 5.87–9.19 | < 0.0001 |


## Experiment 4: sequencer cluster size (10 peers; 0 = stock Fabric)

![](e4-tput.png) ![](e4-commit.png) ![](e4-rej.png)

| System | Sequencer candidates | n | Throughput (tx/s) | Mean commit time (ms) | Rejects per transaction |
|---|---|---|---|---|---|
| Stock Fabric | 0 | 5 | 14.1 ± 0.6 | 2127 ± 96 | 2.21 ± 0.13 |
| VL-1 | 1 | 5 | 42.7 ± 7.2 | 752 ± 144 | 0.12 ± 0.15 |
| VL-3 | 3 | 5 | 43.9 ± 2.5 | 718 ± 41 | 0.06 ± 0.01 |
| VL-5 | 5 | 5 | 44.9 ± 2.8 | 701 ± 42 | 0.06 ± 0.01 |
| VL-7 | 7 | 5 | 45.2 ± 1.9 | 691 ± 34 | 0.06 ± 0.01 |
| VL-9 | 9 | 5 | 45.2 ± 2.7 | 697 ± 43 | 0.06 ± 0.01 |


## Experiment 5: transactions, no client retries

![](e5-tput.png) ![](e5-resp.png) ![](e5-aborted.png)

| System | Transactions | n | Throughput (tx/s) | Mean response time, all (ms) | Aborted transactions |
|---|---|---|---|---|---|
| Stock Fabric | 1000 | 5 | 39.5 ± 1.5 | 570 ± 32 | 285 ± 24 |
| Stock Fabric | 2500 | 5 | 40.1 ± 1.6 | 569 ± 31 | 704 ± 39 |
| Stock Fabric | 5000 | 5 | 40.9 ± 1.9 | 558 ± 31 | 1426 ± 57 |
| Stock Fabric | 7500 | 5 | 40.7 ± 1.3 | 560 ± 25 | 2143 ± 72 |
| Stock Fabric | 10000 | 5 | 40.9 ± 1.5 | 564 ± 28 | 2779 ± 102 |
| VL-1 | 1000 | 5 | 49.7 ± 9.2 | 620 ± 152 | 57 ± 6 |
| VL-1 | 2500 | 5 | 50.3 ± 6.5 | 608 ± 97 | 134 ± 15 |
| VL-1 | 5000 | 5 | 51.4 ± 6.3 | 593 ± 88 | 294 ± 20 |
| VL-1 | 7500 | 5 | 49.1 ± 10.8 | 650 ± 209 | 434 ± 51 |
| VL-1 | 10000 | 5 | 49.3 ± 10.5 | 645 ± 196 | 564 ± 69 |
| VL-3 | 1000 | 5 | 52.6 ± 2.0 | 564 ± 27 | 58 ± 4 |
| VL-3 | 2500 | 5 | 53.6 ± 1.5 | 560 ± 18 | 142 ± 14 |
| VL-3 | 5000 | 5 | 53.1 ± 2.9 | 565 ± 32 | 311 ± 21 |
| VL-3 | 7500 | 5 | 53.7 ± 0.4 | 559 ± 6 | 455 ± 18 |
| VL-3 | 10000 | 5 | 53.8 ± 0.3 | 558 ± 4 | 595 ± 37 |

Throughput against stock Fabric (geometric mean of per-repetition ratios, 95% interval; Welch p on the raw values):

| System | Transactions | ratio | 95% interval | p |
|---|---|---|---|---|
| VL-1 | 1000 | 1.24× | 0.97–1.58 | 0.0670 |
| VL-1 | 2500 | 1.24× | 1.05–1.48 | 0.0233 |
| VL-1 | 5000 | 1.25× | 1.07–1.46 | 0.0173 |
| VL-1 | 7500 | 1.18× | 0.86–1.60 | 0.1578 |
| VL-1 | 10000 | 1.18× | 0.87–1.59 | 0.1483 |
| VL-3 | 1000 | 1.33× | 1.23–1.45 | < 0.0001 |
| VL-3 | 2500 | 1.34× | 1.24–1.44 | < 0.0001 |
| VL-3 | 5000 | 1.30× | 1.14–1.47 | 0.0001 |
| VL-3 | 7500 | 1.32× | 1.27–1.37 | < 0.0001 |
| VL-3 | 10000 | 1.32× | 1.25–1.38 | < 0.0001 |


## Experiment 9: Fabric's default 2 s batch timeout

![](e9-tput.png) ![](e9-commit.png) ![](e9-rej.png)

| System | Transactions | n | Throughput (tx/s) | Mean commit time (ms) | Rejects per transaction |
|---|---|---|---|---|---|
| Stock Fabric | 1000 | 5 | 4.4 ± 0.2 | 6702 ± 261 | 2.33 ± 0.22 |
| VL-3 | 1000 | 5 | 15.0 ± 0.1 | 2090 ± 9 | 0.06 ± 0.02 |

Throughput against stock Fabric (geometric mean of per-repetition ratios, 95% interval; Welch p on the raw values):

| System | Transactions | ratio | 95% interval | p |
|---|---|---|---|---|
| VL-3 | 1000 | 3.38× | 3.21–3.55 | < 0.0001 |


## Experiment 10: hot-account set (1000 transactions, dependency 40%)

![](e10-tput.png) ![](e10-commit.png) ![](e10-rej.png)

| System | Hot accounts | n | Throughput (tx/s) | Mean commit time (ms) | Rejects per transaction |
|---|---|---|---|---|---|
| Stock Fabric | 1 | 5 | 4.4 ± 0.2 | 7009 ± 284 | 11.54 ± 0.70 |
| Stock Fabric | 16 | 5 | 40.5 ± 1.9 | 743 ± 15 | 0.30 ± 0.04 |
| Stock Fabric | 256 | 5 | 54.0 ± 1.2 | 584 ± 14 | 0.01 ± 0.01 |
| VL-3 | 1 | 5 | 49.7 ± 1.9 | 634 ± 27 | 0.43 ± 0.04 |
| VL-3 | 16 | 5 | 50.5 ± 2.2 | 622 ± 27 | 0.00 ± 0.00 |
| VL-3 | 256 | 5 | 51.1 ± 2.3 | 614 ± 28 | 0.00 ± 0.00 |

Throughput against stock Fabric (geometric mean of per-repetition ratios, 95% interval; Welch p on the raw values):

| System | Hot accounts | ratio | 95% interval | p |
|---|---|---|---|---|
| VL-3 | 1 | 11.29× | 10.49–12.15 | < 0.0001 |
| VL-3 | 16 | 1.25× | 1.15–1.35 | < 0.0001 |
| VL-3 | 256 | 0.95× | 0.88–1.01 | 0.0503 |


## Experiment 11: experiment 1 with the Gateway's re-endorsements off

![](e11-tput.png) ![](e11-commit.png) ![](e11-rej.png)

| System | Transactions | n | Throughput (tx/s) | Mean commit time (ms) | Rejects per transaction |
|---|---|---|---|---|---|
| VL-3 | 1000 | 5 | 52.3 ± 3.0 | 600 ± 38 | 0.44 ± 0.09 |
| VL-3 | 2500 | 5 | 52.8 ± 2.2 | 600 ± 26 | 0.43 ± 0.08 |
| VL-3 | 5000 | 5 | 53.6 ± 2.3 | 595 ± 27 | 0.44 ± 0.08 |
| VL-3 | 7500 | 5 | 53.4 ± 2.5 | 599 ± 30 | 0.45 ± 0.07 |
| VL-3 | 10000 | 5 | 53.0 ± 2.0 | 604 ± 23 | 0.43 ± 0.07 |


## Experiment 12: experiment 5 with the Gateway's re-endorsements off

![](e12-tput.png) ![](e12-resp.png) ![](e12-aborted.png)

| System | Transactions | n | Throughput (tx/s) | Mean response time, all (ms) | Aborted transactions |
|---|---|---|---|---|---|
| VL-3 | 1000 | 5 | 54.2 ± 1.2 | 447 ± 10 | 232 ± 16 |
| VL-3 | 2500 | 5 | 53.8 ± 1.3 | 457 ± 13 | 567 ± 25 |
| VL-3 | 5000 | 5 | 54.0 ± 1.0 | 453 ± 10 | 1156 ± 26 |
| VL-3 | 7500 | 5 | 54.1 ± 0.7 | 453 ± 7 | 1731 ± 24 |
| VL-3 | 10000 | 5 | 54.0 ± 0.7 | 459 ± 6 | 2246 ± 22 |


## Experiment 14: the Raft mode at experiment 1's points (stock and VL-3 from experiment 1)

![](e14-tput.png) ![](e14-commit.png) ![](e14-rej.png)

| System | Transactions | n | Throughput (tx/s) | Mean commit time (ms) | Rejects per transaction |
|---|---|---|---|---|---|
| Stock Fabric | 1000 | 5 | 16.4 ± 0.7 | 1807 ± 65 | 2.27 ± 0.13 |
| Stock Fabric | 2500 | 5 | 16.6 ± 0.4 | 1878 ± 37 | 2.41 ± 0.11 |
| Stock Fabric | 5000 | 5 | 16.6 ± 0.3 | 1896 ± 39 | 2.42 ± 0.06 |
| Stock Fabric | 7500 | 5 | 16.9 ± 0.4 | 1880 ± 48 | 2.41 ± 0.09 |
| Stock Fabric | 10000 | 5 | 16.9 ± 0.2 | 1884 ± 23 | 2.43 ± 0.07 |
| VL-3 | 1000 | 5 | 52.0 ± 1.5 | 603 ± 17 | 0.06 ± 0.01 |
| VL-3 | 2500 | 5 | 53.8 ± 0.8 | 588 ± 9 | 0.06 ± 0.01 |
| VL-3 | 5000 | 5 | 54.2 ± 0.7 | 588 ± 8 | 0.06 ± 0.00 |
| VL-3 | 7500 | 5 | 54.0 ± 0.7 | 591 ± 8 | 0.07 ± 0.01 |
| VL-3 | 10000 | 5 | 53.4 ± 1.4 | 598 ± 16 | 0.06 ± 0.01 |
| VL-3 Raft | 1000 | 5 | 51.1 ± 2.6 | 613 ± 33 | 0.08 ± 0.01 |
| VL-3 Raft | 2500 | 5 | 52.3 ± 2.3 | 607 ± 27 | 0.07 ± 0.01 |
| VL-3 Raft | 5000 | 5 | 51.3 ± 3.6 | 624 ± 48 | 0.07 ± 0.01 |
| VL-3 Raft | 7500 | 5 | 51.2 ± 4.8 | 629 ± 67 | 0.07 ± 0.01 |
| VL-3 Raft | 10000 | 5 | 52.6 ± 1.2 | 608 ± 13 | 0.07 ± 0.01 |

Throughput against stock Fabric (geometric mean of per-repetition ratios, 95% interval; Welch p on the raw values):

| System | Transactions | ratio | 95% interval | p |
|---|---|---|---|---|
| VL-3 | 1000 | 3.16× | 2.94–3.41 | < 0.0001 |
| VL-3 | 2500 | 3.25× | 3.17–3.33 | < 0.0001 |
| VL-3 | 5000 | 3.26× | 3.17–3.36 | < 0.0001 |
| VL-3 | 7500 | 3.20× | 3.07–3.34 | < 0.0001 |
| VL-3 | 10000 | 3.17× | 3.08–3.26 | < 0.0001 |
| VL-3 Raft | 1000 | 3.11× | 2.92–3.31 | < 0.0001 |
| VL-3 Raft | 2500 | 3.15× | 3.07–3.24 | < 0.0001 |
| VL-3 Raft | 5000 | 3.08× | 2.86–3.32 | < 0.0001 |
| VL-3 Raft | 7500 | 3.02× | 2.74–3.34 | < 0.0001 |
| VL-3 Raft | 10000 | 3.12× | 3.03–3.21 | < 0.0001 |


## Experiment 6: contention benchmark (30 s per workload)

| Workload (hot accounts, clients) | Stock | Fixed sequencer | Lease (elected) |
|---|---|---|---|
| 4096, 1 | 1.8 ± 0.0 tx/s (abort 0%, n=5) | 1.5 ± 0.5 tx/s (abort 0%, n=5) | 1.8 ± 0.1 tx/s (abort 0%, n=5) |
| 4096, 64 | 99.8 ± 4.0 tx/s (abort 10%, n=5) | 82.5 ± 29.5 tx/s (abort 0%, n=5) | 95.6 ± 4.8 tx/s (abort 0%, n=5) |
| 128, 64 | 50.2 ± 2.5 tx/s (abort 59%, n=5) | 80.0 ± 29.4 tx/s (abort 5%, n=5) | 98.9 ± 4.1 tx/s (abort 6%, n=5) |
| 16, 64 | 10.5 ± 2.0 tx/s (abort 91%, n=5) | 80.0 ± 36.1 tx/s (abort 58%, n=5) | 99.6 ± 5.1 tx/s (abort 53%, n=5) |
| 2, 64 | 1.5 ± 0.3 tx/s (abort 99%, n=5) | 32.8 ± 10.4 tx/s (abort 89%, n=5) | 34.5 ± 2.5 tx/s (abort 91%, n=5) |
| 4096, 256 | 282.2 ± 119.6 tx/s (abort 31%, n=5) | 314.7 ± 182.6 tx/s (abort 26%, n=5) | 253.8 ± 67.9 tx/s (abort 15%, n=5) |
| 2, 256 | 2.6 ± 0.9 tx/s (abort 99%, n=5) | 7.8 ± 1.7 tx/s (abort 99%, n=5) | 8.2 ± 0.4 tx/s (abort 99%, n=5) |
| 4096, 512 | 265.2 ± 88.9 tx/s (abort 63%, n=5) | 226.8 ± 92.5 tx/s (abort 58%, n=5) | 210.8 ± 24.4 tx/s (abort 68%, n=5) |
| 2, 512 | 2.1 ± 0.8 tx/s (abort 100%, n=5) | 4.6 ± 2.1 tx/s (abort 100%, n=5) | 5.6 ± 0.6 tx/s (abort 100%, n=5) |

![](e6-goodput.png)

Goodput against stock Fabric (geometric mean of per-repetition ratios, 95% interval; Welch p on the raw values):

| System | Workload | ratio | 95% interval | p |
|---|---|---|---|---|
| Fixed sequencer | 4096, 1 | 0.77× | 0.50–1.17 | 0.1667 |
| Fixed sequencer | 4096, 64 | 0.78× | 0.48–1.25 | 0.2612 |
| Fixed sequencer | 128, 64 | 1.50× | 0.91–2.48 | 0.0857 |
| Fixed sequencer | 16, 64 | 6.81× | 2.69–17.21 | 0.0125 |
| Fixed sequencer | 2, 64 | 20.31× | 10.79–38.23 | 0.0026 |
| Fixed sequencer | 4096, 256 | 1.02× | 0.66–1.59 | 0.7494 |
| Fixed sequencer | 2, 256 | 3.11× | 1.57–6.14 | 0.0008 |
| Fixed sequencer | 4096, 512 | 0.84× | 0.49–1.43 | 0.5219 |
| Fixed sequencer | 2, 512 | 2.00× | 0.55–7.34 | 0.0558 |
| Lease (elected) | 4096, 1 | 0.97× | 0.92–1.01 | 0.1665 |
| Lease (elected) | 4096, 64 | 0.96× | 0.91–1.01 | 0.1731 |
| Lease (elected) | 128, 64 | 1.97× | 1.78–2.18 | < 0.0001 |
| Lease (elected) | 16, 64 | 9.65× | 7.40–12.59 | < 0.0001 |
| Lease (elected) | 2, 64 | 22.62× | 17.90–28.58 | < 0.0001 |
| Lease (elected) | 4096, 256 | 0.95× | 0.62–1.45 | 0.6593 |
| Lease (elected) | 2, 256 | 3.36× | 1.90–5.92 | < 0.0001 |
| Lease (elected) | 4096, 512 | 0.83× | 0.56–1.23 | 0.2485 |
| Lease (elected) | 2, 512 | 2.89× | 1.60–5.23 | 0.0001 |


## Experiment 13: experiment 6's workloads with the Gateway's re-endorsements off (fixed sequencer)

| Workload (hot accounts, clients) | Fixed sequencer |
|---|---|
| 16, 64 | 95.2 ± 4.2 tx/s (abort 78%, n=5) |
| 2, 64 | 45.3 ± 2.2 tx/s (abort 95%, n=5) |
| 4096, 256 | 304.7 ± 66.8 tx/s (abort 27%, n=5) |
| 2, 256 | 8.7 ± 0.4 tx/s (abort 100%, n=5) |
| 4096, 512 | 277.5 ± 54.6 tx/s (abort 70%, n=5) |
| 2, 512 | 5.4 ± 0.2 tx/s (abort 100%, n=5) |

![](e13-goodput.png)


## Experiment 15: the Raft mode at experiment 6's workloads (others from experiment 6)

| Workload (hot accounts, clients) | Stock | Fixed sequencer | Lease (elected) | Raft |
|---|---|---|---|---|
| 4096, 1 | 1.8 ± 0.0 tx/s (abort 0%, n=5) | 1.5 ± 0.5 tx/s (abort 0%, n=5) | 1.8 ± 0.1 tx/s (abort 0%, n=5) | 1.7 ± 0.2 tx/s (abort 0%, n=5) |
| 4096, 64 | 99.8 ± 4.0 tx/s (abort 10%, n=5) | 82.5 ± 29.5 tx/s (abort 0%, n=5) | 95.6 ± 4.8 tx/s (abort 0%, n=5) | 90.8 ± 14.4 tx/s (abort 0%, n=5) |
| 128, 64 | 50.2 ± 2.5 tx/s (abort 59%, n=5) | 80.0 ± 29.4 tx/s (abort 5%, n=5) | 98.9 ± 4.1 tx/s (abort 6%, n=5) | 90.6 ± 15.2 tx/s (abort 6%, n=5) |
| 16, 64 | 10.5 ± 2.0 tx/s (abort 91%, n=5) | 80.0 ± 36.1 tx/s (abort 58%, n=5) | 99.6 ± 5.1 tx/s (abort 53%, n=5) | 86.8 ± 15.3 tx/s (abort 55%, n=5) |
| 2, 64 | 1.5 ± 0.3 tx/s (abort 99%, n=5) | 32.8 ± 10.4 tx/s (abort 89%, n=5) | 34.5 ± 2.5 tx/s (abort 91%, n=5) | 27.2 ± 4.9 tx/s (abort 92%, n=5) |
| 4096, 256 | 282.2 ± 119.6 tx/s (abort 31%, n=5) | 314.7 ± 182.6 tx/s (abort 26%, n=5) | 253.8 ± 67.9 tx/s (abort 15%, n=5) | 238.1 ± 76.8 tx/s (abort 10%, n=5) |
| 2, 256 | 2.6 ± 0.9 tx/s (abort 99%, n=5) | 7.8 ± 1.7 tx/s (abort 99%, n=5) | 8.2 ± 0.4 tx/s (abort 99%, n=5) | 7.0 ± 0.6 tx/s (abort 99%, n=5) |
| 4096, 512 | 265.2 ± 88.9 tx/s (abort 63%, n=5) | 226.8 ± 92.5 tx/s (abort 58%, n=5) | 210.8 ± 24.4 tx/s (abort 68%, n=5) | 206.5 ± 25.3 tx/s (abort 62%, n=5) |
| 2, 512 | 2.1 ± 0.8 tx/s (abort 100%, n=5) | 4.6 ± 2.1 tx/s (abort 100%, n=5) | 5.6 ± 0.6 tx/s (abort 100%, n=5) | 4.7 ± 0.5 tx/s (abort 100%, n=5) |

![](e15-goodput.png)

Goodput against stock Fabric (geometric mean of per-repetition ratios, 95% interval; Welch p on the raw values):

| System | Workload | ratio | 95% interval | p |
|---|---|---|---|---|
| Fixed sequencer | 4096, 1 | 0.77× | 0.50–1.17 | 0.1667 |
| Fixed sequencer | 4096, 64 | 0.78× | 0.48–1.25 | 0.2612 |
| Fixed sequencer | 128, 64 | 1.50× | 0.91–2.48 | 0.0857 |
| Fixed sequencer | 16, 64 | 6.81× | 2.69–17.21 | 0.0125 |
| Fixed sequencer | 2, 64 | 20.31× | 10.79–38.23 | 0.0026 |
| Fixed sequencer | 4096, 256 | 1.02× | 0.66–1.59 | 0.7494 |
| Fixed sequencer | 2, 256 | 3.11× | 1.57–6.14 | 0.0008 |
| Fixed sequencer | 4096, 512 | 0.84× | 0.49–1.43 | 0.5219 |
| Fixed sequencer | 2, 512 | 2.00× | 0.55–7.34 | 0.0558 |
| Lease (elected) | 4096, 1 | 0.97× | 0.92–1.01 | 0.1665 |
| Lease (elected) | 4096, 64 | 0.96× | 0.91–1.01 | 0.1731 |
| Lease (elected) | 128, 64 | 1.97× | 1.78–2.18 | < 0.0001 |
| Lease (elected) | 16, 64 | 9.65× | 7.40–12.59 | < 0.0001 |
| Lease (elected) | 2, 64 | 22.62× | 17.90–28.58 | < 0.0001 |
| Lease (elected) | 4096, 256 | 0.95× | 0.62–1.45 | 0.6593 |
| Lease (elected) | 2, 256 | 3.36× | 1.90–5.92 | < 0.0001 |
| Lease (elected) | 4096, 512 | 0.83× | 0.56–1.23 | 0.2485 |
| Lease (elected) | 2, 512 | 2.89× | 1.60–5.23 | 0.0001 |
| Raft | 4096, 1 | 0.93× | 0.81–1.07 | 0.1986 |
| Raft | 4096, 64 | 0.90× | 0.71–1.15 | 0.2408 |
| Raft | 128, 64 | 1.78× | 1.36–2.35 | 0.0036 |
| Raft | 16, 64 | 8.31× | 5.23–13.18 | 0.0003 |
| Raft | 2, 64 | 17.64× | 12.49–24.93 | 0.0003 |
| Raft | 4096, 256 | 0.88× | 0.42–1.85 | 0.5107 |
| Raft | 2, 256 | 2.86× | 1.63–5.01 | < 0.0001 |
| Raft | 4096, 512 | 0.81× | 0.54–1.21 | 0.2188 |
| Raft | 2, 512 | 2.44× | 1.09–5.45 | 0.0008 |


## Experiment 7: leader failover (120 s; the leader is killed at 20 s)

| System | n | goodput (tx/s) | takeover after the kill (s) | killed → new leader |
|---|---|---|---|---|
| Lease (elected) | 5 | 35.3 ± 13.9 | 6.02 ± 0.92 (min 4.97, max 7.01) | Org1.peer0 → Org1.peer1, Org1.peer0 → Org2.peer0, Org1.peer1 → Org2.peer0, Org2.peer0 → Org1.peer0, Org2.peer0 → Org1.peer1 |
| Stock | 5 | 9.2 ± 1.2 | – ± – (min –, max –) | Org1.peer0 → ? |

![](e7-timeline.png)


## Experiment 16: leader failover (120 s; the leader is killed at 20 s) — stock and lease from experiment 7

| System | n | goodput (tx/s) | takeover after the kill (s) | killed → new leader |
|---|---|---|---|---|
| Lease (elected) | 5 | 35.3 ± 13.9 | 6.02 ± 0.92 (min 4.97, max 7.01) | Org1.peer0 → Org1.peer1, Org1.peer0 → Org2.peer0, Org1.peer1 → Org2.peer0, Org2.peer0 → Org1.peer0, Org2.peer0 → Org1.peer1 |
| Raft | 5 | 43.8 ± 1.1 | 1.47 ± 0.12 (min 1.32, max 1.62) | Org1.peer0 → Org1.peer1, Org1.peer1 → Org1.peer0, Org2.peer0 → Org1.peer0, Org2.peer0 → Org1.peer1 |
| Stock | 5 | 9.2 ± 1.2 | – ± – (min –, max –) | Org1.peer0 → ? |

![](e16-timeline.png)

Takeover Lease (elected) vs Raft: Welch p = 0.0003

