# ICDCS evaluation plan (decided 2026-12-14)

Decisions taken on the authors' behalf from an independent methodological review (a referee acting as an ICDCS
programme-committee member, given the results, the harness and the 12 November campaign, not our conclusions),
and the state of each.

## Deployment

| Decision | Reason | State |
| --- | --- | --- |
| 3 organisation VMs, each with its 2 peers and 1 of 3 Raft orderers; 1 client VM | every endorsement and block crosses the network; each organisation runs an orderer, as consortia do | harness ready (`VL_ORGS=3`, `hosts.cloud.example.json`) |
| Organisation VMs 8 dedicated vCPU / 32 GB (Hetzner CCX33 class), client VM 16 vCPU (CCX43 class) | the proposal's leader peer used 3.6 cores at 2 hot accounts; a small VM biases against it; the client VM must never be the limit | to rent |
| No burstable or shared-vCPU instances; local NVMe for every system; Raft WAL segments at etcd's default 64 MB | removes the 12 November artefacts (shared servers, data in RAM on one machine, 8 MB segments) | do not set `VL_DIST_WAL_SEGMENT_MB` |
| One network at a time, systems in a seeded random order | parallel networks caused the ocs lag and the capacity swings | driver default (`LANES=1`, `ORDER_SEED`) |
| Repetitions 1-3 on one set of VMs, 4-5 on a newly provisioned set | the spread then includes variation between cloud hosts | operational |
| Chrony on every VM | lease safety assumes bounded clock drift | `vl_cloud_prepare.sh` checks clock sync |
| Cross-region campaign: Org1 + clients Nuremberg, Org2 Helsinki, Org3 Ashburn | ~25 ms and ~90 ms round trips, a credible consortium; all-EU is too mild, Singapore too extreme | after the LAN campaign; check CCX availability in Ashburn |
| Budget: ~60 h LAN + ~25 h cross-region at ~INR 40/h for the four VMs, about INR 3,500-4,000 | | check current prices before renting |

## Experiments (`PRESET=icdcs`, 250 runs)

| Priority | Experiments | Change from 12 November |
| --- | --- | --- |
| P0 | 6 + 15 contention; 1 + 14 at 1,000 and 5,000 transactions; 2 dependency sweep (stock, lease, Raft) plus 24 (repetitions 6-10 at 0% and 40%); 7 + 16 failover; 13 | experiment 1's flat curve cut to two points; experiment 2 adds Raft and five more repetitions where effects are small |
| P0, new | 21 open-loop curves (4,096, 16, 2 hot accounts; 10 log-spaced rates, 60 s each, in-flight cap 1,024; stock, lease, Raft) | Poisson arrivals, same arrivals for every system; dropped arrivals counted |
| P0, new | 22 block-time sweep (100 ms to 2 s on 2/16 hot, 64 clients, and 4,096 hot, 256 clients) | the headline gains depend on the block time |
| P0, new | 23 stock Fabric with exponential-backoff clients on experiment 6 and the 16-hot curve | the stock baseline was untuned (`VL_BENCH_BACKOFF=exp`) |
| P1 | 3 at 1, 8, 32, 128 threads (stock, lease); 5 and 12 at 5,000 transactions | fewer points |
| Cut | 4 (holds by construction), 9 (in the sweep), 10 (in experiment 6), 11 (in experiment 13) | |
| Not built yet | delta/composite-key bank chaincode (Fabric's own hot-key workaround); upstream `fa3476f84` against the feature turned off; 2 against 3 organisations on experiment 6; a calibration pilot (closed-loop saturation, doubling the client VM leaves capacity unchanged) | P0 / P1 |
| P2 | FabricSharp (at most 2 days, as a ratio against its own Fabric base), a client that reserves and never submits, an injected lagging orderer, a Zipfian workload; CouchDB stated as a limitation | |

## Analysis rules (fixed before the campaign)

- Ratios: geometric mean of paired per-repetition ratios, t-interval on the logs, paired t-test on the logs,
  Holm correction across the family of comparisons. No Wilcoxon at n = 5 (its smallest p is 0.0625).
- A run is invalid if its client VM exceeds 70% CPU (`cpu_seconds.client` in every result).
- Every run records each orderer's lag and each peer's block source (`analysis/orderer-lag.csv`); report it as a
  covariate. The exclusion rule is fixed now: none; a run is repeated only when its correctness checks fail.
- Contention latency: p90 wherever a point has fewer than 1,000 samples (stock Fabric at 2 hot accounts commits
  about 50 transfers in 30 s, so its "p99" is its maximum).
- One commit hash for every run; the analysis script frozen before the campaign starts.

## Before renting

1. Back on the campus network: one three-organisation run across vedan and varuna (not yet possible: the laptop
   was off campus on 2026-12-14), and `vl_cloud_prepare.sh` against them.
2. The delta-key chaincode, the upstream check and the calibration pilot above.
3. Install Go on the client VM (the build server compiles there) or ship prebuilt binaries.
