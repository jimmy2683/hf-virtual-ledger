# Virtual Ledger: design, verification and implementation record

This file records every modification to the Virtual Ledger proposal, the evidence for each in
Hyperledger Fabric's source, and the plan and progress of the implementation on this branch. It
is the reference for the implementation and for drafting the paper.

- **Branch:** `virtual-ledger`, created from upstream `hyperledger/fabric` `main` at `fa3476f84`
  (fetched 2026-10-23). The branch has no upstream tracking, so a plain `git push` cannot reach
  `hyperledger/fabric`.
- **Line references** are to `fa3476f84`. They were first checked on `0d30ebb7e`; every cited file
  except `internal/pkg/gateway/registry.go` and CouchDB statedb internals is identical between the
  two commits.
- **Status:** see [Implementation log](#12-implementation-log).

## Contents

1. [Problem and original proposal](#1-problem-and-original-proposal)
2. [Why the original design fails](#2-why-the-original-design-fails)
3. [Design principle of the redesign](#3-design-principle-of-the-redesign)
4. [The eight modifications (R1-R8)](#4-the-eight-modifications-r1-r8)
5. [Corrections found during verification](#5-corrections-found-during-verification)
6. [End-to-end flow](#6-end-to-end-flow)
7. [Implementation plan](#7-implementation-plan)
8. [Protobuf toolchain](#8-protobuf-toolchain)
9. [Testing and benchmark plan](#9-testing-and-benchmark-plan)
10. [Risks, constraints and open decisions](#10-risks-constraints-and-open-decisions)
11. [Paper notes](#11-paper-notes)
12. [Implementation log](#12-implementation-log)
13. [Evaluation against vanilla Fabric](#13-evaluation-against-vanilla-fabric)
14. [Hardening after the code review (2026-11-09)](#14-hardening-after-the-code-review-2026-11-09)
15. [Feature gating](#15-feature-gating)
16. [Phase 7: Raft under the sequencer](#16-phase-7-raft-under-the-sequencer)

---

## 1. Problem and original proposal

Fabric executes, orders, then validates. When many transactions read and write the same hot keys,
each is simulated against committed state that is stale by validation time, and most fail MVCC
validation. At most about one transaction per hot key commits per block cycle.

The original proposal ("Virtual Ledger") made endorsement stateful:

- each chaincode is a shard served by a Raft group whose leader simulates every transaction;
- the leader keeps a **speculative overlay** of uncommitted writes, and later simulations read it;
- reads are tagged `COMMITTED(version)` or `SPECULATIVE(producer)`;
- the orderer holds a child until its parent is sequenced (deferred ordering);
- committers validate a dependency DAG level by level and cascade invalidation;
- the leader reconciles its overlay after each block.

## 2. Why the original design fails

The original document lists 11 issues; the code confirms them. The decisive ones:

| # | Issue | Evidence in Fabric |
| --- | --- | --- |
| 1 | Only the leader has the overlay, so other endorsers produce different payloads; multi-org policies can never be met | Payloads must be byte-identical: `internal/pkg/gateway/endorsement.go:119`, `protoutil/txutils.go:190` |
| 2 | Overlay is written right after simulation, with no rollback; queries also write it | Gateway `Evaluate` runs through the same `ProcessProposal`: `internal/pkg/gateway/evaluate.go:64` |
| 3 | A dependency crossing a block boundary is always invalidated | Per-block speculative state starts empty (proposal, Algorithm 8) |
| 4 | Deferred ordering needs a content-aware orderer; hold queue is lost on failover | Orderer classifies by header only: `orderer/common/msgprocessor/standardchannel.go:82-94`; only the raft leader cuts blocks: `orderer/consensus/etcdraft/chain.go:922` |
| 5 | Parallel validation within a DAG level is non-deterministic | Recovery replays writes in block order: `core/ledger/kvledger/txmgmt/txmgr/lockbased_txmgr.go:608` |
| 6 | The committed-read rule drops Fabric's same-block write check (lost updates) | `core/ledger/kvledger/txmgmt/validation/validator.go:182` |
| 7 | Range queries cannot be validated against speculative state | Phantom check: `validator.go:219-250` |
| 8 | Cross-shard MERGE produces a payload no endorser signed | Signature over `payload ‖ identity`: `core/handlers/endorsement/builtin/default_endorsement.go:47`; cc2cc shares one simulator: `core/chaincode/handler.go:1385` |
| 9 | A crash-fault-tolerant leader is trusted by distrusting organisations | Design-level |
| 10 | Evaluation cannot support the claims | Design-level |
| 11 | Prior art and a granted patent cover the overlay | Novelty-level |

Additional findings from the code: the original design checks no phantoms or private-data reads at
commit; PrepareProofs and the replicated dependency map are never consumed by any algorithm; peers
have no consensus infrastructure (`go.etcd.io/raft/v3` is imported only by `orderer/consensus/etcdraft`).

## 3. Design principle of the redesign

> **Safety is decided only by deterministic validation at commit time. Everything before ordering
> (overlay, reservation log, snapshot index, submission order) is an untrusted hint: if it is
> wrong, transactions abort, but the ledger never becomes inconsistent.**

A crashed, slow or Byzantine shard leader can therefore cost liveness, never safety. The headline
claim to test: per-hot-key goodput rises from about one commit per block cycle to about one per
log-replication round.

## 4. The eight modifications (R1-R8)

Verdicts: **Fits** (Fabric already has the hook), **Extension** (new code or field needed),
**Assumption** (code suggests but does not guarantee it; must be tested), **Conflict** (Fabric
breaks it as stated).

### R1. Per-shard reservation log — Extension

Each shard keeps a replicated log with entries `RESERVE(tx, writes)`, `CONFIRM(tx, envelope)`,
`EXPIRE(tx)`, `OUTCOME(tx, code, block)` and `EVICT(keys, minBlock)`. Every endorsing peer of every
org replicates the logs of shards it endorses for. The overlay at index *i* is a pure function of
the log prefix up to *i*.

| Fact | Reference |
| --- | --- |
| Raft library vendored but used only by the orderer | `go.mod:38`, `orderer/consensus/etcdraft/node.go:22-23` |
| WAL and snapshot packages already vendored | `orderer/consensus/etcdraft/storage.go:19-24` |
| Peer gRPC services (no consensus service) | `internal/peer/node/start.go:520-926` |
| No peer package imports `orderer/` | repository-wide search |

### R2. Snapshot-pinned multi-org endorsement — Fits (Gateway flow), Extension (pinning)

All endorsers simulate against the overlay at the same index *i*, so deterministic chaincode yields
byte-identical payloads.

1. The Gateway gets *i* from the shard log and passes it, with a submit-intent flag, to each
   endorser as **unsigned gRPC call metadata**.
2. After the first endorsement, the Gateway sends `RESERVE` to the log leader, which appends it only
   if no entry after *i* wrote a key the transaction read (log-level admission check).
3. Other endorsers wait until they have applied the log up to *i*, then simulate at *i*.
4. A mismatch fails the endorsement: liveness, not safety.

| Fact | Reference |
| --- | --- |
| Client signs proposal bytes, which contain the transient map; endorser verifies | `core/endorser/msgvalidation.go:160-185` |
| Gateway endorses on one peer first, then plans the rest | `internal/pkg/gateway/endorse.go:195-235` |
| Local endorser is called in-process | `internal/pkg/gateway/gateway.go:38-44` |
| Endorser obtains its simulator per proposal | `core/endorser/endorser.go:380`, `core/endorser/support.go:59` |

### R3. Speculative read = producer + value hash — Extension (wire change)

```proto
message KVRead {
  string key = 1;
  Version version = 2;   // committed read, unchanged
  SpecRead spec = 3;     // new; set only for speculative reads
}
message SpecRead {
  string producer_tx_id = 1;
  bytes value_hash = 2;
}
```

The hash lets validation check that the child read the producer's actual write, so a Byzantine log
leader cannot inject fake values. A separate message, rather than a `oneof`, keeps committed reads
byte-identical to today.

| Fact | Reference |
| --- | --- |
| `KVRead` has only fields 1 and 2 | `vendor/github.com/hyperledger/fabric-protos-go-apiv2/ledger/rwset/kvrwset/kv_rwset.pb.go:171-172` |
| A nil version means "key absent"; old peers would misread a speculative read | `core/ledger/kvledger/txmgmt/rwsetutil/rwset_proto_util.go:333-337` |
| Value hashes in rwsets have precedent | `KVWriteHash.value_hash`, `kv_rwset.pb.go:407` |
| Newest application capability is `V2_5` | `common/capabilities/application.go:32` |

### R4. Reserve only on submit intent; CONFIRM and EXPIRE — Fits (Gateway)

Only the Gateway's `Endorse` path sets the submit-intent flag; `Evaluate` never does. `Submit`
appends `CONFIRM(tx, envelope)`. A reservation without `CONFIRM` within a TTL expires with its
descendants. Reservations are rate-limited per creator identity.

| Fact | Reference |
| --- | --- |
| Separate `Evaluate`, `Endorse`, `Submit` RPCs | `internal/pkg/gateway/evaluate.go:23`, `endorse.go:24`, `submit.go:31` |
| Endorser has a single entry point for all callers | `core/endorser/endorser.go:304` |

### R5. Shard leader submits in log order; orderer unchanged — Fits (Raft, one stream), Assumption (BFT)

| Fact | Reference |
| --- | --- |
| Orderer checks the envelope creator, not the sender | `orderer/common/msgprocessor/standardchannel.go:67-72` |
| One broadcast stream is processed strictly in sequence | `orderer/common/broadcast/broadcast.go:70-81` |
| Gateway picks a random orderer and a new stream per tx | `internal/pkg/gateway/submit.go:167`, `:211-221` |
| Raft leader feeds the block cutter in arrival order | `orderer/consensus/etcdraft/chain.go:707-723` |
| Follower forwarding has a send buffer (FIFO likely, unproven) | `chain.go:561`, `orderer/common/cluster/comm.go:49` |
| SmartBFT request pool is FIFO per node | `vendor/github.com/hyperledger/SmartBFT/internal/bft/requestpool.go:264-310` |
| Duplicate txIDs rejected in block and against ledger | `core/committer/txvalidator/v20/validator.go:291`, `:462-467` |

### R6. Block-order validation rules — Fits

- **Committed read:** Fabric's rule, unchanged (including the same-block write check).
- **Speculative read `(K, P, h)` is valid if either:**
  - **(a)** P is earlier in this block, valid, the last writer of K before T, and its write hashes to *h*; or
  - **(b)** P committed in an earlier block, P is K's recorded last writer (reserved `_vl`
    namespace in state), no earlier transaction in this block wrote K, and the stored value hashes to *h*.
- **Otherwise** invalid with the new code `SPECULATIVE_READ_CONFLICT`.
- Writes are applied in block order, unchanged.

| Fact | Reference |
| --- | --- |
| MVCC loop runs in block order; writes at (block, index) | `core/ledger/kvledger/txmgmt/validation/validator.go:95-107` |
| `UpdateBatch.Get` returns value and version | `core/ledger/kvledger/txmgmt/statedb/statedb.go:177` |
| Block txs carry id and index | `core/ledger/kvledger/txmgmt/validation/types.go:25-31` |
| Recovery re-applies valid writes in block order | `core/ledger/kvledger/txmgmt/txmgr/lockbased_txmgr.go:605-610` |
| Commit hash covers flags and update batch | `core/ledger/kvledger/kv_ledger.go:818-828` |
| Snapshots export all public state, no namespace filter | `core/ledger/kvledger/txmgmt/privacyenabledstate/snapshot.go:40-75` |
| Chaincode names cannot start with `_` | `core/chaincode/lifecycle/scc.go:711` |

Parallel validation within a DAG level is dropped as a contribution.

### R7. Cross-shard without an atomic commit protocol — Fits

Shards partition only the reservation logs; the ledger is not sharded. Every endorser runs the full
invocation, so there is no MERGE. Callees not known before simulation read committed state.

| Fact | Reference |
| --- | --- |
| Same-channel cc2cc reuses the caller's simulator | `core/chaincode/handler.go:1385` |
| A tx is invalid if any namespace fails MVCC | `validator.go:138-162` |

### R8. Range queries, rich queries, private data — Fits (conservative)

A transaction that issues a range scan, a rich query, or a metadata read or write
(`GetStateMetadata`, `SetStateMetadata`, `DeleteStateMetadata`; writes since VL-24) in the
shard's namespace is re-simulated without the overlay. Speculation covers only point reads and
writes on public state. Private-data calls are not speculated: they read committed private state
and are checked by ordinary MVCC, while the same transaction's public reads may still be
speculative (the refinement recorded in the Phase 2 decisions).

| Fact | Reference |
| --- | --- |
| Range scans record `RangeQueryInfo`, not point reads | `core/ledger/kvledger/txmgmt/txmgr/query_executor.go:417-445` |
| Rich-query results are recorded as point reads (no phantom check) | `query_executor.go:171-190`, `:517` |
| Read map is keyed by key, so a later read overwrites an earlier one | `core/ledger/kvledger/txmgmt/rwsetutil/rwset_builder.go:79` |
| Handler serves 15+ state calls, all funnelled into `TxSimulator` | `core/chaincode/handler.go:680-1345`, `core/ledger/ledger_interface.go:310-350` |

### Issue-to-fix map

| # | Fixed by | Status | Residual cost |
| --- | --- | --- | --- |
| 1 | R1, R2 | Closed | Endorsers replicate shard logs, wait for *i* |
| 2 | R4 | Bounded | Harm limited to TTL; uncommitted values visible to readers |
| 3 | R6 (b) | Closed | One last-writer write per key written; one extra state read per out-of-block producer |
| 4 | R5 | Avoided | A child landing before its parent is invalidated |
| 5 | R6 | Closed | No intra-block validation parallelism |
| 6 | R6 | Closed | None |
| 7 | R8 | Contained | No speculation for scan or rich-query transactions; private data itself is never speculated |
| 8 | R7 | Closed | Shard set must be known before simulation |
| 9 | R2, R3 | Liveness only | A bad leader causes aborts |
| 10 | Section 9 | Open | Implementation and benchmarks |
| 11 | Section 11 | Open | Literature search |

## 5. Corrections found during verification

| # | Earlier claim | What the code shows | Change made |
| --- | --- | --- | --- |
| C1 | Range-scan results are recorded as point reads at `query_executor.go:517` | That line is the rich-query iterator; range scans record `RangeQueryInfo` | R8 rewritten; the unsafe-mixing conclusion still holds |
| C2 | Rule (b) can find the producer's height through the blockstore txID index | On snapshot-bootstrapped peers the index has no details for pre-snapshot txs (`common/ledger/blkstorage/blockfile_mgr.go:558-568`), so peers could disagree | Last writer is recorded in state under the reserved `_vl` namespace |
| C3 | The snapshot index can travel in the transient map | The client signs the proposal bytes containing the transient map, and the endorser verifies them | Index and submit-intent travel as unsigned gRPC call metadata |
| C4 | With the capability off, phase-1 validation should reject any transaction carrying a `SpecRead` | Upstream peers ignore the unknown field 3 and validate the read as a plain read with no version. Rejecting it would make this build disagree with upstream peers on channels without the capability | No phase-1 rejection. The gossip coordinator passes the capability to the ledger in `CommitOptions.SpeculativeReads`; MVCC validation ignores `spec` unless it is set, exactly as upstream does |
| C5 | Serialising a shard's broadcasts (Phase 4) orders conflicting transactions | The shard lock served broadcasts in the order `Confirm` calls arrived, not in log order, so it ordered nothing that the parent wait did not. Parent-before-child comes from sending a child only after its parents' broadcasts were acknowledged. That orders every pair that must be ordered when hot-key transactions are **read-modify-write** (each writes every shard key it reads): the admission check then forces each later writer of a key to read it from the previous writer, making it that writer's child. Two patterns are **not** ordered, before or after the change: a transaction that only reads a hot key followed by a later writer of it (an anti-dependency), and a blind write of a hot key. A wrong order there costs an abort, never consistency | Lock removed (`de30027bc`); independent transactions are broadcast concurrently. Conflict-aware ordering for the two patterns is future work |

## 6. End-to-end flow

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Gateway
    participant L as Shard log leader
    participant E as Endorsers (all orgs)
    participant O as Orderer (unchanged)
    participant P as Committing peers
    C->>G: Endorse(signed proposal)
    G->>L: CurrentIndex(shard)
    L-->>G: i
    G->>E: ProcessProposal + metadata(i, submit-intent)
    E->>E: wait until log applied >= i; simulate on overlay@i
    E-->>G: endorsements (identical payloads)
    G->>L: Reserve(tx, i, reads, writes)
    L-->>G: RESERVE appended or rejected
    C->>G: Submit(signed envelope)
    G->>L: Confirm(tx, envelope)
    L->>O: Broadcast in RESERVE order (one stream)
    O->>P: Block
    P->>P: validate in block order (rules a, b)
    P-->>L: commit notification
    L->>L: append OUTCOME / EXPIRE / EVICT
```

Steps before the orderer are hints and can only cause aborts. The orderer is stock Fabric. Commit
validation alone decides validity.

## 7. Implementation plan

Build bottom-up: commit-time safety first, then speculation, then the log, then Gateway wiring.
Each phase ends at a gate and is capability-gated; channels without the capability behave exactly
as today.

```mermaid
flowchart TD
    P0[Phase 0: protobufs, capability] --> P1[Phase 1: commit-time rules R6]
    P1 --> P2[Phase 2: speculative simulator R2 R3 R8]
    P2 --> P3a[Phase 3a: single-sequencer log R1]
    P3a -.superseded by Phase 6.-> P3b[Phase 3b: Raft log]
    P3a --> P4[Phase 4: Gateway integration R4 R5 R7]
    P4 --> P5[Phase 5: outcomes, expiry, eviction]
    P5 -.proposed.-> P6[Phase 6: elected per-shard leaders]
```

### Ground rules

- **Capability-gated, upstream-identical when off.** With the capability off, this build must
  validate every block exactly as an upstream peer does, including blocks crafted to carry `spec`
  fields or `_vl` writes. Upstream ignores unknown field 3, and rejects writes to `_vl` because no
  chaincode is defined for it.
- **Safety in one place.** Only the ledger's MVCC validator decides validity of speculative reads.
- **No changes** under `orderer/`, to the chaincode shim, or to `fabric-chaincode-go`.
- **Upstream conventions:** license headers, generated mocks, registered metrics, `make basic-checks` clean.
- **Gating mechanism (C4).** The ledger's MVCC code reads no channel capability. The gossip
  coordinator does, and already reads one at commit time
  (`Capabilities().StorePvtDataOfInvalidTx()`, `gossip/privdata/coordinator.go`). It now also sets
  `ledger.CommitOptions.SpeculativeReads` on both of its `CommitLegacy` calls. MVCC applies the
  speculative rules only when that flag is set. Crash recovery (`CommitLostBlock`) does not run MVCC
  (`doMVCCValidation=false`). Since VL-17 it still passes the flag, read from the latest config
  block at or before the recovered block (`kv_ledger.go` `speculativeReadsAt`), because last-writer
  records follow the flag too. The capability takes effect only together with
  `V2_5`, so validation always runs on the v2.0 path.

### Phase 0: protobufs, capability, validation code

**Gate:** `make basic-checks` and `make unit-test` pass; behaviour unchanged.

1. **Protobufs.** `third_party/fabric-protos-go-apiv2` holds the v0.3.7 Go module with two
   regenerated files; `go.mod` replaces the upstream module with it; `vendor/` is refreshed.
   Changes: `SpecRead` (R3) and `TxValidationCode.SPECULATIVE_READ_CONFLICT = 26` (codes 0-25 and
   254-255 are taken). Toolchain in [section 8](#8-protobuf-toolchain).
2. **Capability.** New application capability with accessor `SpeculativeReads() bool` in
   `common/capabilities/application.go`, the `ApplicationCapabilities` interface
   (`common/channelconfig/api.go:142-190`) and its five generated mocks
   (`core/committer/txvalidator/mocks/`, `core/chaincode/mock/`, `core/chaincode/lifecycle/mock/`,
   `core/scc/lscc/mock/`, `gossip/privdata/mocks/`). Peers lacking it refuse the channel
   (`common/capabilities/capabilities.go:43`).
3. **Read-set builder.** `AddToSpecReadSet(ns, key, producer, valueHash)` beside `AddToReadSet`
   (`core/ledger/kvledger/txmgmt/rwsetutil/rwset_builder.go:77`). `NsRwSet` carries the raw
   `KVRWSet`, so conversion needs no other change.
4. **Capability to the ledger (C4).** New field `ledger.CommitOptions.SpeculativeReads`
   (`core/ledger/ledger_interface.go`), set by the gossip coordinator on both `CommitLegacy` calls
   from `Capabilities().SpeculativeReads()`. The ledger starts reading it in Phase 1. There is no
   phase-1 rejection, because upstream peers do not reject.

### Phase 1: commit-time validator (R6)

**Gate:** rule tests pass; the same block gives identical state, flags and commit hash through live
commit and `CommitLostBlock`; stock ledger tests pass.

1. **Last-writer record.** Reserved namespace `_vl`. The Phase 2 wrapper adds a marker write
   `_vl`/`w` to every speculative-capable transaction. In `applyWriteSet`
   (`core/ledger/kvledger/txmgmt/validation/types.go:94-110`), a valid transaction carrying the
   marker also writes `_vl`/`enc(ns,key)` = its txID for each public write. Live commit and
   recovery share this function; the commit hash covers it.
2. **Phase-1 checks** in `Dispatch` (`dispatcher.go:172-196`), only when the capability is on:
   `_vl` must hold exactly the marker (else `ILLEGAL_WRITESET`), and `_vl` is skipped in the policy
   loop, which would otherwise return `INVALID_CHAINCODE` (`dispatcher.go:191-195`). With the
   capability off, `_vl` is left to upstream behaviour (to be confirmed by test).
   Security-sensitive; separate review.
3. **Rule** in `validateKVRead` (`validator.go:180`): `validateSpecRead` when `Spec` is set **and**
   `CommitOptions.SpeculativeReads` is true; otherwise the read is validated exactly as upstream does.
   `kvLedger.commit` (`core/ledger/kvledger/kv_ledger.go:622-650`) passes the flag to
   `ValidateAndPrepare`.
   Build `txNum → txID` per block. Rule (a) from `updates.Get`; rule (b) from `_vl` in state.
   Hash with the validator's `hashFunc` (`validator.go:22`).
4. **Preload** `_vl` keys in `preLoadCommittedVersionOfRSet` (`validator.go:27`) for CouchDB.
   *Deferred:* a performance optimisation only; rule (b) reads `_vl` directly.

**As implemented** (details that refine the steps above):

| Item | Decision | Where |
| --- | --- | --- |
| Shared definitions | New package `core/ledger/speculative`: `Namespace = "_vl"`, `MarkerKey = "w"`, `MarkerValue = {1}`, `LastWriterKey`, `IsMarkerOnly`, `RecordsLastWriter`, `ValueHash` | `core/ledger/speculative/speculative.go` |
| Record key | `lw/<namespace>/<key>`. Chaincode namespaces cannot contain `/`, so keys cannot collide; the `lw/` prefix keeps the CouchDB document ID from starting with `_` (CouchDB reserves those) | same |
| Which writes get records | Value and metadata writes of a valid, marker-carrying transaction, in non-system namespaces (not starting with `_`) | `validation/types.go` `applyLastWriterRecords` |
| Transaction's own `_vl` writes | Not applied to state when the capability is on, whatever their content (defence in depth against a bug in the dispatcher exemption); with it off, no transaction writing `_vl` can be valid. Upstream can never commit them, because no chaincode is defined for `_vl`, so this cannot cause divergence | `validation/types.go` `applyWriteSet` |
| Rule (b) last-writer check | The record's **version** must equal the key's current version, so a later writer without the marker invalidates the read even if it wrote the same value | `validation/spec_validator.go` |
| Deletes | Rule (a) accepts a read of an in-block deletion (hash of the empty value). Rule (b) rejects reads of keys absent from state (conservative) | same |
| Malformed reads | Both `version` and `spec` set, empty producer, or empty hash: `SPECULATIVE_READ_CONFLICT` | same |
| Error code | Any failed speculative read gives `SPECULATIVE_READ_CONFLICT`; committed reads keep `MVCC_READ_CONFLICT` | `validation/validator.go` `validateTx` |
| Plumbing | `ValidateAndPrepareWithOptions` (txmgr) and `ValidateAndPrepareBatchWithOptions` (batch preparer) added; the old methods delegate with empty options, so existing callers and tests are unchanged | `txmgr/lockbased_txmgr.go`, `validation/batch_preparer.go`, `kvledger/kv_ledger.go` |
| Dispatcher capability access | `plugindispatcher.ChannelResources` gains `Capabilities()`; its only implementer (the v20 validator's resources) already has it. `Capabilities()` is consulted only when a transaction touches `_vl` | `core/committer/txvalidator/v20/plugindispatcher/dispatcher.go` |

**Security review of the `_vl` exemption** (required by the plan before Phase 2):

| Question | Answer | Evidence |
| --- | --- | --- |
| Can the marker bypass an endorsement policy? | No. It only causes records for writes that already passed their namespaces' policies; the invoked chaincode's policy always applies (`wrNamespace[ccID] = true`) | `dispatcher.go:161`; `TestSpecMarkerAcceptedWithCapability` |
| Can a transaction forge a last-writer record? | No. Any `_vl` content other than the exact marker is `ILLEGAL_WRITESET`; and a transaction's own `_vl` writes are never applied even if one slipped through | `TestSpecReservedNamespaceRejectedWithCapability`, `TestReservedNamespaceWritesNeverApplied` |
| Could an accurate-looking record be stale? | Rule (b) also requires the record's version to equal the key's current version and the value hash to match | `TestSpecReadRuleB` |
| Does anything change without the capability? | No. The dispatcher branch, the MVCC rule and record derivation are all unreachable; `_vl` writes stay `INVALID_CHAINCODE` | `TestSpecMarkerRejectedWithoutCapability`, `TestSpecReadCapabilityOffMatchesUpstream`, `TestSpeculativeReadsEndToEnd` (capability off) |
| Do peers agree? | Rules read only the block and state; recovery reproduces state and commit hash; capability toggling leaves stale records that fail the version check | `TestSpecReadLiveCommitMatchesRecovery`, `TestSpeculativeReadsEndToEnd` (rebuild) |
| Cost per speculative read | Two extra state reads for rule (b); bounded by read-set size like ordinary reads | `spec_validator.go` |

**Known side effect.** The history database indexes write sets straight from the block, so it records
the marker write `_vl`/`w` for every marker-carrying transaction. `_vl` is not a chaincode namespace, so
no chaincode can query this history; it costs one small index entry per transaction.

### Phase 2: speculative simulator and overlay (R2, R3, R8)

**Gate:** two endorsers with the same overlay and index produce byte-identical payloads; such
transactions commit through Phase 1 rules on a single-org network.

1. **Overlay package** `core/ledger/speculative/`: multi-version map
   `key → [(index, producer, value, deleted)]` with `ReadAt(ns, key, i)` and `Apply(entry)`.
2. **Wrapper over `ledger.TxSimulator`:**

   | Call | Behaviour |
   | --- | --- |
   | `GetState`, `GetStateMultipleKeys` on a declared shard namespace | Overlay hit: return value, record `SpecRead`, cache. Miss: delegate |
   | Repeat read | Return cached value |
   | `SetState`, `DeleteState`, `SetStateMultipleKeys` | Delegate |
   | Range scans, rich queries, metadata reads and writes in the shard namespace | Mark tainted, delegate |
   | Private-data calls | Delegate (not tainted; see the Phase 2 refinement of R8) |
   | `GetTxSimulationResults` | Tainted: `ErrRetryWithoutOverlay`. Else inject sorted `SpecRead`s and the `_vl` marker |

3. **Endorser hook** in `ProcessProposalSuccessfullyOrError` (`core/endorser/endorser.go:369-400`):
   read hints from gRPC metadata (incoming and in-process), wrap the simulator, retry once without
   overlay on taint.
4. **Hashing** with the ledger's `HashProvider` (`core/ledger/kvledger/kv_ledger.go:70`).
5. Wait for index *i* happens before `GetTxSimulator`, never while holding the simulator's shared lock.

**Implementation decisions** (recorded before coding; refined against the code):

| Decision | Reason | Where |
| --- | --- | --- |
| Overlay = multi-version map per (channel, shard), fed by `ApplyReserve(index, producer, writes)` and `ApplyDrop(index, producer)` with strictly increasing indices. `ViewAt(i)` returns, per key, the latest version with index ≤ *i* whose producer was not dropped at an index ≤ *i* | A pure function of the applied log prefix, so every endorser at index *i* sees the same view. Phase 5 maps `EXPIRE` and invalid `OUTCOME` onto `ApplyDrop` | `core/ledger/speculative/overlay.go` |
| Only the entry chaincode's namespace is speculated (the shard) | R7 v1: callees found during execution read committed state | wrapper |
| Taint (re-simulate without overlay) only on range scans, rich queries and `GetStateMetadata` in the speculated namespace | These are the only calls that can observe a key without going through the overlay. **Refinement of R8:** private-data calls are not tainted. The overlay holds public state only, private keys are a separate keyspace, and a stale private read fails ordinary MVCC, so tainting them would only reduce applicability | wrapper |
| Repeat reads of a key return the first value seen | Reads within one transaction stay consistent | wrapper |
| `GetTxSimulationResults` injects `SpecRead`s into the namespace's `KVRWSet`, sorted by key as the builder does, and adds the `_vl` marker when the transaction writes public state in a non-system namespace | Every speculative-mode writer is a potential producer and needs last-writer records | wrapper |
| `buildChaincodeInterest` skips `_vl` | Otherwise Gateway discovery would look for a chaincode named `_vl` and fail to plan endorsement | `core/endorser/endorser.go` |
| Hints reach the endorser as unsigned gRPC metadata (`vl-shard-index`, `vl-submit-intent`), parsed in `ProcessProposal` and passed to a new internal `processProposal`; the exported `ProcessProposalSuccessfullyOrError` keeps its signature and runs without hints | `ProcessProposalSuccessfullyOrError` receives no context. The Gateway's in-process adapter must convert outgoing to incoming metadata (Phase 4) | `core/endorser/endorser.go` |
| Speculation is off unless the endorser is given a `Speculation` support (overlay views, capability check, ledger hash function, wait bound) | Phase 2 adds no production wiring; Phase 3 provides the overlay source | `core/endorser/endorser.go` |

**As implemented:**

| Item | Detail | Where |
| --- | --- | --- |
| Overlay | `Overlay` with `ApplyReserve`, `ApplyDrop`, `AppliedIndex`, `WaitFor(ctx, i)`, `ViewAt(i)`; values are copied in and out; a view never changes after it is taken (later entries have higher indices). No garbage collection yet (Phase 5 `EVICT`) | `core/ledger/speculative/overlay.go` |
| Simulator wrapper | `speculative.Simulator` embeds the inner `ledger.TxSimulator` and overrides `GetState`, `GetStateMultipleKeys` (overlay hits answered, misses delegated in one call), the four range/rich query calls and `GetStateMetadata` (taint, speculated namespace only), and `GetTxSimulationResults` | `core/ledger/speculative/simulator.go` |
| Deletions in the overlay | Read as no value; the speculative read hashes the empty value, which matches rule (a) for an in-block deletion | same |
| Defensive check | If a key ends up with both a speculative and a committed read (it cannot through the wrapper), `GetTxSimulationResults` fails rather than produce an ambiguous read set | same |
| Retry | On `ErrRetryWithoutOverlay` the endorser releases the simulator (idempotent `Done`) and re-runs `processProposal` without hints, once. Releasing first matters: a commit waiting for the state database's write lock would otherwise block the second simulator's shared lock | `core/endorser/endorser.go` |
| Unavailable snapshot | The proposal fails with "speculative snapshot *i* of shard *s* not available" instead of silently simulating without the overlay, which would give this endorser a payload different from the others | `core/endorser/speculation.go` |
| Malformed hints | Rejected like any other invalid proposal (500 and a gRPC error) | same |
| Speculation applies only when | `Speculation` set, hints present, channel non-empty, chaincode not a system chaincode, a simulator is used, and `Enabled(channel)` is true | same |
| `vl-submit-intent` | Parsed but unused until Phase 3/4 (reservations) | same |

**Edge cases reviewed:**

| Case | Behaviour |
| --- | --- |
| Chaincode-to-chaincode call on another channel | Gets its own simulator from that channel's ledger, never wrapped |
| Same-channel call into another chaincode | Goes through the wrapper, but only the entry chaincode's namespace is speculated |
| Endorser's own `_lifecycle` reads (`ChaincodeEndorsementInfo`) | Pass through the wrapper unchanged |
| Chaincode reads key-level endorsement metadata in its own namespace | Taints the simulation, which is retried without the overlay: safe, slightly less applicable |
| Callee writes in another namespace | Count towards the marker, so they get last-writer records too |
| Transaction writes only private data | No marker (no public writes to record) |
| Capability turned off between endorsement and commit | A marker-carrying transaction becomes `INVALID_CHAINCODE`: an abort, never an inconsistency |

### Phase 3: reservation log service (R1)

**Gate (3a):** two orgs, one sequencer, identical payloads. **Gate (3b):** same across leader crash
and WAL restart.

- **3a. Single sequencer** that streams entries to subscribed endorsers. Safe because the log is a
  hint; only availability suffers.
- **3b. Raft log** with `go.etcd.io/raft/v3` and etcd WAL/snapshots, adapted (not imported) from
  `orderer/consensus/etcdraft`. Extra endorsers join as learners.
- Package `internal/peer/shardlog`; self-contained `.proto` files (each directory compiles alone,
  `scripts/compile_protos.sh`), envelopes carried as bytes.
- RPCs: `CurrentIndex`, `Reserve` (admission check), `Confirm`, `Subscribe`, in-process `WaitFor`,
  `Step` (3b).
- Registered beside the Gateway (`internal/peer/node/start.go:902-920`); enabled by
  `peer.shardLog.enabled`, parsed like `internal/pkg/gateway/config/options.go:35`.
- Membership v1 in `core.yaml`, mutual TLS; per-identity rate limit on `Reserve`.

**Phase 3a design decisions** (recorded before coding):

| Decision | Reason |
| --- | --- |
| The log holds only entries that change views: `RESERVE` (and, from Phase 5, drops). `CONFIRM` is sequencer-side state for Phase 4's submitter, not a log entry | `Overlay` needs every log index to be an applied entry; confirmations do not change what an endorser reads |
| Each sequencer start begins a new **epoch** (random 64-bit ID). Hints carry `epoch` and `index`; a replica that sees a new epoch discards its overlay and resubscribes from index 0; an endorser whose replica is in a different epoch refuses the hint | 3a keeps the log in memory. Without epochs, index *i* after a restart would name different content on different replicas: a liveness failure and a confusing one |
| `Reserve` carries the client's **signed proposal and the first endorser's signed proposal response**, not separate read and write lists. The sequencer checks the proposal signature and the creator against the channel's `peer/Propose` ACL (Writers by default), that the transaction ID derives from the proposal, that the response's proposal hash matches, and that the endorsement signature is valid and from a channel member. Reads and writes are taken from the endorsed payload | A gateway cannot reserve under someone else's transaction ID or inject values that no endorser signed. Even if it could, commit-time hash checks would only abort the readers (liveness) |
| Admission check: reject the reservation if any `RESERVE` after the snapshot index *i* (live or already resolved) wrote a key that the transaction read in the shard's namespace | Early abort of a transaction that would fail at commit anyway |
| `Subscribe` requires a signed request whose creator satisfies the channel's `event/Block` ACL (Readers by default) | The log contains uncommitted values; only channel readers may see them |
| Per-creator token-bucket rate limit on `Reserve` | Bounds how fast one identity can grow the overlay before Phase 5 expiry exists |
| Disabled by default (`peer.shardLog.enabled: false`); one peer per shard is the sequencer, others replicate | No effect on peers that do not opt in |
| No expiry, outcomes or eviction in 3a | Phase 5. Until then an unconfirmed reservation stays in the overlay until the sequencer restarts (new epoch) |

**Phase 3a as implemented** (`internal/peer/shardlog/`):

| Item | Detail | Where |
| --- | --- | --- |
| Wire format | Self-contained `shardlog.proto` (Fabric messages as bytes): `CurrentIndex`, `Reserve`, server-streaming `Subscribe`; `LogEntry` is `Reserve` or `Drop` at a `Position{epoch, index}`. Generated with the exact command of `scripts/compile_protos.sh`, run on this directory only, using `protoc-gen-go` v1.34.2 and `protoc-gen-go-grpc` v1.6.2 (the version pinned in `tools/go.mod`; the repo's existing gRPC stubs were made with v1.5.1). `make protos` was not run, because it would regenerate unrelated files | `shardlogpb/` |
| Phase 2 interface change | Hints and `SpeculationViewProvider.ViewAt` now carry the epoch (`vl-shard-epoch`, required with `vl-shard-index`) | `core/endorser/speculation.go` |
| Sequencer log | In memory, per shard. Admission keeps the latest reserving index per key, so the check is O(reads), not O(log). Duplicate transaction IDs are rejected. Only writes in the shard's own namespace enter the log | `log.go` |
| Sequencer service | `CurrentIndex` requires a signed proposal that passes `peer/Propose`. `Reserve` runs the checks of the design table (ACL, transaction ID derivation, channel and chaincode match, response status, endorser membership and signature, proposal-hash binding), then the per-creator token bucket. `Subscribe` requires a signed envelope passing `event/Block`, for the same channel, with a timestamp within 15 minutes (replay bound). gRPC codes: `PermissionDenied`, `NotFound`, `Aborted` (admission conflict), `FailedPrecondition` (epoch), `AlreadyExists`, `ResourceExhausted` | `verify.go`, `sequencer.go`, `ratelimit.go` |
| Epoch | Random non-zero 64-bit, new on every sequencer start; a subscriber from another epoch gets a snapshot of the current epoch from index 0 | `sequencer.go` |
| Replica | Counts as subscribed only once the leader has accepted the subscription (it sends the header `shardlog-subscription-accepted` first; VL-28). Applies entries strictly contiguously (a gap forces a resubscribe); an entry from a new epoch replaces the overlay; `ViewAt` waits for the epoch and the index, and fails if the epoch ends while waiting. Each subscription attempt has its own context, so an abandoned stream is torn down | `replica.go` |
| Sources | `LocalSource` (sequencing peer's own endorser, in process) and `RemoteSource` (signed gRPC subscription) | `source.go` |
| Peer wiring | `peer.shardLog.*` configuration, off by default; `Start` registers the service on the sequencing peer and replicates every configured shard on all participating peers; outbound TLS mirrors the Gateway (peer's TLS certificate as client certificate, sequencer root CA from configuration, required when TLS is on). The endorser's hash function is built exactly as the ledger's (`GetHash(SHA256Opts)` from the default crypto provider) | `peer.go`, `internal/peer/node/start.go`, `sampleconfig/core.yaml` |
| Tests | Generated fakes for the two new interfaces created an import cycle with in-package tests, so small local stubs are used instead and no fake package is shipped | `*_test.go` |

**Security review of the ShardLog service:**

| Concern | Status |
| --- | --- |
| Who can write the log | Only holders of a client-signed proposal that passes `peer/Propose`, with a response signed by a channel member for that proposal; the values are taken from the endorsed payload |
| Who can read the log | Only identities passing `event/Block` on the channel; requests older than 15 minutes are refused |
| Effect of a forged or wrong entry | Liveness only: commit-time rules (a) and (b) check producer and value hash |
| Transport identity | Not relied on: authorisation uses signed messages, as Deliver does. Outbound connections use the peer's TLS identity |
| CPU cost per `Reserve` | Two signature verifications before the rate limit (the limit needs a verified creator). Bounded by the channel's writers. **Open:** the service is not covered by the peer's per-service stream and unary concurrency limiters |
| Memory | **Open until Phase 5:** the in-memory log and the replicas' overlays grow with every reservation (rate-limited per creator) until a sequencer restart; no expiry or eviction yet |
| Subscriptions | Each holds a goroutine on the sequencer; bounded by the number of channel readers that subscribe. **Open:** no explicit cap |
| Off by default | Nothing is registered or started unless `peer.shardLog.enabled` is true |

**Deferred from the Phase 3 plan:** shard-log metrics (no metric is registered yet, so the metrics documentation is unchanged) and Phase 3b (Raft). Phase 4 adds `Confirm` and the ordered submitter; Phase 5 adds expiry, outcomes and eviction.

### Phase 4: Gateway integration (R2, R4, R5, R7)

**Gate:** chained hot-key commits within one block on a 2-org network; orderer and client SDK unchanged.

1. `Endorse` (`internal/pkg/gateway/endorse.go:24-100`), both planning paths: get *i*; attach
   metadata; after the first endorsement parse its rwset (as `internal/pkg/gateway/diff.go:132-174`
   does) and `Reserve`; admission reject returns retryable `Aborted`.
2. `Evaluate`: no hooks.
3. `Submit` (`submit.go:31-66`): reserved transactions `Confirm` instead of broadcasting.
4. **Ordered submitter** on the log leader: releases envelopes in `RESERVE` order over one
   persistent `Broadcast` stream to one orderer; per-orderer streams for BFT (best effort).
5. Cross-shard v1: only the entry chaincode's shard is speculated.

**Phase 4 design decisions** (recorded before coding; refine steps 1-4 above):

| Decision | Reason |
| --- | --- |
| The Gateway attaches the hints to its outgoing context before `planFromFirstEndorser`, so every endorser call, including the first, carries them | All endorsers must simulate at the same position |
| The in-process adapter for the local endorser **removes any `vl-*` keys from the client's incoming metadata** and copies in only the Gateway's own outgoing hints | The Gateway passes the client's request context to its local endorser; without this, a client could inject hints through its Gateway request. Remote endorsers never see the client's metadata |
| Reserve **after the endorsement policy is satisfied**, not after the first endorsement, using the collected payload and one endorsement | Only fully endorsed transactions enter the log, and the same code serves the client-chosen-organisations path, which has no "first endorser". Cost: a wider conflict window (the whole endorsement round instead of one simulation) |
| If the sequencer cannot be reached for the position, endorse without speculation; if `Reserve` fails for any reason other than an admission conflict, return the endorsed transaction without a reservation | Graceful degradation: a transaction without a reservation is an ordinary Fabric transaction (its speculative reads, if any, are still checked at commit) |
| An admission conflict returns `Aborted` to the client | The transaction would fail at commit |
| `Submit` asks the sequencer to `Confirm` when the chaincode is a speculated shard; "not reserved" falls back to the normal broadcast. No Gateway-local state, so endorsing and submitting through different Gateways works | Clients may use different Gateways |
| `Confirm` checks the envelope's signature against `peer/Propose`, that the transaction was reserved, that the envelope's creator is the proposal's creator, and that the envelope carries **exactly the reserved proposal response payload** (SHA-256) | Nobody can confirm someone else's reservation or swap the payload after reserving |
| Submission order: a confirmed transaction is broadcast only after every **parent** (a producer of one of its speculative reads that is reserved in the same log) has been broadcast; broadcasts of one shard are serialised to one ("sticky") orderer node and wait for its acknowledgement | Parent before child at the orderer (R5) without head-of-line blocking of independent transactions. Throughput per shard is bounded by one orderer round trip; pipelining is future work |
| `Confirm` returns only when the broadcast is acknowledged (or fails), so the client's `Submit` keeps its meaning. A parent not broadcast within a bound (default 5 s) fails the child's `Confirm` with `Aborted`. Confirming twice is idempotent | Clients see the same contract as today; an unsubmitted parent cannot block a child forever |
| The sequencer broadcasts through its own Gateway (an exported, order-preserving broadcast on `gateway.Server`), so it reuses the Gateway's orderer connections and TLS | No second orderer client in the peer |
| Reservations whose client never submits stay in the log until Phase 5 adds expiry | Phase 5 |

**Phase 4 as implemented:**

| Item | Detail | Where |
| --- | --- | --- |
| Gateway interface | `gateway.ShardLog` in plain Go types (`IsShard`, `CurrentPosition`, `Reserve`, `Confirm`), set with `Server.SetShardLog`; the Gateway does not import the shard-log package | `internal/pkg/gateway/speculation.go` |
| Endorse | `startSpeculation` adds `vl-shard-epoch`, `vl-shard-index`, `vl-submit-intent` to the outgoing context (5 s bound on the position call); after the policy is met, `reserve` sends the signed proposal and a response made of the collected payload and the first endorsement. One hook each in `endorse.go` | `endorse.go`, `speculation.go` |
| Submit | `submitReserved` handles only endorser transactions of a speculated shard; "not reserved" falls back to the normal path; errors keep their gRPC code | `submit.go`, `speculation.go` |
| Local endorser | `EndorserServerAdapter` calls `localEndorserContext`, which removes client `vl-*` metadata and copies in the Gateway's own; all other client metadata is kept | `gateway.go`, `speculation.go` |
| Ordered broadcast | `Server.BroadcastInOrder`: orderers tried in address order, so consecutive calls reach the same node; a transport error or `SERVICE_UNAVAILABLE` tries the next; any other status is final; BFT channels use the existing BFT submit | `speculation.go` |
| Confirm RPC | Added to `shardlog.proto`. The sequencer verifies the envelope (`peer/Propose` ACL, transaction ID derivation, single action, chaincode is the shard), matches the reservation's creator and payload hash, and starts one submission per reservation (later confirmations wait for its result) | `internal/peer/shardlog/confirm.go` |
| Parents | Producers of the reservation's speculative reads in the shard namespace, recorded at `Reserve`; parents not in the current log are not waited for | `verify.go`, `confirm.go` |
| Submission | Not bound to the client's context, so a disconnecting client cannot strand its children; waits for parents (one deadline, default 5 s), then broadcasts under the shard's mutex. **Superseded:** the mutex was removed in `de30027bc` (correction C5); independent transactions are broadcast concurrently | `confirm.go` |
| Wiring | `shardlog.Start` returns a `Node` (endorser support, Gateway adapter, `SetBroadcaster`); `start.go` connects the Gateway and the sequencer after the Gateway is created, and warns if the shard log is on but the Gateway is not. New settings `peer.shardLog.parentWaitTimeout`, `broadcastTimeout` | `peer.go`, `gateway.go` (shardlog), `start.go` |
| Empty snapshot | A view at index 0 is served at once **in any epoch**. A replica learns the epoch from its first entry, so before the first reservation its epoch is 0 and cannot match the sequencer's. Index 0 is the empty prefix of every log, so the view is committed state and is the same at every endorser. Found by the integration suite: the first endorsement of a fresh shard waited for an epoch change that never came | `replica.go` |
| "Not reserved" | `Confirm` answers `NotFound` both for a transaction that was never reserved and for a shard the sequencer does not serve; the Gateway falls back to a normal broadcast in both cases. A Gateway configured with a shard that its sequencer does not serve therefore degrades to stock Fabric for that shard instead of failing | `gateway.go` (shardlog), `confirm.go` |
| Integration suite | `integration/speculative` (new base port `SpeculativeBasePort`): two orgs, Org1's peer sequences, Org2's replicates over TLS; both capabilities enabled; the same chaincode deployed as a shard and as an ordinary chaincode with an `AND(Org1, Org2)` policy. Three specs: five withdrawals from one account endorsed before any is submitted (1) with the nwo default of one transaction per block, so every parent committed in an earlier block (rule b), and (2) with blocks of up to 10 transactions, which must put a parent and its child in one block (rule a); (3) the same pattern on the ordinary chaincode must give stock Fabric's result, one valid and the rest `MVCC_READ_CONFLICT` | `integration/speculative/`, `integration/ports.go` |

### Phase 5: outcomes, expiry, eviction

**Gate:** 24-hour soak with non-confirming clients and leader restarts; flat overlay memory; zero
payload mismatches.

| Entry | Appended when | Effect on every replica |
| --- | --- | --- |
| `OUTCOME(tx, code, block)` | Leader's commit notification (`core/ledger/ledger_interface.go:820-835`; feed `kv_ledger.go:963`) | Invalid producer's versions dropped |
| `EXPIRE(tx)` | `RESERVE` without `CONFIRM` within TTL | Producer and its log-derived descendants dropped |
| `EVICT(keys, minBlock)` | Committed entries past retention | Entries removed; `WaitFor(i)` also waits for ledger height ≥ `minBlock` |

No replica changes its overlay because of its own local commit; only log entries change it.
Unconfirmed-but-unordered envelopes are resubmitted after a timeout; duplicates are rejected at commit.

**Phase 5 framing.** Nothing in this phase affects safety. Every read the log gets wrong is still
rejected at commit by rules (a)/(b) or MVCC (Phase 1). Phase 5 decides only which transactions
abort and how much memory the log uses. Before it, three liveness failures were real:

1. A producer that is invalid at commit stays in every overlay, so every later transaction on its
   keys aborts with `SPECULATIVE_READ_CONFLICT`.
2. The same happens with a reservation that is never confirmed, or whose envelope never reaches a
   block.
3. A committed producer is never removed. After a write outside the log (the degraded paths of
   Phase 4, or a client that does not use the Gateway), the overlay is stale for that key forever.

Memory also grew without bound on the sequencer (`entries`, `reserved`, `lastWrite`) and on every
replica (`versions`, `dropped`).

The phase is split in two:

- **5a, resolution:** fixes the three liveness failures.
- **5b, memory bounds:** fixes the growth.

**Phase 5 design decisions** (recorded before coding):

| Decision | Reason |
| --- | --- |
| **5a.** The sequencer learns outcomes by **reading committed blocks from its own peer's ledger** with the block iterator, as the deliver service does. It does not use `CommitNotificationsChannel` | The ledger allows one notification consumer per channel, and the Gateway's commit notifier holds it (`internal/pkg/gateway/commit/notifier.go`); taking it would break `CommitStatus`. The iterator resumes from a block number, so a reconnect cannot lose an outcome. It starts at the ledger height when it attaches and retries until the channel is joined |
| Outcome entries: one `Commit{block_number, tx_ids}` per block for the shard's valid reservations, and `Drop{tx_ids}` for the rest. `Drop` becomes a repeated field (wire-compatible with the single field of Phase 3a) | A cascade is one atomic entry, so no view sees a child whose parent is already hidden |
| `Commit` hides the producers from views at or after its index, which then read committed state. `ViewAt` at such an index **also waits until the local ledger height exceeds the block** (bounded by the endorser's wait timeout, before any simulator is taken). The overlay records the required height per index; the replica does the waiting | This is the plan's `EVICT`. Without the height wait, a lagging endorser would read the value from before the producer, abort at MVCC, and disagree with up-to-date endorsers |
| A reservation is dropped, together with its unresolved **log-derived descendants**, when: it is invalid at commit; it is not confirmed within `reservationTTL` (default 10 s); its broadcast fails; or it is acknowledged by the orderer but no outcome is seen within `commitTimeout` (default 60 s). Descendants come from the parents recorded at `Reserve` (Phase 4) | A descendant read a value that will not be committed. Dropping is enough: if a dropped transaction commits anyway, its write is an out-of-log write, and the system heals as in case 3 |
| **Deviation from the plan:** no resubmission of acknowledged-but-uncommitted envelopes | Resubmission needs more state and can only produce `DUPLICATE_TXID`. A lost envelope behaves as in stock Fabric: the client's `CommitStatus` waits. Recorded as a possible later improvement |
| Resolving an unconfirmed reservation also settles its submission: committed (a client broadcast it outside the shard log) → a later `Confirm` succeeds; dropped → a later `Confirm` returns `Aborted`, and children waiting on it abort at once instead of after `parentWaitTimeout` | A resolved reservation must never be broadcast by the sequencer. An expired client gets a retryable error |
| `Reserve` rejects (`Aborted`) a reservation with a parent that is already dropped. Outcomes for already-resolved reservations are ignored | The transaction would fail at commit. Duplicates (for example `DUPLICATE_TXID`) cannot flip an earlier outcome |
| The admission check (`lastWrite`) is not rolled back when a writer is dropped | It only becomes more conservative (a spurious `Aborted`), never unsafe |
| **5b.** A `Horizon{index}` entry: views and reservation snapshots below it are refused. The sequencer advances it to the tail as of `viewRetention` ago (default 2 min, longer than the Gateway's endorsement timeout), and only when something other than a horizon was appended since | It is a log entry, so every replica refuses the same views. Anything resolved before the horizon can no longer be seen and can be collected |
| On a horizon, replicas collect the versions of producers resolved before it, and the required heights before it. The sequencer truncates its entries before the horizon but keeps the `Reserve` entries still visible after it, and collects `reserved`, `children` and `lastWrite` below it | Memory is bounded by the reservations of the last `viewRetention` plus the unresolved ones |
| A subscriber that asks for an index below the sequencer's first retained entry first receives `Snapshot{position, horizon, required_height, reserves}`, the state as of horizon − 1 restricted to what later views can see, then entries from the horizon. Replicas rebuild their overlay from it | A restarted peer can join after truncation. The snapshot is a pure function of the log, so a restored replica gives the same views at and after the horizon as one that kept the whole history (tested as a property) |
| `maxLiveReservations` per shard (default 10 000): `Reserve` beyond it returns `ResourceExhausted` | A hard bound on top of the per-creator rate limit and the TTL |
| Gate, made concrete (5b): the plan's 24-hour soak is not possible in this environment. It is replaced by a time-compressed soak with short TTLs that checks structure sizes stay flat, and by integration specs for each liveness failure above and for a peer restart after truncation | Stated, not hidden |

**Phase 5a as implemented:**

| Item | Detail | Where |
| --- | --- | --- |
| Wire format | `Drop.tx_ids` is now repeated (field 1, as before). New `Commit{block_number, tx_ids}` (log entry kind 4). The gRPC service is unchanged | `shardlogpb/shardlog.proto` |
| Overlay | `ApplyDrop(index, producers...)`. `ApplyCommit(index, block, producers...)` hides the producers like a drop and records the height `block + 1` that views at and after `index` need (never decreasing). `RequiredHeight(index)` uses a binary search over the commit entries. The map formerly called `dropped` is now `resolved` | `core/ledger/speculative/overlay.go` |
| Replica | Applies `Commit`. After the epoch and index waits, `ViewAt` polls the local ledger height (every 10 ms) until it reaches `RequiredHeight(index)`, bounded by the endorser's wait context. This still happens before a simulator is taken (Phase 2). `NewReplica` takes the peer's `Ledgers` | `replica.go` |
| Why the height is enough | `kvLedger.commit` adds the block to the blockstore and commits the state database under one write lock (`blockAPIsRWLock`). `GetBlockchainInfo` takes the read lock, so a height above *b* means block *b*'s writes are readable. The ledger's own block iterator relies on the same lock | `core/ledger/kvledger/kv_ledger.go` |
| Outcome reader | `watchOutcomes`, one per sequenced channel. It retries until the channel is joined, then reads blocks from the height it first found, through the ledger's block iterator; `Close` unblocks `Next` on shutdown. `blockOutcomes` takes the endorser transactions from a block with their validation codes. It skips `DUPLICATE_TXID`, other header types, empty IDs, and blocks without a transactions filter (found by a unit test: such a block used to panic) | `outcomes.go` |
| Resolution | `shardLog.resolveBlock`: one `Commit` entry for the block's valid pending reservations, then one `Drop` entry for the invalid ones and their pending descendants. The first outcome of an ID wins. `pending` holds the unresolved reservations; `children` is filled at `Reserve` for parents that are still pending | `log.go` |
| Expiry | `Sequencer.Run` sweeps every quarter of the shorter timeout (clamped to 10 ms–1 s). Two cases are dropped: unconfirmed reservations older than `reservationTTL`, and acknowledged ones older than `commitTimeout`. A confirmed reservation that is not yet acknowledged belongs to its own submission, which is bounded by the parent wait and the broadcast timeout | `sequencer.go`, `log.go` |
| Submission failures | Any failure of `submit` drops the reservation with its descendants: parent failed, parent timeout, no broadcaster, or broadcast error. Before broadcasting, `submit` checks the outcome: a dropped reservation is not sent, and one committed meanwhile (its client broadcast it) is not sent again. After the acknowledgement the time is recorded for the commit timeout | `confirm.go` |
| Settling | `settle` claims a reservation that is resolved before it is confirmed, so the sequencer never broadcasts it. A later `Confirm` returns success (committed) or `Aborted` (dropped), and children waiting on it are released at once | `log.go` |
| `Reserve` | A dropped parent returns `Aborted` (`ErrParentDropped`) | `log.go`, `sequencer.go` |
| Settings | `peer.shardLog.reservationTTL` (10 s) and `commitTimeout` (60 s), documented in `sampleconfig/core.yaml` | `peer.go` |
| Peer wiring | `shardLogPeerResources.Ledger(channel)` returns the channel's `PeerLedger`. `Start` runs `Sequencer.Run` on the sequencing peer and gives the ledgers to the replica | `internal/peer/node/start.go`, `peer.go` |

**Phase 5b as implemented:**

| Item | Detail | Where |
| --- | --- | --- |
| Wire format | New `Horizon{index}` (kind 5) and `Snapshot{horizon, required_height, reserves}` (kind 6). A snapshot's `reserves` are the original `Reserve` entries with their original positions | `shardlogpb/shardlog.proto` |
| Advancing the horizon | Every sweep records the tail and pops the samples that are at least `viewRetention` old; the newest one popped is the candidate. A `Horizon` entry is appended only when the candidate is above the horizon and some other entry was appended at or after the horizon. An idle log therefore appends at most two horizons and then stops (tested, and checked in the integration spec) | `log.go` (`advanceHorizon`) |
| Truncation (sequencer) | At a horizon *h*: entries before *h* are dropped. Those still visible after *h* (reservations pending or resolved at or after *h*) move to `carried`; a reservation is matched to its entry by index, so a reused ID cannot revive an old entry. `baseHeight` absorbs the dropped `Commit` entries. `reserved` forgets reservations resolved before *h*, and `lastWrite` forgets indices below *h*. `base` becomes *h* | `log.go` (`setHorizonLocked`) |
| Refusals | `Reserve` with a snapshot below the horizon returns `FailedPrecondition` (`ErrBelowHorizon`). The admission check could not see writes before the horizon, and the Gateway then submits the transaction unreserved. More than `maxLiveReservations` pending in a shard returns `ResourceExhausted`. The overlay refuses views below its horizon, except index 0, the empty view | `log.go`, `sequencer.go`, `overlay.go` |
| Snapshots | `entriesFrom(from)` with `from` below `base` starts with `Snapshot` at `base − 1`, then sends the entries from `base`. This serves remote subscriptions and the sequencing peer's local replica alike. The replica rebuilds its overlay with `RestoreOverlay`. A same-epoch snapshot must be newer than what is applied, and its carried entries must be reservations of its own epoch. Views waiting on the replaced overlay fail with a "replica was reset" error. A restore is logged at Info with channel, shard, index, horizon and number of reservations | `log.go`, `replica.go`, `overlay.go` |
| Overlay collection | On a horizon, the overlay forgets the versions of producers resolved before it (through a producer-to-keys index), their `resolved` entries, and every required height but the last one before the horizon. `Size()` reports keys, versions, producers, resolved producers and heights, for tests and future metrics | `core/ledger/speculative/overlay.go` |
| Equivalence, as a property | `TestRestoredReplicaServesTheSameViews` builds 60 random logs of 250 steps each: reservations (half of them reading from a recent one), blocks of mixed outcomes, drops, and horizons at random times. A replica that keeps up must never receive a snapshot. At random points a fresh replica restores from `entriesFrom(1)`. For every index from the horizon to the tail, the restored replica and the full replica must agree on every key and on the required height, and both must refuse the index below the horizon. A guard requires more than 50 comparisons in which the snapshot carried reservations (510 in practice), so the test cannot pass vacuously | `horizon_test.go` |
| Compressed soak | `TestSoak` (skipped with `-short`; `VL_SOAK_DURATION`, default 10 s) runs a real sequencer, `Run` loop and outcome reader on a stub ledger. The broadcaster commits 80% of broadcasts valid and 15% invalid, and loses 5%; 30% of reservations are abandoned and 20% read from a pending one. Timeouts: TTL 50 ms, commit timeout 150 ms, retention 300 ms. One replica runs from the start, and one joins at 40% from a snapshot. Every structure of the sequencer and of both overlays must stay flat (the last third of the run at most 2× the middle third + 64), the sequencer must hold fewer than a quarter of all reservations at the end, and the two replicas must serve the same views | `soak_test.go` |
| Settings | `peer.shardLog.viewRetention` (2 min) and `maxLiveReservations` (10 000), documented in `sampleconfig/core.yaml` | `peer.go` |
| Known limit | A view handed out before a horizon entry, whose simulation is still running when the overlay applies the horizon, can see a collected version disappear mid-simulation. This needs a position older than `viewRetention` (default 2 min, against a 30 s Gateway endorsement timeout). Safety is unaffected: an endorsement mismatch or commit-time validation catches the result | |
| Not done | Duplicate-ID protection after the sequencer forgets an ID: a client that reserves the same transaction ID again after `viewRetention` creates a new reservation, which fails at commit (`DUPLICATE_TXID`) together with its descendants. Checking the ledger's transaction index at `Reserve` would close this; it is not needed for correctness | |

### Phase 6: elected, crash-tolerant, scaled-out sequencing

**Why.** The follow-up in section 13 showed that one sequencer is not the throughput limit on one
host. On a real network it is still a problem, in four ways:

| Problem | Today (code) | Consequence |
| --- | --- | --- |
| Availability | One configured peer (`peer.shardLog.sequencer.enabled`), no election. If it stops, new proposals are endorsed without speculation (`startSpeculation`). A reserved transaction's `Submit` fails with `Unavailable`, because `submitReserved` returns `Confirm` errors instead of falling back. Replicas retry `Subscribe` until an operator restarts the peer | The speed-up stays off until someone restarts the peer, and in-flight transactions need a new endorsement |
| Latency | Three sequential round trips to one machine per transaction (`CurrentIndex`, `Reserve`, `Confirm`), and `Confirm` relays the broadcast | About 1 ms each on one host. Over a WAN with round trip *r*, about 2*r*–3*r* more than vanilla per transaction |
| Concentration | Every shard of every channel is on one peer: its CPU (0.86 ms per transaction), its network link and its organisation. That organisation sees every hot transaction before the orderer does and decides who gets the fast path | Capacity, bandwidth and trust do not grow with the network |
| Fan-out | Every participating peer streams every entry from that one peer | Bandwidth ≈ entry size × rate × peers |

**What cannot be removed.** A transaction can read another's uncommitted write only if conflicting
transactions are put in one order *before* the orderer orders them, and every endorser sees that
order. Choosing that order is sequencing. It can be partitioned (one sequencer per conflict domain),
and its leader can be elected and replaced, but it cannot be removed. Fabric accepts the same
structure for ordering: one Raft leader per channel orders every transaction.

**Key observation: the sequencer holds soft state.** Validity is decided at commit by rules (a) and
(b) and MVCC; nothing in the log can make an invalid transaction valid. Losing the log, or having
two sequencers for a moment, costs aborts and fallbacks, never consistency. Fault tolerance
therefore needs agreement on **who leads** (election), not agreement on **every entry** (consensus
on the log).

**Design decisions** (recorded before coding):

| Decision | Reason |
| --- | --- |
| **Replace Phase 3b** (Raft-replicated log) | 3b puts a quorum write and an fsync on every `Reserve`. That adds a round trip between sequencer peers to every transaction, which on a WAN is the latency cost we want to remove. It would protect state whose loss costs only aborts during a failover |
| **One leader per shard, elected by a diskless quorum lease** (PaxosLease; Trencseni, Gazsó and Reinhardt). Candidates are the peers listed in a new `peer.shardLog.sequencers`. A candidate leads (channel, shard) while a majority of candidates have accepted its lease | At most one leader per shard at a time, without disk writes. It assumes only bounded clock-rate drift, not synchronised clocks. It tolerates *f* crashed candidates out of 2*f*+1, as the orderer's Raft does. Leases are renewed in the background, so there is no per-transaction cost |
| **Lease protocol.** Per shard, each acceptor keeps a `promised` ballot and `accepted{ballot, holder, expires}`. `Prepare(b)` is promised if *b* > `promised`; the reply includes the accepted lease if it has not expired. `Propose(b, holder, L)` is accepted if *b* ≥ `promised`, with `expires` = now + *L*. The proposer starts its timer before sending `Propose` and leads until timer + *L*(1 − ε) once a majority has accepted. The leader renews every *L*/3 with a fresh ballot; its own unexpired lease does not block it. A starting acceptor refuses everything for *L*. Ballots are (counter, candidate index), and refusals teach the counter. Defaults: *L* = 5 s, which is the orderer's default election timeout (10 ticks of 500 ms in `sampleconfig/configtx.yaml`), and ε = 1% (a constant in `lease.go`; only *L* is configurable) | The new proposer's majority overlaps the old lease's majority, so it learns of the lease and waits for it to expire. The holder's timer starts first, so its lease ends before any acceptor's. Waiting *L* after a start makes forgetting harmless: anything granted before a crash has expired |
| **A leader whose lease lapses stops at once.** It refuses `Reserve`, `Confirm` and `CurrentIndex` with a not-leader status and closes its `Subscribe` streams. Broadcasts already started may finish | No new leader can exist yet. For the next leader, a broadcast finished late is a write outside its log, which Phase 5 heals |
| **Placement by rendezvous hashing** of (channel, shard) over the candidates. A candidate of rank *r* campaigns only when it sees no live lease, and only after *r* × *L*/5 (1 s at the default *L*). A higher-ranked candidate that returns does not take the shard back yet; moving it back after a quiet period is later work | Shards, and with them load and organisations, spread evenly over candidates. Capacity grows with the number of candidates. A failure moves only the failed candidate's shards |
| **Epochs stay random, one per tenure.** Replicas reset on an epoch change, as today | Epochs need no order: the old leader stops before a new one starts, and log contents never decide validity |
| **Discovery.** A new `Leader(channel, shard)` RPC, answered by every candidate from its acceptor state. Gateways and replicas cache the leader and look it up again after a not-leader or transport error | Needs no configuration beyond the candidate list. A stale cache costs one retry |
| **Cold takeover.** A new leader starts an empty log at its ledger height. Transactions of the old tenure that were already broadcast commit as usual and are writes outside the new log. Unconfirmed ones get `NotFound` from the new leader, and the Gateway broadcasts them itself (the existing fallback) | Simple, and correct by Phase 5. A warm takeover could come later: the new epoch would start with a `Snapshot` of the replica's pending reservations, so chains survive |
| **Gateway hardening.** If `Confirm` fails with not-leader, `Unavailable` or a deadline, look up the leader and retry once, then broadcast directly. If an endorser refuses because its replica is in another epoch, retry once without hints | During a failover, replicas switch at different moments, so a transaction should fall back to stock Fabric, not fail. If the old leader also sent it, the second copy is rejected as `DUPLICATE_TXID`, which is harmless |
| **Authenticated lease messages:** requests are signed, and the creator must belong to the MSP configured for that candidate | A forged lease message could only disrupt elections (liveness), but candidates should not be impersonable |
| **The position comes from the Gateway's own replica**, so there is no `CurrentIndex` call | One round trip and one signature check fewer per transaction: about 29% of the sequencer's CPU (13.6 of 46.8 s in the profile), leaving about 0.61 ms per transaction (about 1 600 per core). A lagging replica gives an older position: a slightly wider conflict window, never a wrong view |

**Expected behaviour:**

| Event | Effect |
| --- | --- |
| Leader crashes | For about *L* plus one election (5–7 s), its shards run as stock Fabric. In-flight chains on those shards may abort. Other shards are unaffected, and nothing becomes inconsistent |
| A candidate that leads nothing crashes | No effect while a majority remains |
| A majority of candidates is down | No leader can be elected, so every shard runs as stock Fabric |
| Network partition | The side with a majority keeps or elects a leader; the other side cannot. Clock drift beyond ε could allow two leaders for a moment, which costs aborts only |
| Leader restarts | Waits *L* as an acceptor, then rejoins. It does not take its shards back (no hand-back yet) |

**Latency on a real network** (round trip *r* between the Gateway and the leader):

- **Today:** about 2*r* extra per transaction (`CurrentIndex` and `Reserve`), plus up to *r* when
  the leader is not near the orderer, because `Confirm` relays the broadcast.
- **With Phase 6:** about *r* (`Reserve`), plus the same relay cost.

With *r* = 50 ms and a block cycle of 0.5–2 s, that is 3–20% more latency per transaction. Under
contention, vanilla pays a whole block cycle for each aborted attempt, so the Virtual Ledger still
wins. Without contention it is a pure cost. Speculation should therefore stay enabled only for hot
chaincodes, which it already is: it is opt-in per chaincode.

**Remaining limits:**

- **One shard is bound to one machine.** After the changes above, a leader handles about 1 600
  transactions per second per core. That is above the orderer and committer limits measured here
  (about 2 150 tps on 16 cores). Splitting a chaincode into key-range shards would remove the
  bound, but a transaction that spans ranges would fall back to stock Fabric.
- **Crash-tolerant, not Byzantine.** A malicious leader can refuse or delay its shards'
  transactions: they fall back to stock Fabric, so it can slow them but not block them. (Until
  2026-11-09 this did not hold for a leader that sends different entries to different replicas:
  the endorsements then disagreed and the Gateway did not fall back. It now does; see section 14,
  VL-03.) It also
  sees them before they are ordered, as orderers do. Placement spreads this power across
  organisations but does not remove it. Byzantine tolerance would need quorum-certified log
  entries, which is out of scope.
- **Fan-out.** Each leader streams to every replica of its shards. Placement spreads this; relaying
  between replicas is later work.

**Plan and gates:**

- **6a. Lease and election:** `lease.go` (acceptor, proposer, stepping down), the `Leader` RPC and
  signed lease messages. Gate: a fake-clock property test with random crashes, restarts, message
  loss, delay and clock drift within ε, in which no two candidates ever believe they lead the same
  shard at the same instant.
- **6b. Failover and local position:** lookup and switching in Gateways and replicas, the Gateway
  hardening, and the position from the local replica. Gate: a new integration spec. Three
  candidates run under load; the leader is killed; a new leader must appear within *L* + 2 s, all
  balances must be correct and commit hashes equal; the killed peer then restarts and rejoins. The
  existing seven specs must still pass, and the benchmark matrix must be no worse.
- **6c. Evaluation:**
  - goodput per second across a leader kill;
  - two shards on two leaders against one leader;
  - (an injected round-trip delay was also planned and run; its results are withdrawn, see below).

**Phase 6 as implemented** (`internal/peer/shardlog/`, unless noted):

| Item | Detail | Where |
| --- | --- | --- |
| Wire format | `Ballot`, `LeaseMessage` (`PREPARE`/`PROPOSE`), `LeaseRequest` (a signed envelope), `LeaseResponse`, `Lease{holder, remaining_ms}`, `LeaderRequest`/`LeaderResponse`; new service `ShardLease` with `Lease` (between candidates) and `Leader` (for anyone). Generated with the same toolchain as Phase 3a | `shardlogpb/` |
| Lease protocol | Acceptor and proposer as pure state machines driven by the caller's clock. The acceptor also **refuses a lease longer than its start-up wait**, so that rule 3 holds even if candidates are configured with different durations (an addition to the plan) | `lease.go` |
| Election | One loop per shard: renew after a third of the lease, otherwise campaign when the candidate's own acceptor knows no live lease and `rank` × *L*/5 has passed. Rounds send to all candidates in parallel, bounded by *L*/5; an unanswered message counts as a refusal. Lease messages must be signed by a **peer** (MSP role) of the MSP configured for the candidate they claim to come from, within the clock-skew window, for a configured shard, from a candidate other than the receiver, with a ballot of that candidate | `election.go` |
| Found while writing tests | The stagger first counted from start-up, while the candidate's own acceptor was still in its wait. At a cold start every candidate's stagger had therefore expired by the time acceptors answered, and all campaigned at once: safe, but placement was not followed. A candidate now campaigns only once its own acceptor is ready | `election.go` |
| Sequencer | Per-shard slots instead of a fixed map. Winning a lease starts a log in a new random epoch, and renewals extend it. Every request checks the lease end itself, so a lapsed leader refuses (`Unavailable`, `ErrNotLeader`) even before its timer fires. The timer closes the log at the lease end, which ends its subscriptions. Running submissions finish. Without candidates, the static sequencer of Phase 3a is unchanged | `sequencer.go`, `log.go` |
| Router | Gateways and replicas reach each shard's leader through it. It caches the leader and looks it up by asking this peer's own election first, then every other candidate at once (2 s bound). On `Unavailable` it looks the leader up again and retries once if that finds another candidate. A subscription that fails forgets the leader, so the replica's next attempt finds the new one | `router.go` |
| Found while planning: the epoch of an empty log | Replicas learned an epoch only from entries, and a new leader's log starts empty. With positions taken from the local replica, a Gateway would have kept sending the old epoch, every `Reserve` would have failed, and nothing would ever have been appended. Now a subscription from another epoch starts with a `Snapshot` at `base − 1`, which for a fresh log is an empty snapshot at index 0. `Reserve` also accepts index 0 in any epoch, as `ViewAt` already did, because index 0 is the committed state of every epoch | `log.go`, `sequencer.go`, `source.go` |
| Local position | `CurrentPosition` returns the local replica's position instead of calling `CurrentIndex`. The RPC remains for tools and tests | `gateway.go` |
| Found while reviewing the existing specs: reading one's own reservations | Withdrawals endorsed one after another through one Gateway must each see the previous one. Previously the leader's tail guaranteed that; the local replica may lag the `Reserve` that just returned. `Reserve` now returns once the local replica has applied the new entry, bounded by 1 s. On the leader's own peer that is in process; elsewhere it overlaps with the response's own trip | `gateway.go`, `replica.go` |
| Found by the failover benchmark: a stale overlay after a leader fails | The first failover smoke run (16 hot accounts, 32 clients) committed **nothing for 5 s** after the leader was killed. The follower's replica kept the dead leader's overlay, whose pending reservations no one would drop or commit any more. With the position taken from that replica, every endorsement read their uncommitted writes and failed at commit (`SPECULATIVE_READ_CONFLICT`). Before the local position, the `CurrentIndex` call to a dead sequencer failed and the Gateway endorsed without speculation; this restores that. The replica records whether a subscription to a leader is open, and `CurrentPosition` fails while none is, so proposals are endorsed as in stock Fabric. Rerun: 7–14 tps during the failover window (stock Fabric's rate under this contention), with 12 speculative conflicts in all (chains already in flight) | `replica.go`, `gateway.go` |
| Gateway hardening | `Confirm` failing with `Unavailable` (the leader is gone, is no longer the leader, or its broadcast failed) makes the Gateway submit the transaction itself, as `NotFound` already did. The ledger's transaction index returns the first copy of a transaction ID (lowest block), so a duplicate copy is harmless and the client sees the first one's outcome. An endorsement that fails because an endorser could not serve the position (a new exported marker, `endorser.SpeculationUnavailable`) is retried once without speculation. Other endorsement failures are not retried | `gateway.go`, `internal/pkg/gateway/endorse.go`, `speculation.go`, `core/endorser/speculation.go` |
| Configuration | `peer.shardLog.candidates` (address, MSP ID, TLS root certificate) and `peer.shardLog.leaseDuration` (5 s). This peer is the candidate whose address equals `peer.address`. Candidates and `sequencer` cannot both be set. Documented in `sampleconfig/core.yaml` | `peer.go` |
| Not done | Moving a shard back to its preferred candidate (no hand-back), warm takeover, batching lease messages of many shards, relaying the log between replicas. `Leader` is not authenticated: who leads is not secret | |

**Security review of the ShardLease service:**

| Concern | Status |
| --- | --- |
| Who can take part in elections | Only peers of the MSPs configured as candidates, in the role configured, with valid signatures. A client identity of a candidate's MSP is refused (`SatisfiesPrincipal` with the peer role, which needs NodeOUs) |
| Effect of a forged, replayed or delayed lease message | Liveness only: it can disturb elections, never make an entry valid. Replay is bounded by the clock-skew window (15 minutes, as for `Subscribe`). A replayed old `PROPOSE` to a freshly restarted acceptor can grant a phantom lease for one lease duration, which blocks elections for that long |
| Two leaders | Prevented under the stated clock assumption (rule 2). If drift exceeded the margin, the cost would be aborts, because log contents never decide validity |
| CPU per lease message | One signature verification per message; about 2 × candidates messages per shard per *L*/3 |

### File-by-file change list

| Phase | Path | Change |
| --- | --- | --- |
| 0 | `third_party/fabric-protos-go-apiv2/`, `third_party/fabric-protos-vl/` | Forked Go module; modified `.proto` sources |
| 0 | `go.mod`, `vendor/` | `replace`; `go mod vendor` |
| 0 | `common/capabilities/application.go`, `common/channelconfig/api.go` + 5 mocks | Capability |
| 0 | `core/ledger/kvledger/txmgmt/rwsetutil/rwset_builder.go`, `rwset_proto_util.go` | `AddToSpecReadSet`, `NewSpecKVRead` |
| 0 | `core/ledger/ledger_interface.go`, `gossip/privdata/coordinator.go` (+ fixtures in `gossip/privdata/coordinator_test.go`, `gossip/state/state_test.go`) | `CommitOptions.SpeculativeReads` |
| 1 | `core/ledger/speculative/` (new) | Shared constants and helpers |
| 1 | `core/committer/txvalidator/v20/plugindispatcher/dispatcher.go` | `_vl` marker check and policy-loop exemption; `ChannelResources.Capabilities()` |
| 1 | `core/ledger/kvledger/txmgmt/validation/spec_validator.go` (new), `validator.go`, `types.go`, `batch_preparer.go` | Rules (a)/(b); last-writer records; options |
| 1 | `core/ledger/kvledger/txmgmt/txmgr/lockbased_txmgr.go`, `core/ledger/kvledger/kv_ledger.go` | `…WithOptions` plumbing from `CommitOptions` |
| 1 | Tests: `validation/spec_validator_test.go`, `v20/spec_validator_test.go`, `kvledger/tests/speculative_test.go`, `speculative/speculative_test.go` | Rules, dispatcher, end-to-end, CouchDB |
| 2 | `core/ledger/speculative/overlay.go`, `simulator.go` (+ tests) | Overlay, simulator wrapper |
| 2 | `core/endorser/speculation.go` (new), `endorser.go`, `fake/speculation_view_provider.go` (generated), `speculation_test.go` | Hints, view selection, wrap and retry, `_vl` excluded from chaincode interest |
| 2 | `core/ledger/kvledger/tests/speculative_test.go` | Phase 2 gate test |
| 3 | `internal/peer/shardlog/` (new: `log.go`, `verify.go`, `sequencer.go`, `ratelimit.go`, `replica.go`, `source.go`, `peer.go`, `shardlogpb/`, tests), `internal/peer/node/start.go`, `sampleconfig/core.yaml`, `core/endorser/speculation.go` (epoch) | Log service |
| 4 | `internal/pkg/gateway/endorse.go`, `submit.go`, `config/options.go` | Gateway hooks |
| All | `docs/source/metrics_reference.rst` | `make generate-metrics-doc` |
| Tests | `integration/speculative/` (new) | End-to-end and adversarial suites |

## 8. Protobuf toolchain

Ledger and peer messages come from `github.com/hyperledger/fabric-protos-go-apiv2` v0.3.7
(`go.mod:21`), generated from `hyperledger/fabric-protos` with `buf` managed mode. `make protos` in
this repo does not regenerate them.

Verified reproducible: with the tools below, regenerating the **unmodified** v0.3.7 sources
produces `kv_rwset.pb.go` and `transaction.pb.go` byte-identical to the vendored files.

| Tool | Version | Note |
| --- | --- | --- |
| `buf` | 1.47.2 | Uses upstream `buf.gen.yaml` managed overrides, Go plugin only |
| `protoc-gen-go` | v1.34.2 | Matches the vendored headers |
| Source | `hyperledger/fabric-protos` tag `v0.3.7` | Go module tag `v0.3.7` |

`scripts/vl_gen_protos.sh` reproduces the generation. The modified sources are in
`third_party/fabric-protos-vl/`; the full forked Go module is in `third_party/fabric-protos-go-apiv2/`
and is wired in by a `replace` in `go.mod`. `go mod vendor` then changed only the two generated
files and `vendor/modules.txt` under `vendor/`, and added four indirect checksums to `go.sum`.

Other generators, all pinned by `tools/go.mod` and installed outside the repo:

| Tool | Version | Used for |
| --- | --- | --- |
| counterfeiter | v6.12.2 | Regenerated the three counterfeiter capability mocks (additive diff) |
| mockery | v2.53.6 (pinned) | **Not used.** The two existing mockery mocks were generated by v2.14.0; regenerating would rewrite them. `SpeculativeReads` was added by hand in their exact v2.14 style |
| golangci-lint | pinned in `tools/go.mod` | Lint of touched packages |

## 9. Testing and benchmark plan

| Level | What | Where |
| --- | --- | --- |
| Unit | Rules (a)/(b), negative cases, last-writer records, dispatcher checks | `core/ledger/kvledger/txmgmt/validation/`, `core/committer/txvalidator/v20/plugindispatcher/` |
| Unit | Overlay versioning, wrapper taint/retry, sorted `SpecRead` injection | `core/ledger/speculative/` |
| Unit | Log admission, expiry cascade, eviction wait, WAL restart | `internal/peer/shardlog/` |
| Determinism | Live commit vs `CommitLostBlock`: identical state, flags, commit hash | `core/ledger/kvledger` |
| Determinism | Two endorsers, same *i*, identical payloads (incl. lagging ledger) | `core/endorser` with fakes |
| Compatibility | Full `make unit-test` and integration suites with capability off | Existing |
| Integration | 2 orgs, Raft, hot keys, leader kill, non-confirming client | `integration/speculative`, modelled on `integration/gateway`, `integration/raft`, chaincode `integration/chaincode/kvexecutor` |
| Integration | SmartBFT child-before-parent rate | Modelled on `integration/smartbft` |
| Benchmark | Validation cost; goodput vs contention, chain length, cascade loss, latency | `core/ledger/kvledger/benchmark/experiments`; external load against nwo |

Adversarial cases: equivocating log leader; forged `RESERVE` value; never-confirming client; `_vl`
writes on a capability-off channel.

## 10. Risks, constraints and open decisions

| Risk | Phase | Mitigation |
| --- | --- | --- |
| `_vl` exemption from policy checks admits unendorsed writes | 1 | Accept only the exact marker; derive records in the ledger; adversarial tests; separate review |
| A rule depends on peer-local data and peers diverge | 1 | Rules read only block and state; commit-hash comparison; snapshot-bootstrapped peer in integration tests |
| Protobuf fork drifts from upstream | 0 | Two additive fields; rebase per upstream tag |
| Unsigned metadata hints abused | 2, 4 | Bounded `WaitFor`; per-identity `Reserve` limit |
| Log service grows into a second consensus system | 3, 6 | Ship 3a first. Phase 6 adds consensus on leadership only (a lease), never on log entries |
| Chain fragility erases gains | 4-5 | Tight TTL; measure cascade loss early |

**Do not touch:** `orderer/`; the chaincode shim and `fabric-chaincode-go`; default `configtx.yaml`
profiles; existing validation codes and numbers; behaviour of channels without the capability.

**Open decisions**

- [x] Capability name: `VL_SPECULATIVE_READS` (feature-style, easy to rename; decided at Phase 0).
- [ ] Whether the `_vl`/`w` marker write is persisted or dropped in `applyWriteSet`.
- [x] TTL and per-identity reservation limits: `reservationTTL` 10 s, `commitTimeout` 60 s, 50 reservations per second with a burst of 100 per creator, `maxLiveReservations` 10 000 per shard (Phases 3a and 5; all configurable).
- [ ] Shard membership in `core.yaml` (v1) vs channel config.
- [x] Whether to build Phase 3b: no. Replaced by Phase 6 (elected per-shard leaders with a diskless lease), because the log is soft state (decided 2026-10-30; Phase 6 is proposed, not built).
- [x] Retention bound that triggers `EVICT`: commits are evicted by their `Commit` entry at once. Memory is reclaimed at the horizon, after `viewRetention` (2 min) (Phase 5).

## 11. Paper notes

**Claim:** speculative reads of uncommitted writes can be made compatible with Fabric's
multi-org endorsement and unchanged orderer, raising per-hot-key goodput from about one commit per
block cycle to about one per log-replication round.

**Contributions:** snapshot-pinned endorsement over a replicated reservation log (R1, R2);
provenance-and-hash speculative reads validated only at commit (R3, R6); parent-before-child
submission without orderer changes (R4, R5); implementation and evaluation.

**Positioning:** concede the log is a per-shard sequencer; its order is advisory, commit order
comes from the unchanged orderer, safety lives in validation, multi-org endorsement is kept.

**Prior work to verify before citing** (from memory): Fabric++, FabricSharp, XOX Fabric,
FabricCRDT; BIDL, NeuChain, ParBlockchain/OXII, Eve; Hekaton commit dependencies, Bamboo, early lock
release, Aria; the patent cited in the original document.

**Evaluation:** per-hot-key goodput vs contention (Zipf 0-1.2) against Fabric and FabricSharp;
chain length and cascade loss under injected failures; 2-4 orgs, LAN and WAN; ablations (no hash,
no ordered submission, no rule b); latency and failover cost. Workloads: Smallbank, skewed YCSB.

## 12. Implementation log

| Date | Phase | Change | Verification |
| --- | --- | --- | --- |
| 2026-10-23 | Setup | Branch `virtual-ledger` from `origin/main` `fa3476f84`; upstream tracking removed | `git branch -vv` |
| 2026-10-23 | 0 | Protobuf toolchain verified byte-identical on unmodified sources | `diff` of regenerated vs vendored files |
| 2026-10-23 | 0.1 | `SpecRead` (KVRead field 3) and `SPECULATIVE_READ_CONFLICT = 26` generated into `third_party/fabric-protos-go-apiv2`; `replace` + vendor | Generated diff contains only the new field, message and enum value; `go build ./...` passes (the pre-existing `core/handlers/endorsement/plugin` message is a `-buildmode=plugin` package) |
| 2026-10-23 | 0.2 | Capability `VL_SPECULATIVE_READS`; `SpeculativeReads()` true only with `V2_5`; interface + 5 mocks | `common/capabilities` tests incl. new `TestApplicationVLSpeculativeReads` |
| 2026-10-23 | 0.3 | `AddToSpecReadSet`, `NewSpecKVRead` | New `TestTxSimulationResultWithSpecReads`, `TestSpecReadReplacedByLaterRead` |
| 2026-10-23 | 0.4 | `CommitOptions.SpeculativeReads`, set by the coordinator; coordinator test fixtures get an optional `SpeculativeReads` expectation | `gossip/privdata` tests |
| 2026-10-23 | 0 | Full suite found one fixture missed by the first search: `gossip/state/state_test.go` builds the coordinator with a strict capability mock; it now gets the same optional `SpeculativeReads` expectation | `gossip/state` panicked before the fix, passes after |
| 2026-10-23 | 0 gate | **Passed** | Full unit suite: the same 344 packages and flags as `scripts/run-unit-tests.sh` (`-short -timeout=20m`, CouchDB 3.4.2, `pkcs11` package twice), run in disk-guarded batches because the host disk has about 2 GB free. All pass except `core/ledger/pvtdatastorage` `TestStoreFilterPurgedKeys`, a pre-existing upstream flake: it fails 10/20 runs on this branch and 11/20 on unmodified `fa3476f84`. `-race` on every Phase 0 package (the full suite could not run with `-race` on this disk). `make basic-checks` components: `check-go-version`, `references`, `license`, `trailing-spaces`, `filename-spaces`, `linter` (full repo and `ccaas_builder`: 0 issues), `check-metrics-doc`, `check-swagger`, `check-help-docs`: all pass |
| 2026-10-23 | 0 | Committed as `91da296c7` (local branch only) | |
| 2026-10-23 | 1 | Commit-time rules (a)/(b), last-writer records, `_vl` dispatcher handling, options plumbing; see "As implemented" in Phase 1 | 24 rule cases (LevelDB) + CouchDB scenario; 3 dispatcher tests; ledger end-to-end test with capability on, off, and statedb rebuild through the recovery path (state and commit hash identical) |
| 2026-10-23 | 1 gate | **Passed** | Regression: all 69 packages of `core/ledger/...`, `core/committer/...`, `gossip/privdata/...`, `gossip/state/...`, `core/peer/...`, `core/scc/...` pass; `-race` on every Phase 1 package; every test package in the repo compiles; golangci-lint full repo: 0 issues; license and trailing-space checks; security review above. **Not run:** integration suites (`integration/`), which need Fabric Docker images the disk cannot hold |
| 2026-10-23 | 1 | Committed as `9dbbec3fb` (local branch only) | |
| 2026-10-23 | 2 | Overlay, simulator wrapper, endorser hints / wrap / retry, `_vl` excluded from chaincode interest; see "As implemented" in Phase 2 | 6 overlay tests, 5 wrapper tests, 5 endorser test groups (speculative endorsement, determinism across two endorsers, retry without overlay, four not-used cases, two error cases) |
| 2026-10-23 | 2 gate | **Passed** | `TestSpeculativeSimulatorCommits`: three chained withdrawals simulated through the wrapper over the ledger's own simulator all commit valid in one block (100 to 65); two endorsers at the same index give identical bytes; without the overlay the same pattern gives one valid and one `MVCC_READ_CONFLICT`, as in stock Fabric. Regression: all 67 packages of `core/endorser/...`, `core/ledger/...`, `core/committer/...`, `internal/peer/node/...`, `internal/pkg/gateway/...` pass; `-race` on the endorser and speculative packages; every test package compiles; golangci-lint full repo: 0 issues |
| 2026-10-23 | 2 | Committed as `085c19dfc` (local branch only) | |
| 2026-10-23 | 0-2 | Full unit suite **with `-race`** (possible after disk space was freed): 345 packages, same selection and flags as `scripts/run-unit-tests.sh` plus `-race` | All pass, **zero data races**. One failure, `core/container/externalbuilder` `TestExternalbuilders`, was environmental: it binds a Unix socket under `TMPDIR`, and the long scratchpad path exceeded the 108-byte socket-path limit (`bind: invalid argument`). It passes with `-race` and a short `TMPDIR` |
| 2026-10-24 | 0-2 | **Integration suites** (`make integration-test-prereqs`, then ginkgo) from a worktree pinned at `085c19dfc`, so that Phase 3 work could not leak in: gateway, sbe, ledger, lifecycle, e2e, pvtdata | 75 of 76 specs pass: Gateway 23/23, State-Based Endorsement 1/1, Ledger 9/9, Lifecycle 10/10, Private Data 14/14, EndToEnd 17/18. The one failure ("docker chaincode builds old ccenv 3.1.3 with go 1.25.2") is pre-existing in this environment. The test chaincode module requires Go 1.27.0, the ccenv 3.1.3 image ships Go 1.25.2, and fetching the newer toolchain inside the build container exceeds the 60 s install timeout. It fails identically on unmodified upstream `fa3476f84`, with the image pulled locally; `integration/` is identical to upstream, and the same spec with the current ccenv passes |
| 2026-10-24 | 3a | Shard log: protos, sequencer (verification, admission, epochs, rate limit), replica, local and remote sources, peer configuration and wiring, epoch added to Phase 2 hints; see "Phase 3a as implemented" | 12 shard-log test groups (log, rate limiter, sequencer with 9 rejection cases, subscription with 5 rejection cases, replica, waits, local replication, configuration incl. the sample `core.yaml`, start in both roles, TLS requirement); timing-sensitive tests pass 20 times in a row with `-race` |
| 2026-10-24 | 3a gate | **Passed** | `TestTwoReplicasOverGRPCAgree`: two replicas (the endorsers of two organisations) replicating one sequencer over real gRPC converge, and simulating the same proposal at each index gives byte-identical read-write sets. Regression with `-race`: all 33 packages of `core/endorser/...`, `internal/peer/...`, `internal/pkg/gateway/...`, `core/ledger/speculative/...` pass with zero races; every test package compiles; golangci-lint full repo: 0 issues; license, trailing-space and metrics-documentation checks pass. A multi-peer network test needs the Gateway hooks and comes with Phase 4 |
| 2026-10-24 | 3a | Committed as `059ec4b9d` (local branch only). Integration suites from a worktree pinned at that commit (shard log off, the default): Gateway 23/23, Lifecycle 10/10, EndToEnd 17/17 (the known environmental old-ccenv spec skipped) | Peer startup with the new wiring is unchanged when the shard log is off |
| 2026-10-24 | 4 | Gateway integration: position hints, reserve after the policy is met, `Confirm` RPC, parent-before-child ordered submission through a sticky orderer, local-endorser metadata sanitising, peer wiring, integration suite; see "Phase 4 as implemented" | Shard-log confirm tests (parent before child including child confirmed first, idempotency, independent transactions do not wait, parent timeout and parent broadcast failure give `Aborted`, five rejection cases, no broadcaster); Gateway tests (speculative endorse and submit, three not-used cases, reserve failures, submit fallbacks, metadata sanitising, ordered broadcast) |
| 2026-10-24 | 4 | **Integration found a bug**: the first run of `integration/speculative` failed at the first endorsement of the shard. The sequencer reported position (epoch *E*, index 0), but the replicas, which learn the epoch from their first log entry, were still in epoch 0. `ViewAt` waited for an epoch change until the endorser's 2 s bound expired, and the Gateway returned `Aborted`. Fix: index 0 is served immediately as the empty view in any epoch ("Empty snapshot" above), with a regression test. The ordinary-chaincode spec passed in that same run | First run: 1 of 2 specs passed; after the fix, both pass |
| 2026-10-24 | 4 | The nwo default cuts one transaction per block, so rule (a) was never exercised end to end. Added a spec with blocks of up to 10 transactions | Two runs: the batched spec committed all five chained transactions **valid in one block**; the default spec committed them valid in five blocks; the ordinary chaincode gave one valid and four `MVCC_READ_CONFLICT` (`a` = 99). In the earlier two-spec form, 3 consecutive runs also passed. No containers left behind |
| 2026-10-24 | 4 gate | **Passed** | Gateway integration suite on the Phase 4 tree (shard log off, the default): 23/23, so the new `Endorse`/`Submit` hooks leave stock behaviour unchanged. Regression with `-race`: the same 33 packages as the Phase 3a gate pass with zero races; every test package in the repo compiles (393 packages); golangci-lint full repo: 0 issues; `check_license.sh`, `check_trailingspaces.sh`, `metrics_doc.sh check` pass |
| 2026-10-24 | 4 | Committed as `77ecb567c` (local branch only) | |
| 2026-10-29 | 5 | Phase 5 split into 5a (resolution) and 5b (memory bounds); design decisions recorded before coding (see Phase 5) | |
| 2026-10-29 | 5a | Outcome reader, `Commit` and multi-ID `Drop` entries, cascades, expiry, commit timeout, drop on submission failure, settling of resolved reservations, replica height wait; see "Phase 5a as implemented" | Overlay: multi-producer drop, commit hiding plus required height (including a commit of an older block). Shard log: block parsing (duplicates, other header types, empty IDs, short filter, empty metadata), `resolveBlock` (commit plus cascade, first outcome wins, resolved outcomes ignored, other channel ignored, client-broadcast reservation), expiry at and after the TTL and the commit timeout, four submission-failure cases (broadcast failure releases a waiting child at once, parent timeout, parent dropped while the child waits, committed while waiting is not broadcast again), dropped parent rejected at `Reserve`, outcome reader joining a channel late and stopping on cancel, `Run` expiring. The new tests pass 30 times in a row with `-race` |
| 2026-10-29 | 5a | A unit test found a panic: `blockOutcomes` indexed the block metadata without a bounds check. Fixed | |
| 2026-10-29 | 5a | Three integration specs, one per liveness failure of Phase 5: a producer fails at commit; a producer commits and a write outside the log follows; a reservation is never submitted (TTL 2 s). Writes outside the log use the peer CLI, which calls the endorsers and the orderer directly. The specs wait on the sequencer's own `CurrentIndex` rather than sleeping | All 6 specs pass |
| 2026-10-29 | 5a | **Negative control**: the three new specs, run against the Phase 4 commit (fixed sleeps in place of the log-index waits, which need 5a), all **fail** as predicted. The follow-up transaction is `SPECULATIVE_READ_CONFLICT` in the first two specs; in the third, its `Submit` is `Aborted: parent … was not submitted within 5s`. So the failures were real, and 5a is what fixes them | 0 of 3 pass on Phase 4; 3 of 3 pass on 5a |
| 2026-10-29 | 5a | The outcome reader's loop body became the named method `readOutcomes` with a `blockCursor`, so its log lines name a function instead of `func1`. No behaviour change | Unit tests re-run, 10 runs of `TestWatchOutcomes` |
| 2026-10-29 | 5a gate | **Passed** | `integration/speculative` on the final code: 6 of 6 specs, twice in a row, no containers left. Regression with `-race`: the 33 packages of the Phase 4 gate (17 with tests) pass with zero races; `core/ledger/kvledger/tests` speculative test passes; every test package compiles (393); golangci-lint full repo: 0 issues; license, trailing-space and metrics-documentation checks pass. The Gateway integration suite was not re-run: 5a does not touch `internal/pkg/gateway`, and the peer starts the shard log only when it is enabled |
| 2026-10-29 | 5a | Committed as `55ead71cd` (local branch only) | |
| 2026-10-29 | 5b | Horizon, truncation, carried reservations, snapshots, overlay collection, `maxLiveReservations`, replica restore with logging; see "Phase 5b as implemented" | Overlay: collection at the horizon, refusal below it, restore validation. Shard log: truncation and collection, ID reuse, live bound, below-horizon `FailedPrecondition`, replica restore (new epoch, same epoch, malformed snapshots). Equivalence property over 60 random logs (510 comparisons with carried reservations) |
| 2026-10-29 | 5b | **Compressed soak** (stands in for the plan's 24-hour soak, which this environment cannot run) | 10 s with `-race`: 14 890 reservations, flat. 60 s with `-race`: 55 196 reservations, 98 956 log entries appended, about 770 retained at the end, zero races. **10 minutes**: 911 119 reservations (625 246 confirmed, the rest abandoned, rejected or lost), 1 575 496 log entries appended, 1 417 retained at most in the last third, against 1 509 in the middle third. Every sequencer and overlay structure stays flat; the heap after GC is 3.8 MiB at 40% and 3.2 MiB at the end; the replica that joined from a snapshot serves the same views as the one that replicated from the start |
| 2026-10-29 | 5b | The integration suite starts peers one at a time so that one can be restarted. New spec: with `viewRetention` 3 s, a held reservation ends up before the horizon; Org2's peer is restarted and its replica restores from a snapshot (logged: `index=3 horizon=4 reservations=1`); a transaction that reads the held one's uncommitted write is endorsed identically by both organisations, and both commit valid. The idle log stays at two horizons (`Consistently`) | 7 of 7 specs pass |
| 2026-10-29 | 5b gate | **Passed** | Regression with `-race`: the 33 packages (17 with tests) pass with zero races; `core/ledger/kvledger/tests` speculative test passes; every test package compiles (393); golangci-lint full repo: 0 issues; license, trailing-space and metrics-documentation checks pass |
| 2026-10-29 | 5b | Committed as `87d894421` (local branch only) | |
| 2026-10-29 | Eval | Benchmark suite `integration/vlbench` and chaincode `integration/chaincode/bank` (committed as `c0680e35d`). Smoke runs found two harness problems, both fixed before measuring: the network lacked a V2 application capability in vanilla mode (both modes now use `V2_5`); and transfer latency counted only completed transfers, which hides starvation (Jain's fairness and the abort rate were added) | Smoke runs in both modes, all correctness checks passing |
| 2026-10-29 | Eval | Main matrix: upstream, branch-vanilla and branch-vl, 7 workloads, 3 interleaved repetitions. Then capacity (256 clients) and 2 s batches, 3 repetitions each, and a submit-latency run to locate the capacity overhead; see section 13 | 89 workload runs, 67 803 balances checked on both peers, all correct, commit hashes equal. VL off equals upstream (1.00×). Contention: 2.05×–60.3× with 64 clients. **Limitations found**: 0.54× at capacity without contention (serialised per-shard broadcast, submit p50 159 against 9 ms), and only 2.15× at extreme contention with 256 clients (retry storm) |
| 2026-10-30 | Eval | Shard broadcast lock removed (`de30027bc`, correction C5), with a test that independent transactions are in flight together while a child waits. The benchmark records per-node CPU and can capture peer CPU profiles. Interleaved re-run of the main matrix and capacity (3 repetitions each), plus a profile of both peers at capacity. Repetition 3 of the capacity run was first aborted by the runner's disk guard (verbose logs of about 500 MB each) and re-run without verbose logs. See section 13, follow-up | 55 workload runs, 50 219 balances, all correct. Capacity 0.54× → 0.91×; sequencer work 0.86 ms CPU per transaction, mostly signature checks; serial section 1.2 µs per reservation |
| 2026-10-30 | 6 | Design for elected, crash-tolerant, scaled-out sequencing recorded before coding (Phase 6, proposed); it replaces Phase 3b. Found while reviewing the code: a reserved transaction's `Submit` fails with `Unavailable` instead of falling back when the sequencer is down | Not built |
| 2026-10-30 | 6a | Lease protocol (acceptor, proposer), election loop, signed `ShardLease` service, leased sequencer slots; see "Phase 6 as implemented" | **Gate passed.** `TestLeaseNeverHasTwoLeaders`: 2 000 simulated runs (1 000 each with 3 and 5 candidates; 10 simulated minutes each, about 333 hours in all) with crashes and restarts, 5% message loss, 1% duplicates, 2% of messages delayed up to two leases, clock offsets up to an hour and rates within ±0.4%. **No instant with two leaders**, across 168 809 changes of leader and 15 281 crashes of a leader; a leader existed 93.6% (3) and 96.4% (5) of the time. Negative controls with the same checker: proposers that ignore reported leases (rule 1) fail in 1 000 of 1 000 runs, acceptors without the restart wait (rule 3) in 399, and clock drift of ±10% (beyond the margin, rule 2) in 130. Election tests over an in-memory network that signs and verifies every message, sampled every 2 ms for two sequencers serving one shard (none seen): preferred candidates elected and renewed in the same epoch; failover in 715 ms with a 500 ms lease; the old leader's subscription ends; no hand-back after a restart; no leader without a majority; 11 rejection cases for lease messages. 20 repetitions with `-race` |
| 2026-10-30 | 6b | Router, epoch announcement by snapshot, index 0 in any epoch, local position with read-your-reservations, Gateway fallbacks, configuration | `TestStartWithCandidates`: three peers' shard logs over gRPC elect a leader; a follower reserves through it at its own replica's position; after the leader stops, a new one leads in 700 ms (500 ms lease) and the replicas learn its epoch from its empty log. Gateway: retry without speculation only for the new marker, `Confirm` fallback codes. **Integration:** the 7 existing specs (fixed sequencer) and a new failover spec pass (8 of 8). Failover spec: four peers, three candidates; a five-transaction chain through the follower's gateway commits valid; the leader is killed with SIGKILL; a new leader is seen after 3.1 s, 2.0 s and 3.1 s in three runs (2 s lease); a client submitting one transaction at a time meanwhile commits 401, 455 and 409 valid with **no endorsement or submit errors and no invalid transaction**; chains commit valid again with the new leader and through the restarted peer, which does not take the shard back; balances and commit hashes agree on every running peer. Regression with `-race`: 17 packages with tests (endorser, peer, gateway, speculative); golangci-lint on all touched packages: 0 issues |
| 2026-10-30 | 6b | **The failover benchmark found a stall**, introduced by the local position: for the 5 s until the new leader, goodput was zero. Fix: speculate only while the local replica is subscribed to a leader (see "Phase 6 as implemented") | Smoke rerun: 7–14 tps during the window instead of 0. Unit test of the subscription flag; integration suite 8 of 8 again; gateway and endorser regression with `-race`; lint clean |
| 2026-10-30 | 6c | Evaluation: the matrix and capacity with the Virtual Ledger off, on with the fixed sequencer, and on with elected leaders (3 repetitions each); the failover benchmark (3 repetitions each); delays between nodes of 0–100 ms round trip in a network namespace (`VL_BENCH_DELAY`, 2 repetitions; withdrawn since, as simulated latency). See section 13, "Phase 6 evaluation" | 119 workload runs, 116 712 balances, all correct. Elected = fixed within noise; capacity 0.93×; a leader crash costs the speed-up for 5.5 ± 1.1 s (5 s lease) and nothing else; contention gains 9.1× to 4.4× from a 0 to 100 ms round trip |

## 13. Evaluation against vanilla Fabric

Measured on 2026-10-29. Raw results: `docs/virtual-ledger/results/2026-10-29/`. Tables are
generated from them by `scripts/vl_bench_analyze.py <directory>`.

### Method

| Item | Choice |
| --- | --- |
| Configurations | **upstream**: unmodified Fabric at `fa3476f84` (the base of this branch), built in a separate worktree that holds only the benchmark files. **branch-vanilla**: this branch, Virtual Ledger off. **branch-vl**: this branch, shard log and `VL_SPECULATIVE_READS` on. All three use the `V2_5` application capability; vl adds only its own |
| Network | nwo: two organisations with one peer each, one etcdraft orderer, TLS. Org1's peer is the sequencer, Org2's a replica. Ledgers on tmpfs |
| Blocks | Batch timeout 500 ms (also 2 s, Fabric's default), at most 100 transactions per block |
| Chaincode | `integration/chaincode/bank`: `transfer(from, to, amount)` reads and writes both balances. Endorsement policy `AND(Org1.peer, Org2.peer)` |
| Clients | Closed loop, half through each organisation's gateway. A client retries a transfer until it commits (1–20 ms jittered pause, at most 50 attempts), then starts the next. Accounts are drawn uniformly from a hot set of *hot* accounts: 2 is maximal contention (every transfer touches both); 4096 is almost none |
| Metrics | **Goodput**: valid commits per second within 30 s. **Abort rate**: failed attempts over all attempts. **op latency**: first attempt to valid commit (completed transfers only). **tx latency**: endorse to commit of the valid attempt. **endorse** and **submit**: latency of successful calls. **Fairness**: Jain's index over completed transfers per client |
| Correctness, after every workload | Each touched account's balance, queried on **each peer** with the CLI, equals the initial balance plus its committed transfers. Transactions whose submit failed are resolved through their commit status. The total is conserved, and both peers computed the **same commit hash** for their latest block. The transfer chaincode commutes, so the expected state depends only on which transfers committed |
| Repetitions | 3 per cell, with configurations interleaved within each repetition to spread drift (laptop CPU) |
| Host | One laptop: Intel i7-1360P (16 threads), 15 GiB RAM. The clients, both peers and the orderer share it |

### Correctness

**89 workload runs, 67 803 account balances checked on both peers: all correct.** In every run the
total was conserved, and the two peers' commit hashes were equal. The Virtual Ledger committed
long chains of dependent transfers: 110 valid transfers per second on two accounts with 500 ms
blocks is about 55 per block on average (derived, not measured per block). Every resulting
state equals the sum of the committed transfers, identically on both peers.

### Main matrix (500 ms batches, 3 repetitions, mean ± standard deviation)

| hot | clients | config | goodput (tps) | abort rate | op p50 (ms) | op p99 (ms) | tx p50 (ms) | endorse p50 (ms) | fairness |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 4096 | 1 | upstream | 1.9 ± 0.0 | 0.0 ± 0.0% | 516 ± 0 | 524 ± 1 | 516 ± 0 | 7.6 ± 0.0 | 1.0 ± 0.0 |
| 4096 | 1 | branch-vanilla | 1.9 ± 0.0 | 0.0 ± 0.0% | 516 ± 0 | 524 ± 0 | 516 ± 0 | 7.6 ± 0.2 | 1.0 ± 0.0 |
| 4096 | 1 | branch-vl | 1.9 ± 0.0 | 0.0 ± 0.0% | 518 ± 1 | 526 ± 1 | 517 ± 1 | 8.7 ± 0.6 | 1.0 ± 0.0 |
| 4096 | 64 | upstream | 111 ± 1 | 2.7 ± 0.3% | 556 ± 1 | 1115 ± 2 | 555 ± 1 | 36.0 ± 0.7 | 1.0 ± 0.0 |
| 4096 | 64 | branch-vanilla | 111 ± 1 | 2.6 ± 0.1% | 556 ± 1 | 1114 ± 2 | 555 ± 1 | 36.4 ± 0.6 | 1.0 ± 0.0 |
| 4096 | 64 | branch-vl | 113 ± 0 | 2.7 ± 0.0% | 564 ± 0 | 585 ± 1 | 563 ± 0 | 43.8 ± 0.2 | 1.0 ± 0.0 |
| 128 | 64 | upstream | 55.1 ± 0.2 | 52.1 ± 0.1% | 560 ± 1 | 5196 ± 326 | 552 ± 1 | 34.0 ± 0.2 | 1.0 ± 0.0 |
| 128 | 64 | branch-vanilla | 55.0 ± 1.3 | 52.3 ± 1.2% | 561 ± 2 | 5532 ± 560 | 550 ± 1 | 34.1 ± 0.6 | 1.0 ± 0.0 |
| 128 | 64 | branch-vl | 113 ± 0 | 42.4 ± 0.1% | 562 ± 1 | 581 ± 1 | 543 ± 4 | 25.0 ± 1.6 | 1.0 ± 0.0 |
| 16 | 64 | upstream | 12.6 ± 0.2 | 89.3 ± 0.1% | 1087 ± 10 | 22311 ± 1968 | 542 ± 1 | 32.4 ± 0.2 | 0.7 ± 0.0 |
| 16 | 64 | branch-vanilla | 12.6 ± 0.0 | 89.3 ± 0.1% | 1097 ± 10 | 23936 ± 2166 | 543 ± 1 | 33.1 ± 0.3 | 0.7 ± 0.0 |
| 16 | 64 | branch-vl | 113 ± 0 | 77.9 ± 0.1% | 562 ± 1 | 583 ± 2 | 445 ± 0 | 10.3 ± 0.2 | 1.0 ± 0.0 |
| 2 | 4 | upstream | 1.9 ± 0.0 | 75.0 ± 0.0% | 517 ± 0 | 2419 ± 3282 | 517 ± 0 | 6.9 ± 0.0 | 0.3 ± 0.1 |
| 2 | 4 | branch-vanilla | 1.9 ± 0.0 | 75.0 ± 0.0% | 517 ± 0 | 4309 ± 3279 | 516 ± 0 | 6.8 ± 0.1 | 0.4 ± 0.1 |
| 2 | 4 | branch-vl | 7.6 ± 0.0 | 59.7 ± 0.2% | 519 ± 1 | 526 ± 2 | 502 ± 1 | 9.0 ± 0.1 | 1.0 ± 0.0 |
| 2 | 16 | upstream | 1.9 ± 0.0 | 93.8 ± 0.0% | 522 ± 0 | 17931 ± 6120 | 521 ± 0 | 9.4 ± 0.1 | 0.2 ± 0.0 |
| 2 | 16 | branch-vanilla | 1.9 ± 0.0 | 93.8 ± 0.0% | 522 ± 0 | 21059 ± 3472 | 522 ± 0 | 9.7 ± 0.3 | 0.2 ± 0.1 |
| 2 | 16 | branch-vl | 29.9 ± 0.0 | 81.7 ± 0.3% | 528 ± 0 | 537 ± 1 | 431 ± 0 | 8.9 ± 0.2 | 1.0 ± 0.0 |
| 2 | 64 | upstream | 1.8 ± 0.0 | 98.4 ± 0.0% | 554 ± 8 | 27073 ± 79 | 541 ± 2 | 33.3 ± 0.4 | 0.3 ± 0.1 |
| 2 | 64 | branch-vanilla | 1.8 ± 0.0 | 98.4 ± 0.0% | 551 ± 2 | 26883 ± 335 | 541 ± 1 | 33.6 ± 0.5 | 0.2 ± 0.0 |
| 2 | 64 | branch-vl | 110 ± 1 | 93.4 ± 0.1% | 507 ± 1 | 1037 ± 5 | 229 ± 2 | 7.9 ± 0.0 | 1.0 ± 0.0 |

| hot | clients | vl / upstream goodput | vl / branch-vanilla goodput | branch-vanilla / upstream |
| --- | --- | --- | --- | --- |
| 4096 | 1 | 0.98× | 0.98× | 1.00× |
| 4096 | 64 | 1.02× | 1.02× | 1.00× |
| 128 | 64 | 2.05× | 2.05× | 1.00× |
| 16 | 64 | 8.97× | 9.01× | 1.00× |
| 2 | 4 | 3.98× | 3.98× | 1.00× |
| 2 | 16 | 15.72× | 15.72× | 1.00× |
| 2 | 64 | 60.25× | 60.25× | 1.00× |

### Capacity (256 clients, 500 ms batches) and Fabric's default 2 s batches

| hot | clients | config | goodput (tps) | abort rate | op p50 (ms) | op p99 (ms) | tx p50 (ms) | endorse p50 (ms) | fairness |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 4096 | 256 | branch-vanilla | 1498 ± 40 | 21.8 ± 1.8% | 149 ± 2 | 492 ± 16 | 137 ± 1 | 48.0 ± 0.4 | 1.0 ± 0.0 |
| 4096 | 256 | branch-vl | 804 ± 89 | 5.6 ± 1.3% | 297 ± 4 | 520 ± 54 | 291 ± 7 | 34.9 ± 1.0 | 1.0 ± 0.0 |
| 2 | 256 | branch-vanilla | 8.7 ± 0.0 | 99.5 ± 0.0% | 1420 ± 227 | 6773 ± 100 | 114 ± 1 | 43.0 ± 0.6 | 0.4 ± 0.0 |
| 2 | 256 | branch-vl | 18.7 ± 0.3 | 99.4 ± 0.0% | 2105 ± 61 | 4437 ± 84 | 354 ± 2 | 48.6 ± 1.1 | 0.7 ± 0.0 |

| hot | clients | vl / upstream goodput | vl / branch-vanilla goodput | branch-vanilla / upstream |
| --- | --- | --- | --- | --- |

| hot | clients | config | goodput (tps) | abort rate | op p50 (ms) | op p99 (ms) | tx p50 (ms) | endorse p50 (ms) | fairness |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 4096 | 16 | branch-vanilla | 7.4 ± 0.0 | 1.1 ± 0.5% | 2025 ± 1 | 2704 ± 1167 | 2025 ± 1 | 11.0 ± 0.6 | 1.0 ± 0.0 |
| 4096 | 16 | branch-vl | 7.5 ± 0.0 | 1.0 ± 0.2% | 2029 ± 2 | 2034 ± 2 | 2028 ± 2 | 13.7 ± 0.8 | 1.0 ± 0.0 |
| 2 | 16 | branch-vanilla | 0.5 ± 0.0 | 93.8 ± 0.0% | 2022 ± 1 | 12134 ± 12619 | 2021 ± 1 | 9.4 ± 0.1 | 0.1 ± 0.0 |
| 2 | 16 | branch-vl | 7.5 ± 0.0 | 82.0 ± 0.0% | 2029 ± 1 | 2037 ± 3 | 1930 ± 2 | 8.7 ± 0.5 | 1.0 ± 0.0 |

| hot | clients | vl / upstream goodput | vl / branch-vanilla goodput | branch-vanilla / upstream |
| --- | --- | --- | --- | --- |

Where the overhead at capacity goes (one extra run per mode, with submit latency recorded):

| 4096 hot, 256 clients | goodput | endorse p50 | submit p50 | tx p50 |
| --- | --- | --- | --- | --- |
| branch-vanilla | 1346 tps | 53.7 ms | **9.0 ms** | 153 ms |
| branch-vl | 857 tps | 34.6 ms | **159.0 ms** | 313 ms |

### Findings

1. **No cost when off.** branch-vanilla equals upstream on every workload: goodput ratio 1.00×,
   with latencies within noise. The changes of Phases 0–5 cost nothing when the capability and
   the shard log are off.
2. **Contention.** Under contention the Virtual Ledger turns aborts into commits. With 64
   clients, goodput is 2.05× vanilla on 128 hot accounts, 8.97× on 16, and **60.3× on 2**
   (110 against 1.8 tps). Vanilla commits about one transfer per block on a hot pair, whatever
   the number of clients. With 4 and 16 clients on 2 accounts the gain is 3.98× and 15.7×, about
   the number of clients, which is vanilla's loss. At Fabric's default 2 s batches the gain on
   2 accounts is 15× (7.5 against 0.5 tps).
3. **Tail latency and fairness.** Vanilla starves clients under contention: Jain's index is
   0.2–0.4 on 2 accounts, and p99 transfer latency is 17–27 s with 16–64 clients. With the
   Virtual Ledger, fairness is 1.0 and p99 is 0.5–1.0 s. Even at low contention (4096 accounts,
   64 clients) the p99 halves, 585 against 1115 ms, because a conflict is retried within
   milliseconds instead of a block. With 64 clients, Virtual Ledger goodput on 2 accounts equals
   its uncontended goodput: the closed-loop bound (clients ÷ latency) is reached.
4. **Overhead when uncontended and lightly loaded.** Goodput and transaction latency are equal
   (517 against 516 ms with one client). Endorsement takes 1.1 ms more (8.7 against 7.6 ms) with
   one client and 7.8 ms more (43.8 against 36.0 ms) with 64. That is the position and
   reservation round trips to the sequencer.
5. **Limitation: throughput at capacity** (fixed on 2026-10-30, see the follow-up below: 0.91×
   after the fix). With 256 clients and no contention, the Virtual
   Ledger reaches **804 ± 89 tps against 1498 ± 40 tps (0.54×)**. The submit latency locates the
   cause: 159 ms against 9 ms. The sequencer broadcasts one transaction at a time per shard: it
   opens a Broadcast stream and waits for the orderer's acknowledgement while holding the shard's
   submission lock (Phase 4, `BroadcastInOrder`). A shard is therefore bounded by about 1 ÷ 1.2 ms
   in this setup. The fix is known and not yet built: one persistent Broadcast stream per shard,
   with sends pipelined. A single stream already preserves order, and acknowledgements return in
   order.
6. **Limitation: retry storms at extreme contention.** With 256 clients on 2 accounts the gain
   falls to **2.15×** (18.7 against 8.7 tps), with 99.4% of attempts aborted. The chain grows at
   about one link per endorsement round, since a reservation must be simulated at the latest
   position. Every aborted attempt costs two endorsements, so endorsement latency rises with the
   number of retrying clients (8 ms with 64 clients, 49 ms with 256). Vanilla wastes the same
   attempts at commit. Possible remedies, not built: exponential backoff in clients or the
   gateway, or a gateway that waits for the next position instead of retrying blindly.

### Threats to validity

- **Single host.** Clients, peers and orderer share 16 threads; absolute numbers are this
  laptop's, and only the ratios between configurations are meant to carry over. Ledgers are on
  tmpfs, so disk costs are absent from every configuration.
- **Topology.** One orderer, two organisations, one peer each. A multi-node Raft cluster adds
  consensus latency to every broadcast, which hurts the serialised submission of finding 5 more.
  More endorsing organisations make every aborted attempt of finding 6 more expensive.
- **Workload.** Closed-loop, uniformly chosen accounts in a hot set, and one commutative,
  read-modify-write chaincode. Range queries, private data and cross-shard transactions, which
  the Virtual Ledger handles conservatively (R7, R8), are not exercised. The clients' retry
  policy is the same for all configurations.
- **Duration.** 30 s per cell (5 s warm-up per network), 3 repetitions; the standard deviations
  are in the tables. Long-running behaviour is covered by the Phase 5 soak, not here.

### Reproducing

```
# this branch: vl or vanilla
VL_BENCH_MODE=vl VL_BENCH_OUT=/tmp/r1-branch-vl.json ginkgo -v ./integration/vlbench
# upstream: a worktree at fa3476f84 with integration/vlbench and integration/chaincode/bank copied in
VL_BENCH_MODE=vanilla VL_BENCH_OUT=/tmp/r1-upstream.json ginkgo -v ./integration/vlbench
# capacity and batch timeout, as above, with
VL_BENCH_WORKLOADS="hot=4096,clients=256;hot=2,clients=256"   # or hot=...,clients=16 with VL_BENCH_BATCH=2s
scripts/vl_bench_analyze.py /tmp
```

### Follow-up (2026-10-30): concurrent broadcast and the sequencer's cost

Question: is the single sequencer a bottleneck? Changes since the first evaluation: the shard
lock on broadcasts is removed (`de30027bc`, correction C5), and the benchmark records the CPU time
of every node and can capture CPU profiles of both peers (`VL_BENCH_PROFILE`). Raw results,
including the profiles: `docs/virtual-ledger/results/2026-10-30/`. Configurations are this branch
with the Virtual Ledger off and on, interleaved, 3 repetitions. Off equals upstream (shown on
2026-10-29), so upstream was not re-run.

**Correctness:** 55 workload runs, 50 219 balances checked on both peers; all correct, totals
conserved, commit hashes equal. The integration suite passes 7 of 7 specs.

Main matrix:

| hot | clients | config | goodput (tps) | abort rate | op p50 (ms) | op p99 (ms) | tx p50 (ms) | endorse p50 (ms) | fairness |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 4096 | 1 | branch-vanilla | 1.9 ± 0.0 | 0.0 ± 0.0% | 516 ± 0 | 519 ± 1 | 516 ± 1 | 7.5 ± 0.3 | 1.0 ± 0.0 |
| 4096 | 1 | branch-vl | 1.9 ± 0.0 | 0.0 ± 0.0% | 517 ± 0 | 521 ± 4 | 516 ± 1 | 8.2 ± 0.1 | 1.0 ± 0.0 |
| 4096 | 64 | branch-vanilla | 112 ± 0 | 2.9 ± 0.1% | 554 ± 1 | 1113 ± 3 | 553 ± 1 | 36.6 ± 0.2 | 1.0 ± 0.0 |
| 4096 | 64 | branch-vl | 113 ± 0 | 2.9 ± 0.3% | 560 ± 0 | 579 ± 3 | 559 ± 0 | 43.1 ± 0.1 | 1.0 ± 0.0 |
| 128 | 64 | branch-vanilla | 55.8 ± 0.3 | 51.5 ± 0.3% | 558 ± 1 | 5315 ± 284 | 549 ± 1 | 33.7 ± 0.4 | 1.0 ± 0.0 |
| 128 | 64 | branch-vl | 113 ± 0 | 41.9 ± 0.1% | 560 ± 1 | 579 ± 3 | 533 ± 2 | 24.7 ± 1.2 | 1.0 ± 0.0 |
| 16 | 64 | branch-vanilla | 12.8 ± 0.2 | 89.2 ± 0.2% | 1085 ± 6 | 24679 ± 1367 | 539 ± 1 | 32.3 ± 0.5 | 0.7 ± 0.0 |
| 16 | 64 | branch-vl | 113 ± 0 | 75.1 ± 0.1% | 559 ± 1 | 579 ± 3 | 464 ± 1 | 4.7 ± 0.1 | 1.0 ± 0.0 |
| 2 | 4 | branch-vanilla | 1.9 ± 0.0 | 75.0 ± 0.0% | 516 ± 1 | 6372 ± 10136 | 516 ± 1 | 6.7 ± 0.0 | 0.4 ± 0.2 |
| 2 | 4 | branch-vl | 7.6 ± 0.0 | 59.5 ± 0.0% | 518 ± 0 | 524 ± 3 | 501 ± 1 | 9.0 ± 0.1 | 1.0 ± 0.0 |
| 2 | 16 | branch-vanilla | 1.9 ± 0.0 | 93.8 ± 0.0% | 521 ± 0 | 24480 ± 2272 | 521 ± 0 | 9.3 ± 0.2 | 0.3 ± 0.1 |
| 2 | 16 | branch-vl | 30.4 ± 0.0 | 80.7 ± 0.1% | 526 ± 0 | 532 ± 1 | 434 ± 1 | 7.7 ± 0.3 | 1.0 ± 0.0 |
| 2 | 64 | branch-vanilla | 1.8 ± 0.0 | 98.4 ± 0.0% | 548 ± 4 | 25449 ± 1179 | 539 ± 2 | 33.0 ± 0.5 | 0.2 ± 0.0 |
| 2 | 64 | branch-vl | 113 ± 0 | 90.5 ± 0.0% | 562 ± 1 | 588 ± 5 | 361 ± 1 | 3.8 ± 0.0 | 1.0 ± 0.0 |

Capacity:

| hot | clients | config | goodput (tps) | abort rate | op p50 (ms) | op p99 (ms) | tx p50 (ms) | endorse p50 (ms) | fairness |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 4096 | 256 | branch-vanilla | 2152 ± 27 | 23.2 ± 1.7% | 102 ± 1 | 345 ± 10 | 93.8 ± 0.5 | 32.8 ± 0.2 | 1.0 ± 0.0 |
| 4096 | 256 | branch-vl | 1950 ± 10 | 12.5 ± 2.3% | 125 ± 1 | 250 ± 10 | 120 ± 1 | 43.6 ± 0.5 | 1.0 ± 0.0 |
| 2 | 256 | branch-vanilla | 11.0 ± 0.1 | 99.5 ± 0.0% | 920 ± 240 | 5232 ± 309 | 89.8 ± 1.1 | 32.6 ± 0.3 | 0.4 ± 0.0 |
| 2 | 256 | branch-vl | 24.8 ± 0.1 | 99.4 ± 0.0% | 1625 ± 40 | 3647 ± 10 | 328 ± 6 | 36.8 ± 0.6 | 0.8 ± 0.0 |

**CPU per committed transaction** (milliseconds of CPU, mean of 3 runs):

| Workload | Configuration | Org1 peer (sequencer) | Org2 peer | Orderer | Cores busy (of 16) |
| --- | --- | --- | --- | --- | --- |
| 4096 hot, 256 clients | off | 2.41 | 2.41 | 0.74 | 13.5 |
| 4096 hot, 256 clients | on | 3.57 | 2.32 | 0.62 | 13.9 |
| 2 hot, 64 clients | off | 333 | 330 | 116 | 1.7 |
| 2 hot, 64 clients | on | 26.2 | 18.2 | 1.1 | 5.7 |

**Profile of the sequencer peer at capacity** (28 s; Org1's peer used 189.8 CPU-seconds, Org2's
127.1). The sequencer's handlers account for 46.8 of the 62.7-second difference: `Reserve` 20.7,
`CurrentIndex` 13.6, `Confirm` 12.4. Signature verification is 77.2 CPU-seconds on Org1's peer
against 43.5 on Org2's. Endorsement (34.5 against 34.6) and validation (28.6 against 28.7) are
identical. Per committed transaction the sequencer performs about four ECDSA verifications: the
client's proposal in `CurrentIndex` and again in `Reserve`, the endorser's signature, and the
client's envelope in `Confirm`.

**Answer:**

1. **The serialised broadcast was the bottleneck, and it is gone.** Capacity without contention
   rose from 0.54× to **0.91×** of vanilla: 1950 ± 10 against 2152 ± 27 tps. Median submit
   latency fell from 159 ms to about 10 ms.
2. **At capacity the host CPU is the limit in both modes** (13.5–13.9 of 16 cores busy). The
   remaining 9% gap matches the extra CPU per transaction: 6.5 ms in total against 5.6 ms, about
   17% more.
3. **The sequencer's work costs 0.86 ms of CPU per committed transaction**, about 1 170
   transactions per second per core. It is almost all signature verification, which runs in
   parallel across cores.
4. **The serial part costs about 1.2 µs per reservation** (`BenchmarkReserveCriticalSection`:
   admission check, append, resolution and horizon under the shard mutex), so it bounds a shard at
   roughly 800 000 reservations per second. That is far above anything measured.
5. **Under contention the Virtual Ledger uses much less CPU per committed transaction** than
   vanilla, which spends most of its CPU on endorsements that later fail.
6. **Still unmeasured:** a sequencer on its own host, more organisations (each endorsement adds a
   signature to verify at `Reserve`), and network latency. Each `CurrentIndex`, `Reserve` and
   `Confirm` round trip adds latency on a real network. Availability is a separate concern: one
   sequencer is a single point of failure for the speed-up, not for correctness.

**Reductions available** (the first two were built in Phase 6):

- Take the position from the Gateway's own replica instead of calling `CurrentIndex`. This saves
  about 29% of the sequencer's CPU (13.6 of 46.8 seconds) and one round trip per transaction.
- Verify the client's proposal once instead of in both `CurrentIndex` and `Reserve`.
- Accept the endorser's signature as proof that the client's proposal was verified. This is a
  trust decision: a malicious peer could then reserve on behalf of anyone, which costs liveness
  only.
- Run the sequencer on a peer that does not also endorse, or one per shard.

### Phase 6 evaluation (2026-10-30): elected leaders, failover

Configurations: this branch at `aff4b5a44` with the Virtual Ledger off (`branch-vanilla`), on with the fixed sequencer of Phase 3a
(`branch-vl`), and on with leaders elected among both peers (`branch-vl-leased`, two candidates).
Raw results: `docs/virtual-ledger/results/2026-10-30-phase6/`. All three configurations now
take the position from the local replica.

**Correctness:** 119 workload runs. 116 712 balances were checked on every surviving peer: all
correct, totals conserved, and commit hashes equal wherever they were compared (all runs except
the failover runs, which compare balances only).

**Main matrix** (3 repetitions; full table from `scripts/vl_bench_analyze.py`):

| hot | clients | branch-vanilla (tps) | branch-vl (tps) | branch-vl-leased (tps) | vl / vanilla | leased / vanilla |
| --- | --- | --- | --- | --- | --- | --- |
| 4096 | 1 | 1.9 ± 0.0 | 1.9 ± 0.0 | 1.9 ± 0.0 | 0.99× | 0.99× |
| 4096 | 64 | 112 ± 0 | 114 ± 1 | 114 ± 1 | 1.02× | 1.02× |
| 128 | 64 | 56.3 ± 0.3 | 114 ± 1 | 114 ± 1 | 2.03× | 2.02× |
| 16 | 64 | 12.5 ± 0.1 | 113 ± 0 | 114 ± 1 | 9.04× | 9.09× |
| 2 | 4 | 1.9 ± 0.0 | 7.7 ± 0.1 | 7.6 ± 0.1 | 3.98× | 3.95× |
| 2 | 16 | 1.9 ± 0.0 | 30.4 ± 0.0 | 30.4 ± 0.0 | 16.00× | 16.00× |
| 2 | 64 | 1.8 ± 0.0 | 113 ± 0 | 113 ± 0 | 61.30× | 61.30× |

**Capacity** (256 clients):

| hot | branch-vanilla (tps) | branch-vl (tps) | branch-vl-leased (tps) | vl / vanilla | leased / vanilla |
| --- | --- | --- | --- | --- | --- |
| 4096 | 2168 ± 41 | 2022 ± 35 | 2005 ± 16 | 0.93× | 0.92× |
| 2 | 11.2 ± 0.1 | 26.5 ± 0.5 | 26.1 ± 0.3 | 2.37× | 2.34× |

CPU per committed transaction at capacity (4096 hot): 2.38 and 2.41 ms on the two peers with the
Virtual Ledger off. With it on, the leader uses 3.26 ms (fixed sequencer on Org1) or 3.31 ms
(elected, which was Org2) and the other peer 2.30–2.33 ms. The leader's extra work fell from 1.25
ms to 0.93 ms per transaction (−26%) with the local position, close to the 29% predicted from the
profile.

**Failover** (four peers, three candidates, every client on the non-candidate's gateway; 16 hot
accounts, 32 clients, 60 s, a peer killed with SIGKILL at 20 s; 5 s lease; 3 repetitions):

| config | peer killed | new leader after | goodput before the kill | first 10 s after | after that | worst second after the kill |
| --- | --- | --- | --- | --- | --- | --- |
| branch-vanilla | Org1.peer0 | - | 11.6 ± 0.3 | 12.1 ± 0.7 | 11.6 ± 0.3 | 6.7 ± 1.2 |
| branch-vl-leased | the leader (Org2.peer0) | 5.5 ± 1.1 s | 57.6 ± 0.0 | 34.1 ± 5.3 | 58.7 ± 0.0 | 8.3 ± 3.2 |

Mean valid commits per second, leased, seconds 18–28:
`64 53 43 64 38 12 13 12 19 17 38 64`. Until a new leader leads, the shard runs at stock Fabric's
rate, then returns to full speed. There were no `SPECULATIVE_READ_CONFLICT` commits in these runs.
Over the whole minute, crash included, the elected configuration committed 4.6× as much as
vanilla (54.2 against 11.7 tps).

**Delay runs withdrawn.** This evaluation also delayed every packet to or from a peer or the orderer
in software (`tc netem` on the loopback device). That latency was simulated, so its results are
withdrawn, and so is the harness option that added it; real distance between organisations is
measured with each organisation's nodes on its own machine (section 16, experiments 18-20).

**Findings:**

1. **Election and routing cost nothing measurable.** The elected configuration is within noise
   of the fixed sequencer in every cell of the matrix and at capacity.
2. **A leader crash costs the speed-up for about one lease, and nothing else.** During the gap,
   the shard runs at stock Fabric's rate: the Gateway endorses without speculation while its
   replica has no leader. This needed the fix found by this benchmark (see "Phase 6 as
   implemented"); before it, goodput was zero for the gap.
3. **Not measured:**
   - shards on different leaders running in parallel: on one host the CPU is shared, so spreading
     shards cannot raise throughput here (placement itself is tested in `TestPreferenceSpreadsShards`);
   - more than two organisations.

**Reproducing:**

```
# matrix and capacity: VL_BENCH_MODE=vanilla | vl | vl-leased, as in the first evaluation
# failover
VL_BENCH_FAILOVER=1 VL_BENCH_MODE=vl-leased VL_BENCH_OUT=... ginkgo ./integration/vlbench
python3 scripts/vl_bench_analyze.py <dir>; python3 scripts/vl_failover_analyze.py <dir>
```

## 14. Hardening after the code review (2026-11-09)

A re-verification of the implementation found thirteen issues (`issues.md` at the workspace root,
VL-01 to VL-13). None could make honest peers commit inconsistent state; they concerned trust
boundaries, resources and liveness. Each was fixed with a regression test that fails on the code
before the fix; the record of every change and of the re-verification after it is `auditlog.md`
(append-only).

| Issue | Was | Now | Where |
| --- | --- | --- | --- |
| VL-01 | `Reserve` accepted one endorsement by any channel member, a client included | every endorsement must come from a peer (`PEER` role, needs NodeOUs) and together satisfy the chaincode's `_lifecycle` endorsement policy, evaluated as VSCC does; the Gateway sends all endorsements (`ReserveRequest.endorsements`) | `shardlog/verify.go`, `policy.go`; `peer/node/start.go` |
| VL-02 | any caller of the endorser could read the overlay by setting the hint metadata | hints are signed by the Gateway's peer over the proposal hash, epoch, index and submit intent (`vl-hint-signer-bin`, `vl-hint-signature-bin`); endorsers speculate only for a valid peer signature | `core/endorser/speculation.go`, `shardlog/hint.go`, `gateway/speculation.go` |
| VL-03 | replicas that disagreed made every endorsement fail | a payload mismatch with speculation is endorsed again without it | `gateway/endorse.go` |
| VL-04 | memory bounded by reservation count only | per reservation 1 MiB and 10 000 keys; per shard log 256 MiB retained | `shardlog/log.go`, `sequencer.go` |
| VL-05 | any peer of a candidate's MSP could speak as the candidate | `signCertFile` pins a candidate to its signing certificate | `shardlog/election.go`, `peer.go` |
| VL-06 | negative configuration values silently disabled bounds | every value must be positive; the peer refuses to start otherwise | `shardlog/peer.go`, `sequencer.go` |
| VL-07 | parent-before-child order best-effort on BFT | opt-in `bftParentOrdering: committed` holds a child until its parent commits (default unchanged) | `shardlog/confirm.go`; `gateway.PreservesOrder` |
| VL-08 | every reservation conflict went back to the client, which often re-endorsed at a stale position | the sequencer reports the conflicting position; the Gateway waits for its replica to reach it and endorses again, at most twice (`peer.shardLog.reserveConflictRetries`, default 2; 0 returns every conflict) | `shardlog/log.go`, `gateway.go`; `gateway/endorse.go` |
| VL-09 | the endorser's wait ignored request cancellation | the wait ends with the request | `core/endorser` |
| VL-10 | unbounded streams; signatures verified with no bound | at most 512 verifying requests at once (refused before any verification), oversized requests refused unverified, at most 1024 streams and 64 per identity | `shardlog/admission.go` |
| VL-11 | a transaction ID reused after the horizon was reserved again | the ledger's transaction index is checked at `Reserve` | `shardlog/sequencer.go`; `start.go` |
| VL-12 | a view could change when a horizon passed it | views pin what they can see until released; the endorser releases them | `core/ledger/speculative/overlay.go` |
| VL-13 | a replayed `PROPOSE` gave a restarted acceptor a phantom lease | acceptors choose a random boot and accept only proposals naming it | `shardlog/lease.go` |

Re-verification on 2026-11-09 found VL-14 (a replica registered its shard asynchronously, so an
early endorsement was refused; shards are now registered before replication starts). An
independent review on 2026-11-10 found seven more, VL-15 to VL-21, fixed the same way:

| Issue | Was | Now | Where |
| --- | --- | --- | --- |
| VL-15 | `KVRead.spec` was a typed message: a field 3 that does not decode made this build reject (or, in a private write set, panic on) a transaction that an upstream peer commits | `bytes spec = 3` holding a serialized `SpecRead` (identical on the wire), decoded only where speculative reads are in effect; one that does not decode is a `SPECULATIVE_READ_CONFLICT` | `fabric-protos-vl/.../kv_rwset.proto`, `rwsetutil`, `spec_validator.go`, `shardlog/verify.go` |
| VL-16 | a result simulated on committed state (taint fallback, or speculation off) was reserved; its readers all aborted | the Gateway reserves only a speculative result (marker or speculative read); the sequencer refuses the rest | `gateway/speculation.go`, `shardlog/verify.go`, `speculative.Speculated` |
| VL-17 | the reserved namespace was special even without the capability; a V1.x channel can make a `_vl` write valid | both the skip of `_vl` writes and the last-writer records follow the capability, in live commit and in recovery (read from the config block) | `validation/types.go`, `validator.go`, `kvledger/kv_ledger.go`, `txmgr` |
| VL-18 | a `Confirm` failure other than NotFound or Unavailable failed `Submit` | only Aborted (a dropped reservation) does; every other failure is broadcast as stock Fabric would | `shardlog/gateway.go` |
| VL-19 | releasing any view rescanned every resolved producer under the overlay's write lock | only the release of a view below the horizon collects | `core/ledger/speculative/overlay.go` |
| VL-20 | shard-log client connections had no keepalive options (10 s pings; peers enforce 60 s and close the stream) | the peer's own client keepalive (`peer.keepalive.client.*`) | `shardlog/peer.go` |
| VL-21 | the lease RPC verified signatures without a bound | a bound of its own, separate from the sequencer's | `shardlog/election.go` |

**New configuration** (`peer.shardLog`, documented in `sampleconfig/core.yaml`):
`maxReservationBytes`, `maxReservationKeys`, `maxRetainedBytes`, `bftParentOrdering`,
`maxConcurrentRequests`, `maxSubscriptions`, `maxSubscriptionsPerIdentity`,
`reserveConflictRetries`, and `candidates[].signCertFile`.

**Wire changes:** `ReserveRequest.endorsements` (6); `LeaseMessage.acceptor_boots` (7);
`LeaseResponse.boot` (4); two binary gRPC metadata keys for signed hints; a `Position` status
detail on an admission conflict. Peers of different builds in one deployment are not supported:
an endorser of this build refuses unsigned hints, and an acceptor refuses proposals that do not
name its boot.

**Not established here:** the integration suites (`integration/speculative`, `integration/vlbench`)
and SmartBFT ordering need Docker and were not run after these changes; the effect of VL-08 on
goodput under extreme contention is unmeasured.

## 15. Feature gating

The Virtual Ledger has two switches, and with either off the corresponding code paths are stock
Fabric's. A line-by-line audit against upstream `fa3476f84` (23 changed files, 24 new files, all new
ones in Virtual Ledger packages) classified every change; it found one leak, now fixed (below).

| Switch | Scope | Turns on | Off means |
| --- | --- | --- | --- |
| `peer.shardLog.enabled` / `CORE_PEER_SHARDLOG_ENABLED` | one peer | the shard log (sequencer, replicas, lease election), the endorser's speculation, the Gateway's speculative endorse and submit paths | `shardlog.Start` is not called; `Endorser.Speculation` is nil and hint metadata is not even read; the Gateway calls stock `endorse` directly, `submitReserved` returns at once, and the in-process endorser adapter passes requests through untouched |
| capability `VL_SPECULATIVE_READS` (with `V2_5`) | one channel | rules (a) and (b), the `_vl` marker in the validation dispatcher, last-writer records | validation is stock MVCC; a read carrying the new field is validated as a stock read |

**Why validation follows the channel, not the environment.** Every peer of a channel must
validate every block identically; a per-peer switch on validation would fork the ledger. A peer
with `CORE_PEER_SHARDLOG_ENABLED=false` on a channel with the capability still validates other
peers' speculative reads correctly; it just does not speculate itself. Its endorsements, however,
carry no `_vl` marker, so a Gateway that pins hints to it gets endorsements that do not match and
endorses the transaction again as stock Fabric (two endorsement rounds and a warning). Since VL-23
the Gateway then pauses speculation on that shard (1 s, doubling to 30 s on further fallbacks,
ended by a successful speculative endorsement), so only the first transaction of each pause pays
for two rounds. Every endorser of a shard's chaincode should still have the switch on, or the shard
runs as stock Fabric most of the time.

**Last-writer records follow the same flag.** Since VL-17 they are written only when the block's
capability flag is on (`validator.go`), and crash recovery passes the flag read from the latest
config block at or before each recovered block (`kv_ledger.go` `speculativeReadsAt`), so recovery
rebuilds the same records. That lookup is the one place where the off path does extra work: during
recovery it reads each block's config block even when the capability is off.

**The leak the audit found:** `ProcessProposal` parsed the hint metadata even with speculation off,
so a malformed `vl-shard-index` sent to a peer without the Virtual Ledger failed the proposal, where
stock Fabric ignores unknown metadata. Hints are now read only when speculation is enabled
(`TestHintsIgnoredWhenSpeculationIsOff`). The Gateway's adapter and its endorse loop were
behaviour-neutral when off but now skip the Virtual Ledger code explicitly.

**From the environment.** The peer binary reads `CORE_`-prefixed variables over `core.yaml`, so the
feature is switched per peer with `CORE_PEER_SHARDLOG_ENABLED`; the shard list, a map in
`core.yaml`, can be given as `CORE_PEER_SHARDLOG_SHARDS="mychannel=bank,token;other=cc"`
(`TestEnvironmentSwitchesTheFeature`).


## 16. Phase 7: Raft under the sequencer

The third leadership mode (`peer.shardLog.raft.enabled`, with `peer.shardLog.candidates`). The
candidates of a shard form a Raft group (etcd `raft/v3`, already vendored for the orderer) that
replicates the sequencer's **commands**; every member applies the committed commands, in Raft log
order, to its own copy of the shard log. The Raft leader is the shard's sequencer. The other two
modes are unchanged. This implements the plan of issues R-01 to R-17 (`issues.md`, section 3);
the table says where each issue went.

| Mode | What is agreed | What survives a leader crash |
| --- | --- | --- |
| Fixed sequencer | nothing | nothing |
| Elected leader (leases) | who leads | nothing in the log: a new epoch, replicas reset, in-flight chains abort |
| **Raft** | every change to the log | the log, its epoch, pending reservations and the outcome cursor |

**State machine (R-02, R-03, R-05, R-07).** The commands (`RaftCommand` in `shardlog.proto`) are
`Init{epoch, from_block}`, `Reserve{snapshot, tx, writes, reads, parents, creator_hash, prp_hash}`,
`Drop{tx_ids}`, `Resolve{block, outcomes}` and `Horizon{index}`. The admission check runs when a
`Reserve` is applied (`admitLocked`, shared with the other modes), against the log as it is then,
so every member decides alike; a refused reservation appends nothing, so shard-log indices count
accepted entries and never expose Raft indices. Applying reads no clock (except to start the
leader-local timers of a new reservation, which never reach the log), no ledger and no map order.
What only the leader can decide from its clock or ledger becomes a command: expiry (`expireRoots`
then `Drop`), the horizon (`horizonCandidate` then `Horizon`) and block outcomes (`Resolve`, read
from the leader's ledger). A `Reserve` carries the hash of the creator and of the proposal response
payload, so a new leader can check a `Confirm`; the entry subscribers receive is the unchanged
`Reserve{tx_id, writes}`. `Resolve` advances a replicated "next block" cursor, so a new leader reads
outcomes from where the log left off, including blocks committed while it was a follower; reading
a block twice changes nothing.

**Epoch (R-04).** The group's first leader proposes `Init` with a random epoch; only the first one
applies, and it is in the Raft log, so it survives every restart. It changes only if every member
loses its state. Replicas therefore never reset on a leader change.

**Durability (R-08), snapshots (R-09).** Option (a): an etcd write-ahead log and snapshot files per
shard under `peer.shardLog.raft.dataDir`, saved and synced before Raft may act on them, as the
orderer does (`raftstorage.go` follows `orderer/consensus/etcdraft/storage.go`; the peer still does
not import the orderer). Every `snapshotEntries` applied entries (default 10 000) a member stores
its whole applied log (`RaftState`: entries, carried reservations, reservation states, last writers,
horizon, cursor) and compacts Raft's log; a member far behind receives that snapshot. The replica
snapshot that subscribers receive is unchanged and separate.

**Transport and membership (R-10, R-11).** A `ShardRaft.Step` client stream per group and member.
It opens with a handshake signed by the sending peer, checked like a lease message (channel
member, peer role, the candidate's MSP and pinned certificate, a fresh timestamp) and bound to the
SHA-256 of the connection's TLS client certificate; every message on the stream must then be from
and to the members the handshake names. The handshake carries a cluster ID, the hash of the shard,
the candidate list with pinned certificates, and the log bounds the admission check depends on
(`maxLiveReservations`, `maxRetainedBytes`): members configured differently refuse each other, and
keep their data in different directories. Membership is static; changing the candidates makes a new
group, with a new epoch. Queues are bounded; a full queue drops the message, which Raft resends.

**Leadership (R-12, R-13, R-14, R-16).** One group per shard; `CheckQuorum` (a leader cut off from
a majority steps down and answers `Unavailable` at once) and `PreVote`; proposals are not forwarded.
Tick and election timeout are configurable (default 100 ms and 10 ticks). A new leader serves only
after it has applied the empty entry of its own term, so everything committed before is applied;
`Reserve` returns once its command is applied on the leader, and the Gateway still waits for its
local replica. While no leader is known, a member's subscriptions end, its replica reports itself
unsubscribed, and the Gateway endorses without speculation, as in the other modes. Raft elects at
random, so the rendezvous placement of the lease mode is not kept (no leadership transfer is done).

**Failover rules (R-06).** Confirmations, submissions and ordering-service acknowledgements are not
replicated. A new leader marks every pending reservation inherited and restarts its timers; a child
does not wait for an inherited parent's submission; the parent's client retries its `Confirm` at the
new leader (the router retries once on `Unavailable`), which submits it again if needed; a second
copy at the orderer is rejected as `DUPLICATE_TXID`.

**Followers serve reads (R-15).** A member's replica reads its own applied log, whoever leads; a
peer that is not a member subscribes to the leader as before, and a new leader's stream continues at
the same position.

**Trust (R-17).** Raft tolerates crashes, not malicious members. A malicious leader can still make
transactions abort, or degrade the shard to stock Fabric (VL-03), as in the other modes; it cannot
make the ledger inconsistent, since validity is decided at commit.

**Tests.** `raftstate_test.go`: 40 random command sequences applied on two logs at different clocks
give identical states and entries, and a log restored from a snapshot of the first half then given
the second ends identical (the phase 7a gate). `raft_test.go` (in-memory network): replication,
warm failover in the middle of a chain, a partitioned leader stepping down, no leader without a
majority, restart from disk keeping the epoch and never reusing an index, catch-up from a snapshot,
outcomes resolved across leaders, and a fault-injection run (5 members, random crashes, restarts
and partitions, snapshots every 25 entries; about 800 reservations granted per run) in which no two
members ever hold different entries at one position and no index is granted twice (the phase 7b
gate). `rafttransport_test.go`: the handshake checks with real MSP identities, and a group over real
gRPC streams. `raftsequencer_test.go`: three sequencers in Raft mode; the follower serves its log,
the new leader confirms a child before its inherited parent, checks a `Confirm` against the
replicated payload hash, and replicates expiry.

**Evaluation (phase 7d).** Full tables, graphs and tests: `results/experimentlist.pdf`, experiments 14-16 and 18-20 (17, which added a
simulated delay, is withdrawn).

| | One machine (14-16, logs in memory) | Two machines (18-20, real disks, no added delay) |
| --- | --- | --- |
| Steady state, 40% dependency | Raft 99.5-99.7% of the lease mode's throughput | Raft 41.8, lease 40.5, stock 12.8 tx/s (Raft vs lease not significant) |
| Contention, 2 hot accounts / 64 clients | Raft 32.6 vs lease 37.2 transfers/s (88%, significant) | Raft 11.8, lease 16.8, stock 1.3 (Raft vs lease not significant: Wi-Fi spread) |
| Leader failover: new leader serves after | Raft 0.9-1.7 s, lease 6.2-7.6 s | Raft 0.9-1.8 s, lease 4.7-7.0 s (significant) |

Decision: Raft is kept as a mode, not as a replacement. It shortens failover to about one election timeout and
removes the clock assumption, and is level with the lease in steady state; it costs throughput on a hot key's chain,
because every reservation waits for a majority. Every run of both campaigns passed
its balance, conservation and commit-hash checks.

**Two-machine harness.** `integration/vlbench/distributed_test.go` places any node on a second machine
(`VL_DIST_*`; see `DISTRIBUTED_TESTING.md`) and `scripts/vl_distributed_campaign.sh` runs experiments 18-20.

## 17. Four machines: every node on its own machine's address (2026-11-12)

**Harness.** `nwo.Network.Hosts` maps each node to its machine's address; the generated `core.yaml`,
`orderer.yaml`, `configtx.yaml` (anchor peers, orderer endpoints, consenters) and TLS certificates use it (unset,
everything stays on 127.0.0.1). `distributed_test.go` takes `VL_DIST_HOSTS` (any number of machines) and starts
each node there over SSH; nodes and clients connect directly, with no forwarded ports. A shared build server and
hard-linked binaries serve parallel runs; `VL_DIST_WAL_SEGMENT_MB` sets the orderers' etcd WAL segment size
(`FABRIC_ETCDRAFT_WAL_SEGMENT_MB`, `orderer/consensus/etcdraft/storage.go`); `waitConverged` makes every balance
check wait for every peer to reach the highest block. `scripts/vl_four_machine_campaign.py` runs the experiment
list in parallel lanes; `vl_four_machine_analyze.py`, `vl_compare_campaigns.py` and `vl_orderer_lag.py` analyse it.

**Results (campaign 2026-11-12-four-machine, 165 runs, 5 repetitions, all 730 points correct).** Org1 on vedan,
Org2 on varuna, a third orderer on ocs, clients on the laptop. The proposal's advantage matches the one- and
two-machine campaigns (3.2x stock Fabric at 40% dependency and 10 000 transactions; 9.7x and 22.6x goodput at 16
and 2 hot accounts; Raft takeover 1.3-1.6 s against the lease's 5.0-7.0 s); absolute throughput is mostly 2-14%
below one machine's. Details per experiment are in the proposal's experiment chapter and `docs/results.md`.

**Flaw.** The orderer on ocs, shared by 16 networks on 4 CPUs, fell behind (median 0.08 s, up to 7.6 s), and
peers that happened to fetch blocks from it committed late; that explains the fixed sequencer's erratic
repetitions, a lease failover that stayed slow and several outliers (issues EVAL-01 to EVAL-03). The campaign is
to be run again without ocs.

## 18. Towards the cloud evaluation (2026-12-14)

The harness now runs three organisations (`VL_ORGS=3`: Org3 endorses every transaction, hosts a gateway and its
peers are sequencer candidates; Fabric's three-organisation test network had to get Org3's node OUs, without which
no policy naming `Org3MSP.peer` can be met), open-loop load (Poisson arrivals at a fixed rate, the same for every
system, a cap on transfers in flight and dropped arrivals counted), and stock Fabric clients with exponential
backoff. The campaign driver reads its machines from a file, runs one network at a time in a seeded random order,
and `PRESET=icdcs` selects the plan in `ICDCS_PLAN.md`; `scripts/vl_cloud_prepare.sh` checks new machines. Checked
on one machine; not yet measured in a campaign. See `DISTRIBUTED_TESTING.md`.
