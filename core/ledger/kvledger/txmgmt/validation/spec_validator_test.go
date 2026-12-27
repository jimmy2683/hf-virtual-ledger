/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package validation

import (
	"testing"

	"github.com/hyperledger/fabric-protos-go-apiv2/ledger/rwset/kvrwset"
	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"github.com/hyperledger/fabric/core/ledger/internal/version"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/privacyenabledstate"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
	"github.com/hyperledger/fabric/core/ledger/speculative"
	"github.com/stretchr/testify/require"
)

// specTx describes one transaction of a test block
type specTx struct {
	id     string
	build  func(b *rwsetutil.RWSetBuilder)
	marker bool
}

type specTestEnv struct {
	t   *testing.T
	db  *privacyenabledstate.DB
	val *validator
}

func newSpecTestEnv(t *testing.T) *specTestEnv {
	return newSpecTestEnvFor(t, levelDBtestEnvName)
}

func newSpecTestEnvFor(t *testing.T, envName string) *specTestEnv {
	testDBEnv := testEnvs[envName]
	testDBEnv.Init(t)
	t.Cleanup(testDBEnv.Cleanup)
	db := testDBEnv.GetDBHandle("testdb")

	// block 1: ns1/acctA = 100, ns1/acctB = 7
	batch := privacyenabledstate.NewUpdateBatch()
	batch.PubUpdates.Put("ns1", "acctA", []byte("100"), version.NewHeight(1, 0))
	batch.PubUpdates.Put("ns1", "acctB", []byte("7"), version.NewHeight(1, 1))
	require.NoError(t, db.ApplyPrivacyAwareUpdates(batch, version.NewHeight(1, 1)))

	return &specTestEnv{t: t, db: db, val: &validator{db: db, hashFunc: testHashFunc}}
}

func (e *specTestEnv) hash(v string) []byte {
	h, err := testHashFunc([]byte(v))
	require.NoError(e.t, err)
	return h
}

func (e *specTestEnv) buildBlock(num uint64, speculativeReads bool, txs ...specTx) *block {
	blk := &block{num: num, speculativeReads: speculativeReads}
	for i, tx := range txs {
		b := rwsetutil.NewRWSetBuilder()
		tx.build(b)
		if tx.marker {
			b.AddToWriteSet(speculative.Namespace, speculative.MarkerKey, speculative.MarkerValue)
		}
		blk.txs = append(blk.txs, &transaction{
			id:             tx.id,
			indexInBlock:   i,
			validationCode: peer.TxValidationCode_VALID,
			rwset:          getTestPubSimulationRWSet(e.t, b)[0],
		})
	}
	return blk
}

// validate runs MVCC validation and returns the validation codes and the updates
func (e *specTestEnv) validate(blk *block) ([]peer.TxValidationCode, *publicAndHashUpdates) {
	updates, _, err := e.val.validateAndPrepareBatch(blk, true)
	require.NoError(e.t, err)
	var codes []peer.TxValidationCode
	for _, tx := range blk.txs {
		codes = append(codes, tx.validationCode)
	}
	return codes, updates
}

func (e *specTestEnv) commit(blk *block, updates *publicAndHashUpdates) {
	batch := &privacyenabledstate.UpdateBatch{
		PubUpdates:  updates.publicUpdates,
		HashUpdates: updates.hashUpdates,
		PvtUpdates:  privacyenabledstate.NewPvtUpdateBatch(),
	}
	require.NoError(e.t, e.db.ApplyPrivacyAwareUpdates(batch, version.NewHeight(blk.num, uint64(len(blk.txs)))))
}

func (e *specTestEnv) state(ns, key string) (string, *version.Height) {
	vv, err := e.db.GetState(ns, key)
	require.NoError(e.t, err)
	if vv == nil {
		return "", nil
	}
	return string(vv.Value), vv.Version
}

const (
	valid    = peer.TxValidationCode_VALID
	mvcc     = peer.TxValidationCode_MVCC_READ_CONFLICT
	specConf = peer.TxValidationCode_SPECULATIVE_READ_CONFLICT
)

// The running example of the design: T1 withdraws 10 from acctA, T2 reads T1's
// uncommitted write and withdraws 20, T3 reads T2's. All commit in one block.
func TestSpecReadRuleAChain(t *testing.T) {
	e := newSpecTestEnv(t)
	blk := e.buildBlock(2, true,
		specTx{id: "tx-a1", marker: true, build: func(b *rwsetutil.RWSetBuilder) {
			b.AddToReadSet("ns1", "acctA", version.NewHeight(1, 0))
			b.AddToWriteSet("ns1", "acctA", []byte("90"))
		}},
		specTx{id: "tx-b2", marker: true, build: func(b *rwsetutil.RWSetBuilder) {
			b.AddToSpecReadSet("ns1", "acctA", "tx-a1", e.hash("90"))
			b.AddToReadSet("ns1", "acctB", version.NewHeight(1, 1))
			b.AddToWriteSet("ns1", "acctA", []byte("70"))
		}},
		specTx{id: "tx-c3", marker: true, build: func(b *rwsetutil.RWSetBuilder) {
			b.AddToSpecReadSet("ns1", "acctA", "tx-b2", e.hash("70"))
			b.AddToWriteSet("ns1", "acctA", []byte("65"))
		}},
	)
	codes, updates := e.validate(blk)
	require.Equal(t, []peer.TxValidationCode{valid, valid, valid}, codes)

	e.commit(blk, updates)
	value, ver := e.state("ns1", "acctA")
	require.Equal(t, "65", value)
	require.Equal(t, version.NewHeight(2, 2), ver)

	// the last writer is recorded at the key's version
	writer, writerVer := e.state(speculative.Namespace, speculative.LastWriterKey("ns1", "acctA"))
	require.Equal(t, "tx-c3", writer)
	require.Equal(t, ver, writerVer)

	// the marker itself never reaches the state
	marker, _ := e.state(speculative.Namespace, speculative.MarkerKey)
	require.Empty(t, marker)
}

func TestSpecReadRuleANegative(t *testing.T) {
	producer := func(e *specTestEnv) specTx {
		return specTx{id: "tx-p", marker: true, build: func(b *rwsetutil.RWSetBuilder) {
			b.AddToReadSet("ns1", "acctA", version.NewHeight(1, 0))
			b.AddToWriteSet("ns1", "acctA", []byte("90"))
		}}
	}

	tests := []struct {
		name  string
		txs   func(e *specTestEnv) []specTx
		codes []peer.TxValidationCode
	}{
		{
			name: "wrong producer",
			txs: func(e *specTestEnv) []specTx {
				return []specTx{producer(e), {id: "tx-c", build: func(b *rwsetutil.RWSetBuilder) {
					b.AddToSpecReadSet("ns1", "acctA", "tx-other", e.hash("90"))
				}}}
			},
			codes: []peer.TxValidationCode{valid, specConf},
		},
		{
			name: "wrong value hash",
			txs: func(e *specTestEnv) []specTx {
				return []specTx{producer(e), {id: "tx-c", build: func(b *rwsetutil.RWSetBuilder) {
					b.AddToSpecReadSet("ns1", "acctA", "tx-p", e.hash("999"))
				}}}
			},
			codes: []peer.TxValidationCode{valid, specConf},
		},
		{
			name: "producer later in the block",
			txs: func(e *specTestEnv) []specTx {
				return []specTx{{id: "tx-c", build: func(b *rwsetutil.RWSetBuilder) {
					b.AddToSpecReadSet("ns1", "acctA", "tx-p", e.hash("90"))
				}}, producer(e)}
			},
			codes: []peer.TxValidationCode{specConf, valid},
		},
		{
			name: "producer invalid",
			txs: func(e *specTestEnv) []specTx {
				stale := specTx{id: "tx-p", marker: true, build: func(b *rwsetutil.RWSetBuilder) {
					b.AddToReadSet("ns1", "acctA", version.NewHeight(0, 9))
					b.AddToWriteSet("ns1", "acctA", []byte("90"))
				}}
				return []specTx{stale, {id: "tx-c", build: func(b *rwsetutil.RWSetBuilder) {
					b.AddToSpecReadSet("ns1", "acctA", "tx-p", e.hash("90"))
				}}}
			},
			codes: []peer.TxValidationCode{mvcc, specConf},
		},
		{
			name: "intervening writer",
			txs: func(e *specTestEnv) []specTx {
				blind := specTx{id: "tx-x", build: func(b *rwsetutil.RWSetBuilder) {
					b.AddToWriteSet("ns1", "acctA", []byte("5"))
				}}
				return []specTx{producer(e), blind, {id: "tx-c", build: func(b *rwsetutil.RWSetBuilder) {
					b.AddToSpecReadSet("ns1", "acctA", "tx-p", e.hash("90"))
				}}}
			},
			codes: []peer.TxValidationCode{valid, valid, specConf},
		},
		{
			name: "committed read of a key written earlier in the block is still rejected",
			txs: func(e *specTestEnv) []specTx {
				return []specTx{producer(e), {id: "tx-c", build: func(b *rwsetutil.RWSetBuilder) {
					b.AddToReadSet("ns1", "acctA", version.NewHeight(1, 0))
				}}}
			},
			codes: []peer.TxValidationCode{valid, mvcc},
		},
		{
			name: "read of a deletion in the block",
			txs: func(e *specTestEnv) []specTx {
				del := specTx{id: "tx-d", marker: true, build: func(b *rwsetutil.RWSetBuilder) {
					b.AddToWriteSet("ns1", "acctA", nil)
				}}
				return []specTx{del, {id: "tx-c", build: func(b *rwsetutil.RWSetBuilder) {
					b.AddToSpecReadSet("ns1", "acctA", "tx-d", e.hash(""))
				}}}
			},
			codes: []peer.TxValidationCode{valid, valid},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newSpecTestEnv(t)
			codes, _ := e.validate(e.buildBlock(2, true, tt.txs(e)...))
			require.Equal(t, tt.codes, codes)
		})
	}
}

func TestSpecReadMalformed(t *testing.T) {
	e := newSpecTestEnv(t)
	tests := map[string]*kvrwset.KVRead{
		"version and spec both set": {
			Key: "acctB", Version: &kvrwset.Version{BlockNum: 1, TxNum: 1},
			Spec: rwsetutil.NewSpecKVRead("acctB", "tx-p", e.hash("7")).GetSpec(),
		},
		"empty producer":         rwsetutil.NewSpecKVRead("acctB", "", e.hash("7")),
		"empty hash":             rwsetutil.NewSpecKVRead("acctB", "tx-p", nil),
		"invalid UTF-8 producer": {Key: "acctB", Spec: []byte{0x0a, 0x02, 0xff, 0xfe}},
		"truncated":              {Key: "acctB", Spec: []byte{0x0a, 0x05, 'a'}},
	}
	for name, read := range tests {
		t.Run(name, func(t *testing.T) {
			txRWSet := &rwsetutil.TxRwSet{NsRwSets: []*rwsetutil.NsRwSet{{
				NameSpace: "ns1",
				KvRwSet:   &kvrwset.KVRWSet{Reads: []*kvrwset.KVRead{read}},
			}}}
			blk := &block{num: 2, speculativeReads: true, txs: []*transaction{{id: "tx-c", rwset: txRWSet}}}
			codes, _ := e.validate(blk)
			require.Equal(t, []peer.TxValidationCode{specConf}, codes)
		})
	}
}

func TestSpecReadRuleB(t *testing.T) {
	setup := func(t *testing.T, laterWriterWithoutMarker bool) *specTestEnv {
		e := newSpecTestEnv(t)
		txs := []specTx{{id: "tx-p", marker: true, build: func(b *rwsetutil.RWSetBuilder) {
			b.AddToReadSet("ns1", "acctA", version.NewHeight(1, 0))
			b.AddToWriteSet("ns1", "acctA", []byte("90"))
			b.AddToWriteSet("ns1", "gone", []byte("x"))
		}}}
		if laterWriterWithoutMarker {
			txs = append(txs, specTx{id: "tx-q", build: func(b *rwsetutil.RWSetBuilder) {
				b.AddToWriteSet("ns1", "acctA", []byte("90"))
			}})
		}
		blk := e.buildBlock(2, true, txs...)
		_, updates := e.validate(blk)
		e.commit(blk, updates)
		return e
	}
	reader := func(e *specTestEnv, key, producer, value string) specTx {
		return specTx{id: "tx-c", build: func(b *rwsetutil.RWSetBuilder) {
			b.AddToSpecReadSet("ns1", key, producer, e.hash(value))
		}}
	}

	t.Run("producer committed in an earlier block", func(t *testing.T) {
		e := setup(t, false)
		codes, _ := e.validate(e.buildBlock(3, true, reader(e, "acctA", "tx-p", "90")))
		require.Equal(t, []peer.TxValidationCode{valid}, codes)
	})
	t.Run("wrong hash", func(t *testing.T) {
		e := setup(t, false)
		codes, _ := e.validate(e.buildBlock(3, true, reader(e, "acctA", "tx-p", "91")))
		require.Equal(t, []peer.TxValidationCode{specConf}, codes)
	})
	t.Run("not the recorded writer", func(t *testing.T) {
		e := setup(t, false)
		codes, _ := e.validate(e.buildBlock(3, true, reader(e, "acctA", "tx-other", "90")))
		require.Equal(t, []peer.TxValidationCode{specConf}, codes)
	})
	t.Run("later writer without marker, same value", func(t *testing.T) {
		e := setup(t, true)
		codes, _ := e.validate(e.buildBlock(3, true, reader(e, "acctA", "tx-p", "90")))
		require.Equal(t, []peer.TxValidationCode{specConf}, codes)
	})
	t.Run("no record for a writer without marker", func(t *testing.T) {
		e := setup(t, true)
		codes, _ := e.validate(e.buildBlock(3, true, reader(e, "acctA", "tx-q", "90")))
		require.Equal(t, []peer.TxValidationCode{specConf}, codes)
	})
	t.Run("deleted in an earlier block", func(t *testing.T) {
		e := setup(t, false)
		del := e.buildBlock(3, true, specTx{id: "tx-d", marker: true, build: func(b *rwsetutil.RWSetBuilder) {
			b.AddToWriteSet("ns1", "gone", nil)
		}})
		_, updates := e.validate(del)
		e.commit(del, updates)
		codes, _ := e.validate(e.buildBlock(4, true, reader(e, "gone", "tx-d", "")))
		require.Equal(t, []peer.TxValidationCode{specConf}, codes)
	})
	t.Run("never-written key", func(t *testing.T) {
		e := setup(t, false)
		codes, _ := e.validate(e.buildBlock(3, true, reader(e, "nokey", "tx-p", "")))
		require.Equal(t, []peer.TxValidationCode{specConf}, codes)
	})
}

// With the capability off, a read carrying the spec field must be validated exactly
// as a peer without this change validates it: as a plain read with no version.
func TestSpecReadCapabilityOffMatchesUpstream(t *testing.T) {
	builds := map[string]func(e *specTestEnv) func(b *rwsetutil.RWSetBuilder){
		"existing key": func(e *specTestEnv) func(b *rwsetutil.RWSetBuilder) {
			return func(b *rwsetutil.RWSetBuilder) { b.AddToSpecReadSet("ns1", "acctA", "tx-p", e.hash("100")) }
		},
		"absent key": func(e *specTestEnv) func(b *rwsetutil.RWSetBuilder) {
			return func(b *rwsetutil.RWSetBuilder) { b.AddToSpecReadSet("ns1", "nokey", "tx-p", e.hash("")) }
		},
	}
	for name, build := range builds {
		t.Run(name, func(t *testing.T) {
			e := newSpecTestEnv(t)
			withSpec := e.buildBlock(2, false, specTx{id: "tx-c", build: build(e)})
			codes, _ := e.validate(withSpec)

			// the same transaction as an upstream peer sees it: field 3 ignored
			stripped := e.buildBlock(2, false, specTx{id: "tx-c", build: build(e)})
			for _, ns := range stripped.txs[0].rwset.NsRwSets {
				for _, r := range ns.KvRwSet.GetReads() {
					r.Spec = nil
				}
			}
			upstreamCodes, _ := e.validate(stripped)
			require.Equal(t, upstreamCodes, codes)
		})
	}

	// concretely: existing key -> conflict, absent key -> valid
	e := newSpecTestEnv(t)
	codes, _ := e.validate(e.buildBlock(2, false, specTx{id: "tx-c", build: builds["existing key"](e)}))
	require.Equal(t, []peer.TxValidationCode{mvcc}, codes)
	codes, _ = e.validate(e.buildBlock(2, false, specTx{id: "tx-c", build: builds["absent key"](e)}))
	require.Equal(t, []peer.TxValidationCode{valid}, codes)
}

// Recovery (CommitLostBlock) re-applies a block's valid transactions without MVCC
// validation, with the capability flag of the config block in effect. It must
// produce the same updates, including the last-writer records, as the live commit
// did.
func TestSpecReadLiveCommitMatchesRecovery(t *testing.T) {
	e := newSpecTestEnv(t)
	txs := []specTx{
		{id: "tx-a1", marker: true, build: func(b *rwsetutil.RWSetBuilder) {
			b.AddToReadSet("ns1", "acctA", version.NewHeight(1, 0))
			b.AddToWriteSet("ns1", "acctA", []byte("90"))
		}},
		{id: "tx-bad", marker: true, build: func(b *rwsetutil.RWSetBuilder) {
			b.AddToSpecReadSet("ns1", "acctA", "tx-nobody", e.hash("90"))
			b.AddToWriteSet("ns1", "acctB", []byte("0"))
		}},
		{id: "tx-b2", marker: true, build: func(b *rwsetutil.RWSetBuilder) {
			b.AddToSpecReadSet("ns1", "acctA", "tx-a1", e.hash("90"))
			b.AddToWriteSet("ns1", "acctA", []byte("70"))
			b.AddToMetadataWriteSet("ns1", "acctB", map[string][]byte{"k": []byte("v")})
		}},
		{id: "tx-plain", build: func(b *rwsetutil.RWSetBuilder) {
			b.AddToWriteSet("ns1", "other", []byte("1"))
		}},
	}
	live := e.buildBlock(2, true, txs...)
	codes, liveUpdates := e.validate(live)
	require.Equal(t, []peer.TxValidationCode{valid, specConf, valid, valid}, codes)

	// recovery sees only the transactions flagged valid in the stored block, and
	// the capability from the channel configuration, as the live commit did
	recovery := e.buildBlock(2, true, txs...)
	var validTxs []*transaction
	for i, tx := range recovery.txs {
		if codes[i] == valid {
			validTxs = append(validTxs, tx)
		}
	}
	recovery.txs = validTxs
	recoveryUpdates, _, err := e.val.validateAndPrepareBatch(recovery, false)
	require.NoError(t, err)

	require.Equal(t, liveUpdates.publicUpdates.Updates, recoveryUpdates.publicUpdates.Updates)

	writer := liveUpdates.publicUpdates.Get(speculative.Namespace, speculative.LastWriterKey("ns1", "acctA"))
	require.Equal(t, "tx-b2", string(writer.Value))
	require.Equal(t, version.NewHeight(2, 2), writer.Version)
	// metadata-only writes are recorded too, plain transactions are not
	require.NotNil(t, liveUpdates.publicUpdates.Get(speculative.Namespace, speculative.LastWriterKey("ns1", "acctB")))
	require.Nil(t, liveUpdates.publicUpdates.Get(speculative.Namespace, speculative.LastWriterKey("ns1", "other")))
	require.Nil(t, liveUpdates.publicUpdates.Get(speculative.Namespace, speculative.MarkerKey))
}

// A transaction's own writes to the reserved namespace never reach the state,
// whatever their content; only the ledger writes last-writer records.
func TestReservedNamespaceWritesNeverApplied(t *testing.T) {
	e := newSpecTestEnv(t)
	txRWSet := &rwsetutil.TxRwSet{NsRwSets: []*rwsetutil.NsRwSet{{
		NameSpace: speculative.Namespace,
		KvRwSet: &kvrwset.KVRWSet{Writes: []*kvrwset.KVWrite{
			{Key: speculative.LastWriterKey("ns1", "acctA"), Value: []byte("forged")},
		}},
	}}}
	blk := &block{num: 2, speculativeReads: true, txs: []*transaction{{id: "tx-f", rwset: txRWSet}}}
	codes, updates := e.validate(blk)
	require.Equal(t, []peer.TxValidationCode{valid}, codes)
	require.Nil(t, updates.publicUpdates.Get(speculative.Namespace, speculative.LastWriterKey("ns1", "acctA")))
	require.Empty(t, updates.publicUpdates.GetUpdatedNamespaces())
}

// CouchDB reserves document IDs starting with an underscore and maps each namespace to
// its own database; the reserved namespace and the last-writer keys must work there too.
func TestSpecReadOnCouchDB(t *testing.T) {
	e := newSpecTestEnvFor(t, couchDBtestEnvName)

	blk := e.buildBlock(2, true,
		specTx{id: "tx-a1", marker: true, build: func(b *rwsetutil.RWSetBuilder) {
			b.AddToReadSet("ns1", "acctA", version.NewHeight(1, 0))
			b.AddToWriteSet("ns1", "acctA", []byte("90"))
		}},
		specTx{id: "tx-b2", marker: true, build: func(b *rwsetutil.RWSetBuilder) {
			b.AddToSpecReadSet("ns1", "acctA", "tx-a1", e.hash("90"))
			b.AddToWriteSet("ns1", "acctA", []byte("70"))
			b.AddToWriteSet("ns1", "a/b", []byte("slash"))
		}},
	)
	codes, updates := e.validate(blk)
	require.Equal(t, []peer.TxValidationCode{valid, valid}, codes)
	e.commit(blk, updates)

	writer, writerVer := e.state(speculative.Namespace, speculative.LastWriterKey("ns1", "acctA"))
	require.Equal(t, "tx-b2", writer)
	_, keyVer := e.state("ns1", "acctA")
	require.Equal(t, keyVer, writerVer)
	slashWriter, _ := e.state(speculative.Namespace, speculative.LastWriterKey("ns1", "a/b"))
	require.Equal(t, "tx-b2", slashWriter)

	// rule (b) against CouchDB, including the bulk preload of read versions
	codes, _ = e.validate(e.buildBlock(3, true,
		specTx{id: "tx-c3", build: func(b *rwsetutil.RWSetBuilder) {
			b.AddToSpecReadSet("ns1", "acctA", "tx-b2", e.hash("70"))
		}},
		specTx{id: "tx-c4", build: func(b *rwsetutil.RWSetBuilder) {
			b.AddToSpecReadSet("ns1", "acctA", "tx-a1", e.hash("90"))
		}},
	))
	require.Equal(t, []peer.TxValidationCode{valid, specConf}, codes)
}

// Without the speculative-reads capability the reserved namespace is an ordinary
// one, as on an upstream peer: a valid transaction's writes to it are applied and
// no last-writer record is written. Only a V1.x channel can make such a
// transaction valid (a system chaincode's writes to other namespaces are checked
// against no policy of theirs); live commit and recovery agree.
func TestReservedNamespaceIsOrdinaryWithoutTheCapability(t *testing.T) {
	e := newSpecTestEnv(t)
	tx := specTx{id: "tx-legacy", marker: true, build: func(b *rwsetutil.RWSetBuilder) {
		b.AddToWriteSet("ns1", "acctA", []byte("90"))
	}}
	live := e.buildBlock(2, false, tx)
	codes, liveUpdates := e.validate(live)
	require.Equal(t, []peer.TxValidationCode{valid}, codes)
	require.Equal(t, speculative.MarkerValue, liveUpdates.publicUpdates.Get(speculative.Namespace, speculative.MarkerKey).Value,
		"the transaction's own write to the namespace is applied")
	require.Nil(t, liveUpdates.publicUpdates.Get(speculative.Namespace, speculative.LastWriterKey("ns1", "acctA")),
		"no last-writer record")

	recovery := e.buildBlock(2, false, tx)
	recoveryUpdates, _, err := e.val.validateAndPrepareBatch(recovery, false)
	require.NoError(t, err)
	require.Equal(t, liveUpdates.publicUpdates.Updates, recoveryUpdates.publicUpdates.Updates)
}
