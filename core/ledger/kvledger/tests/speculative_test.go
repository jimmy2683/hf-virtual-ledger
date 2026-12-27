/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package tests

import (
	"crypto/sha256"
	"strconv"
	"testing"

	"github.com/hyperledger/fabric-protos-go-apiv2/common"
	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"github.com/hyperledger/fabric/core/ledger"
	"github.com/hyperledger/fabric/core/ledger/internal/version"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
	"github.com/hyperledger/fabric/core/ledger/speculative"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func specValueHash(v string) []byte {
	h := sha256.Sum256([]byte(v))
	return h[:]
}

// handCraftedSpecTx builds a transaction directly from a read-write set, so that it
// can carry speculative reads, which the ledger's own simulator never produces
func handCraftedSpecTx(t *testing.T, txid string, marker bool, build func(b *rwsetutil.RWSetBuilder)) *txAndPvtdata {
	b := rwsetutil.NewRWSetBuilder()
	build(b)
	if marker {
		b.AddToWriteSet(speculative.Namespace, speculative.MarkerKey, speculative.MarkerValue)
	}
	sim, err := b.GetTxSimulationResults()
	require.NoError(t, err)
	pubBytes, err := sim.GetPubSimulationBytes()
	require.NoError(t, err)
	env, err := constructTransaction(txid, pubBytes)
	require.NoError(t, err)
	return &txAndPvtdata{Txid: txid, Envelope: env}
}

// createLedgerWithCapabilities creates a ledger whose genesis configuration has
// the given application capabilities, so that the ledger's recovery, which reads
// the capability from the configuration, sees what the committer saw
func createLedgerWithCapabilities(t *testing.T, env *env, id string, caps ...string) *testLedger {
	genesisBlk, err := constructTestGenesisBlock(id)
	require.NoError(t, err)
	envelope, err := protoutil.ExtractEnvelope(genesisBlk, 0)
	require.NoError(t, err)
	payload, err := protoutil.UnmarshalPayload(envelope.GetPayload())
	require.NoError(t, err)
	configEnv := &common.ConfigEnvelope{}
	require.NoError(t, proto.Unmarshal(payload.GetData(), configEnv))
	capabilities := map[string]*common.Capability{}
	for _, c := range caps {
		capabilities[c] = &common.Capability{}
	}
	app := configEnv.GetConfig().GetChannelGroup().GetGroups()["Application"]
	require.NotNil(t, app)
	app.Values["Capabilities"] = &common.ConfigValue{Value: protoutil.MarshalOrPanic(&common.Capabilities{Capabilities: capabilities}), ModPolicy: "Admins"}
	payload.Data = protoutil.MarshalOrPanic(configEnv)
	envelope.Payload = protoutil.MarshalOrPanic(payload)
	genesisBlk.Data.Data[0] = protoutil.MarshalOrPanic(envelope)
	genesisBlk.Header.DataHash = protoutil.ComputeBlockDataHash(genesisBlk.Data)

	lgr, err := env.ledgerMgr.CreateLedger(id, genesisBlk)
	require.NoError(t, err)
	return &testLedger{
		client:    newClient(lgr, id, t),
		committer: newCommitter(lgr, t),
		verifier:  newVerifier(lgr, t),
		lgrid:     id,
		lgr:       lgr,
		config:    env.initializer.Config,
		t:         t,
	}
}

func commitWithOptions(t *testing.T, l *testLedger, opts *ledger.CommitOptions, txs ...*txAndPvtdata) {
	blk := l.blkgen.nextBlockAndPvtdata(txs, make(ledger.TxMissingPvtData))
	require.NoError(t, l.lgr.CommitLegacy(blk, opts))
}

func TestSpeculativeReadsEndToEnd(t *testing.T) {
	env := newEnv(t)
	defer env.cleanup()
	env.initLedgerMgmt()

	run := func(ledgerID string, speculativeReads bool) *testLedger {
		// the committer passes the option the channel's configuration gives
		var l *testLedger
		if speculativeReads {
			l = createLedgerWithCapabilities(t, env, ledgerID, "V2_5", "VL_SPECULATIVE_READS")
		} else {
			l = env.createTestLedgerFromGenesisBlk(ledgerID)
		}
		opts := &ledger.CommitOptions{SpeculativeReads: speculativeReads}

		// block 1: acctA = 100 at (1, 0)
		l.simulateDataTx(ledgerID+"-init", func(s *simulator) { s.setState("cc1", "acctA", "100") })
		l.cutBlockAndCommitLegacy()

		// block 2: a chain of two withdrawals in one block, and a forged speculative read
		commitWithOptions(t, l, opts,
			handCraftedSpecTx(t, ledgerID+"-a1", true, func(b *rwsetutil.RWSetBuilder) {
				b.AddToReadSet("cc1", "acctA", version.NewHeight(1, 0))
				b.AddToWriteSet("cc1", "acctA", []byte("90"))
			}),
			handCraftedSpecTx(t, ledgerID+"-b2", true, func(b *rwsetutil.RWSetBuilder) {
				b.AddToSpecReadSet("cc1", "acctA", ledgerID+"-a1", specValueHash("90"))
				b.AddToWriteSet("cc1", "acctA", []byte("70"))
			}),
			handCraftedSpecTx(t, ledgerID+"-bad", true, func(b *rwsetutil.RWSetBuilder) {
				b.AddToSpecReadSet("cc1", "acctA", ledgerID+"-nobody", specValueHash("70"))
				b.AddToWriteSet("cc1", "acctB", []byte("1"))
			}),
		)
		// block 3: a read of a producer committed in block 2 (rule b)
		commitWithOptions(t, l, opts,
			handCraftedSpecTx(t, ledgerID+"-c3", true, func(b *rwsetutil.RWSetBuilder) {
				b.AddToSpecReadSet("cc1", "acctA", ledgerID+"-b2", specValueHash("70"))
				b.AddToWriteSet("cc1", "acctA", []byte("65"))
			}),
		)
		return l
	}

	var specOn *testLedger
	t.Run("capability on", func(t *testing.T) {
		l := run("spec-on", true)
		specOn = l
		l.verifyTxValidationCode("spec-on-a1", peer.TxValidationCode_VALID)
		l.verifyTxValidationCode("spec-on-b2", peer.TxValidationCode_VALID)
		l.verifyTxValidationCode("spec-on-bad", peer.TxValidationCode_SPECULATIVE_READ_CONFLICT)
		l.verifyTxValidationCode("spec-on-c3", peer.TxValidationCode_VALID)
		l.verifyPubState("cc1", "acctA", "65")
		l.verifyPubState("cc1", "acctB", "")
		l.verifyPubState(speculative.Namespace, speculative.LastWriterKey("cc1", "acctA"), "spec-on-c3")
		l.verifyPubState(speculative.Namespace, speculative.MarkerKey, "")
	})

	t.Run("capability off behaves like a peer without speculative reads", func(t *testing.T) {
		l := run("spec-off", false)
		l.verifyTxValidationCode("spec-off-a1", peer.TxValidationCode_VALID)
		// a speculative read is a read with no version, i.e. of an absent key
		l.verifyTxValidationCode("spec-off-b2", peer.TxValidationCode_MVCC_READ_CONFLICT)
		l.verifyTxValidationCode("spec-off-bad", peer.TxValidationCode_MVCC_READ_CONFLICT)
		l.verifyTxValidationCode("spec-off-c3", peer.TxValidationCode_MVCC_READ_CONFLICT)
		l.verifyPubState("cc1", "acctA", "90")
	})

	t.Run("state rebuilt from blocks matches", func(t *testing.T) {
		require.NotNil(t, specOn)
		commitHash := specOn.currentCommitHash()
		env.closeAllLedgersAndRemoveDirContents(rebuildableStatedb)
		l := env.openTestLedger("spec-on")
		l.verifyPubState("cc1", "acctA", "65")
		l.verifyPubState(speculative.Namespace, speculative.LastWriterKey("cc1", "acctA"), "spec-on-c3")
		l.verifyPubState(speculative.Namespace, speculative.MarkerKey, "")
		require.Equal(t, commitHash, l.currentCommitHash())

		// rule (b) still works against the rebuilt state
		commitWithOptions(t, l, &ledger.CommitOptions{SpeculativeReads: true},
			handCraftedSpecTx(t, "spec-on-d4", false, func(b *rwsetutil.RWSetBuilder) {
				b.AddToSpecReadSet("cc1", "acctA", "spec-on-c3", specValueHash("65"))
			}),
		)
		l.verifyTxValidationCode("spec-on-d4", peer.TxValidationCode_VALID)
	})
}

// simulateSpeculatively runs simulationLogic on the ledger's own simulator wrapped
// with the speculative simulator for namespace cc1 at view
func simulateSpeculatively(t *testing.T, l *testLedger, txid string, view speculative.View, simulationLogic func(sim ledger.TxSimulator)) (*txAndPvtdata, []byte) {
	inner, err := l.lgr.NewTxSimulator(txid)
	require.NoError(t, err)
	sim := speculative.NewSimulator(inner, "cc1", view, func(b []byte) ([]byte, error) { return specValueHash(string(b)), nil })
	simulationLogic(sim)
	sim.Done()
	res, err := sim.GetTxSimulationResults()
	require.NoError(t, err)
	pubBytes, err := res.GetPubSimulationBytes()
	require.NoError(t, err)
	env, err := constructTransaction(txid, pubBytes)
	require.NoError(t, err)
	return &txAndPvtdata{Txid: txid, Envelope: env}, pubBytes
}

// reserveFromResults applies a simulated transaction's public writes to the overlay
func reserveFromResults(t *testing.T, o *speculative.Overlay, index uint64, txid string, pubBytes []byte) {
	txRWSet := &rwsetutil.TxRwSet{}
	require.NoError(t, txRWSet.FromProtoBytes(pubBytes))
	var writes []speculative.Write
	for _, ns := range txRWSet.NsRwSets {
		if !speculative.RecordsLastWriter(ns.NameSpace) {
			continue
		}
		for _, w := range ns.KvRwSet.GetWrites() {
			writes = append(writes, speculative.Write{Namespace: ns.NameSpace, Key: w.GetKey(), Value: w.GetValue(), IsDelete: w.GetIsDelete()})
		}
	}
	require.NoError(t, o.ApplyReserve(index, txid, writes))
}

// Phase 2 gate: transactions simulated by the speculative simulator over the
// ledger's own simulator commit through the Phase 1 rules
func TestSpeculativeSimulatorCommits(t *testing.T) {
	env := newEnv(t)
	defer env.cleanup()
	env.initLedgerMgmt()
	l := env.createTestLedgerFromGenesisBlk("spec-sim")

	l.simulateDataTx("init", func(s *simulator) { s.setState("cc1", "acctA", "100") })
	l.cutBlockAndCommitLegacy()

	withdraw := func(amount int) func(sim ledger.TxSimulator) {
		return func(sim ledger.TxSimulator) {
			v, err := sim.GetState("cc1", "acctA")
			require.NoError(t, err)
			balance, err := strconv.Atoi(string(v))
			require.NoError(t, err)
			require.NoError(t, sim.SetState("cc1", "acctA", []byte(strconv.Itoa(balance-amount))))
		}
	}

	o := speculative.NewOverlay()
	view := func(index uint64) speculative.View {
		v, err := o.ViewAt(index)
		require.NoError(t, err)
		return v
	}

	tx1, pub1 := simulateSpeculatively(t, l, "tx-1", view(0), withdraw(10))
	reserveFromResults(t, o, 1, "tx-1", pub1)
	tx2, pub2 := simulateSpeculatively(t, l, "tx-2", view(1), withdraw(20))
	reserveFromResults(t, o, 2, "tx-2", pub2)
	tx3, pub3 := simulateSpeculatively(t, l, "tx-3", view(2), withdraw(5))

	// a second endorser at the same index produces the same read-write set
	_, pub2again := simulateSpeculatively(t, l, "tx-2", view(1), withdraw(20))
	require.Equal(t, pub2, pub2again)

	commitWithOptions(t, l, &ledger.CommitOptions{SpeculativeReads: true}, tx1, tx2, tx3)
	l.verifyTxValidationCode("tx-1", peer.TxValidationCode_VALID)
	l.verifyTxValidationCode("tx-2", peer.TxValidationCode_VALID)
	l.verifyTxValidationCode("tx-3", peer.TxValidationCode_VALID)
	l.verifyPubState("cc1", "acctA", "65")
	l.verifyPubState(speculative.Namespace, speculative.LastWriterKey("cc1", "acctA"), "tx-3")
	require.NotEmpty(t, pub3)

	// without the overlay, the same three transactions conflict as in stock Fabric
	tx4, _ := simulateSpeculatively(t, l, "tx-4", view(0), withdraw(1))
	tx5, _ := simulateSpeculatively(t, l, "tx-5", view(0), withdraw(1))
	commitWithOptions(t, l, &ledger.CommitOptions{SpeculativeReads: true}, tx4, tx5)
	l.verifyTxValidationCode("tx-4", peer.TxValidationCode_VALID)
	l.verifyTxValidationCode("tx-5", peer.TxValidationCode_MVCC_READ_CONFLICT)
}
