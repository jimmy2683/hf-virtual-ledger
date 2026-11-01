/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"context"
	"sync"
	"testing"
	"time"

	cb "github.com/hyperledger/fabric-protos-go-apiv2/common"
	pb "github.com/hyperledger/fabric-protos-go-apiv2/peer"
	commonledger "github.com/hyperledger/fabric/common/ledger"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/hyperledger/fabric/internal/pkg/txflags"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
)

// stubLedgers serves the stub ledgers of the channels that were joined
type stubLedgers struct {
	mu      sync.Mutex
	ledgers map[string]*stubBlockLedger
}

func (s *stubLedgers) join(channel string, l *stubBlockLedger) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ledgers == nil {
		s.ledgers = map[string]*stubBlockLedger{}
	}
	s.ledgers[channel] = l
}

func (s *stubLedgers) Ledger(channel string) (BlockLedger, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	l, ok := s.ledgers[channel]
	if !ok {
		return nil, errors.Errorf("channel %s not found", channel)
	}
	return l, nil
}

// stubBlockLedger holds committed blocks; its iterators block for the next one
type stubBlockLedger struct {
	mu        sync.Mutex
	height    uint64
	blocks    map[uint64]*cb.Block
	grown     chan struct{}
	iterators int    // iterators opened
	keep      uint64 // blocks kept behind the tip; zero keeps all
}

func newStubBlockLedger(height uint64) *stubBlockLedger {
	return &stubBlockLedger{height: height, blocks: map[uint64]*cb.Block{}, grown: make(chan struct{})}
}

// commit appends block at the current height and returns its number
func (l *stubBlockLedger) commit(block *cb.Block) uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	block.Header = &cb.BlockHeader{Number: l.height}
	l.blocks[l.height] = block
	if l.keep > 0 && l.height >= l.keep {
		delete(l.blocks, l.height-l.keep)
	}
	l.height++
	close(l.grown)
	l.grown = make(chan struct{})
	return block.GetHeader().GetNumber()
}

func (l *stubBlockLedger) setHeight(h uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.height = h
}

func (l *stubBlockLedger) GetBlockchainInfo() (*cb.BlockchainInfo, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return &cb.BlockchainInfo{Height: l.height}, nil
}

func (l *stubBlockLedger) GetBlocksIterator(start uint64) (commonledger.ResultsIterator, error) {
	l.mu.Lock()
	l.iterators++
	l.mu.Unlock()
	return &stubBlocksItr{ledger: l, next: start, closed: make(chan struct{})}, nil
}

type stubBlocksItr struct {
	ledger *stubBlockLedger
	next   uint64
	once   sync.Once
	closed chan struct{}
}

func (it *stubBlocksItr) Next() (commonledger.QueryResult, error) {
	for {
		it.ledger.mu.Lock()
		block, grown, height := it.ledger.blocks[it.next], it.ledger.grown, it.ledger.height
		it.ledger.mu.Unlock()
		if block != nil {
			it.next++
			return block, nil
		}
		if it.next < height {
			return nil, errors.Errorf("block %d was pruned", it.next)
		}
		select {
		case <-grown:
		case <-it.closed:
			return nil, nil
		}
	}
}

func (it *stubBlocksItr) Close() { it.once.Do(func() { close(it.closed) }) }

type blockTx struct {
	txID string
	code pb.TxValidationCode
	typ  cb.HeaderType
}

func endorserTx(txID string, code pb.TxValidationCode) blockTx {
	return blockTx{txID: txID, code: code, typ: cb.HeaderType_ENDORSER_TRANSACTION}
}

// testBlock returns a block of txs with their validation codes
func testBlock(txs ...blockTx) *cb.Block {
	flags := txflags.New(len(txs))
	var data [][]byte
	for i, tx := range txs {
		chdr := &cb.ChannelHeader{Type: int32(tx.typ), TxId: tx.txID, ChannelId: testChannel}
		payload := &cb.Payload{Header: &cb.Header{ChannelHeader: protoutil.MarshalOrPanic(chdr)}}
		data = append(data, protoutil.MarshalOrPanic(&cb.Envelope{Payload: protoutil.MarshalOrPanic(payload)}))
		flags.SetFlag(i, tx.code)
	}
	metadata := make([][]byte, len(cb.BlockMetadataIndex_name))
	metadata[cb.BlockMetadataIndex_TRANSACTIONS_FILTER] = flags
	return &cb.Block{Header: &cb.BlockHeader{}, Data: &cb.BlockData{Data: data}, Metadata: &cb.BlockMetadata{Metadata: metadata}}
}

func (f *sequencerFixture) log() *shardLog {
	return f.seq.slots[shardKey{testChannel, testShard}].log
}

// entries returns every entry of the test shard's log
func (f *sequencerFixture) entries() []*shardlogpb.LogEntry {
	entries, _ := f.log().entriesFrom(1)
	return entries
}

func (f *sequencerFixture) last() *shardlogpb.LogEntry {
	entries := f.entries()
	return entries[len(entries)-1]
}

func writeKey(key string) func(*rwsetutil.RWSetBuilder) {
	return func(b *rwsetutil.RWSetBuilder) { b.AddToWriteSet(testShard, key, []byte("1")) }
}

func TestBlockOutcomes(t *testing.T) {
	block := testBlock(
		endorserTx("tx1", pb.TxValidationCode_VALID),
		endorserTx("tx2", pb.TxValidationCode_MVCC_READ_CONFLICT),
		endorserTx("tx1", pb.TxValidationCode_DUPLICATE_TXID),
		blockTx{txID: "cfg", code: pb.TxValidationCode_VALID, typ: cb.HeaderType_CONFIG},
		endorserTx("", pb.TxValidationCode_VALID),
		endorserTx("tx3", pb.TxValidationCode_SPECULATIVE_READ_CONFLICT),
	)
	block.Data.Data = append(block.GetData().GetData(), []byte("garbage"))
	require.Equal(t, []txOutcome{{"tx1", true}, {"tx2", false}, {"tx3", false}}, blockOutcomes(block),
		"duplicates, other header types, empty IDs and transactions without a flag are left out")

	require.Empty(t, blockOutcomes(&cb.Block{}))
}

func TestResolveBlock(t *testing.T) {
	f := newSequencerFixture(t, SequencerConfig{})
	b := &recordingBroadcaster{}
	f.seq.SetBroadcaster(b)
	parent, child := producerAndChild(t, f)
	grandchild := reserveTx(t, f, pos(f.seq.epoch, 2), "carol", func(b *rwsetutil.RWSetBuilder) {
		b.AddToSpecReadSet(testShard, "acctA", child.txID, valueHash("70"))
		b.AddToWriteSet(testShard, "acctA", []byte("60"))
	})
	other := reserveTx(t, f, pos(f.seq.epoch, 3), "dave", writeKey("b"))
	require.NoError(t, confirm(f, parent.envelope))

	// the parent commits, the child does not: the grandchild goes with it
	f.seq.resolveBlock(testChannel, 7, []txOutcome{
		{"unrelated", true}, {parent.txID, true}, {child.txID, false}, {parent.txID, false},
	})
	entries := f.entries()
	require.Len(t, entries, 6)
	require.Equal(t, uint64(7), entries[4].GetCommit().GetBlockNumber())
	require.Equal(t, []string{parent.txID}, entries[4].GetCommit().GetTxIds(), "the first outcome of an ID wins")
	require.Equal(t, []string{child.txID, grandchild.txID}, entries[5].GetDrop().GetTxIds())

	// outcomes of resolved reservations change nothing
	f.seq.resolveBlock(testChannel, 8, []txOutcome{{parent.txID, false}, {child.txID, true}})
	require.Len(t, f.entries(), 6)

	// a dropped reservation is never submitted, and its children cannot be reserved
	err := confirm(f, grandchild.envelope)
	requireCode(t, err, codes.Aborted)
	require.ErrorContains(t, err, "was dropped")
	sp, spBytes := signedProposal(t, testChannel, testShard, "erin")
	_, err = f.seq.Reserve(context.Background(), &shardlogpb.ReserveRequest{
		Channel: testChannel, Shard: testShard, Snapshot: pos(f.seq.epoch, 6),
		SignedProposal: spBytes,
		ProposalResponse: endorsedResponse(t, sp, 200, func(b *rwsetutil.RWSetBuilder) {
			b.AddToSpecReadSet(testShard, "acctA", grandchild.txID, valueHash("60"))
		}),
	})
	requireCode(t, err, codes.Aborted)
	require.ErrorContains(t, err, "will not commit")

	// a reservation that a client broadcast itself commits without the sequencer
	f.seq.resolveBlock(testChannel, 9, []txOutcome{{other.txID, true}})
	require.NoError(t, confirm(f, other.envelope))
	require.Equal(t, []string{parent.txID}, b.order(), "only the parent was broadcast by the sequencer")

	// another channel's blocks do not touch this shard
	f.seq.resolveBlock("otherchannel", 10, []txOutcome{{"x", false}})
	require.Len(t, f.entries(), 7)
}

func TestExpire(t *testing.T) {
	f := newSequencerFixture(t, SequencerConfig{ReservationTTL: 10 * time.Second, CommitTimeout: time.Minute})
	b := &recordingBroadcaster{}
	f.seq.SetBroadcaster(b)
	now := time.Unix(1000, 0)
	f.seq.now = func() time.Time { return now }

	parent, child := producerAndChild(t, f)
	submitted := reserveTx(t, f, pos(f.seq.epoch, 2), "carol", writeKey("b"))
	require.NoError(t, confirm(f, submitted.envelope))

	now = now.Add(10 * time.Second)
	f.seq.expire()
	require.Len(t, f.entries(), 3, "nothing has expired at exactly the TTL")

	now = now.Add(time.Millisecond)
	f.seq.expire()
	require.Equal(t, []string{parent.txID, child.txID}, f.last().GetDrop().GetTxIds(), "unconfirmed reservations expire, in log order")
	requireCode(t, confirm(f, child.envelope), codes.Aborted)

	// the submitted one waits for its outcome until the commit timeout
	f.seq.expire()
	require.Len(t, f.entries(), 4)
	now = now.Add(time.Minute)
	f.seq.expire()
	require.Equal(t, []string{submitted.txID}, f.last().GetDrop().GetTxIds())
	require.Equal(t, []string{submitted.txID}, b.order())
}

func TestSubmitFailureDropsTheReservation(t *testing.T) {
	t.Run("broadcast failed", func(t *testing.T) {
		f := newSequencerFixture(t, SequencerConfig{ParentWaitTimeout: time.Hour})
		b := &recordingBroadcaster{err: map[string]error{}}
		f.seq.SetBroadcaster(b)
		parent, child := producerAndChild(t, f)
		b.err[parent.txID] = errors.New("orderer rejected")

		// the child is confirmed first, and is released as soon as its parent fails
		childDone := make(chan error, 1)
		go func() { childDone <- confirm(f, child.envelope) }()
		time.Sleep(20 * time.Millisecond)
		require.Error(t, confirm(f, parent.envelope))
		select {
		case err := <-childDone:
			requireCode(t, err, codes.Aborted)
		case <-time.After(5 * time.Second):
			t.Fatal("the child kept waiting for a parent that failed")
		}
		require.Equal(t, []string{parent.txID, child.txID}, f.last().GetDrop().GetTxIds())
		require.Equal(t, []string{parent.txID}, b.order())
	})
	t.Run("parent not submitted in time", func(t *testing.T) {
		f := newSequencerFixture(t, SequencerConfig{ParentWaitTimeout: 20 * time.Millisecond})
		f.seq.SetBroadcaster(&recordingBroadcaster{})
		parent, child := producerAndChild(t, f)
		requireCode(t, confirm(f, child.envelope), codes.Aborted)
		require.Equal(t, []string{child.txID}, f.last().GetDrop().GetTxIds(), "the child is dropped; the parent may still be confirmed")
		require.NoError(t, confirm(f, parent.envelope))
	})
	t.Run("committed while it waits for its parent", func(t *testing.T) {
		f := newSequencerFixture(t, SequencerConfig{ParentWaitTimeout: time.Hour})
		b := &recordingBroadcaster{}
		f.seq.SetBroadcaster(b)
		parent, child := producerAndChild(t, f)
		childDone := make(chan error, 1)
		go func() { childDone <- confirm(f, child.envelope) }()
		time.Sleep(20 * time.Millisecond)
		f.seq.resolveBlock(testChannel, 3, []txOutcome{{child.txID, true}})
		require.NoError(t, confirm(f, parent.envelope))
		require.NoError(t, <-childDone)
		require.Equal(t, []string{parent.txID}, b.order(), "the committed child is not broadcast again")
	})
	t.Run("parent dropped while the child waits", func(t *testing.T) {
		f := newSequencerFixture(t, SequencerConfig{ParentWaitTimeout: time.Hour})
		b := &recordingBroadcaster{}
		f.seq.SetBroadcaster(b)
		parent, child := producerAndChild(t, f)
		childDone := make(chan error, 1)
		go func() { childDone <- confirm(f, child.envelope) }()
		time.Sleep(20 * time.Millisecond)
		f.log().drop(parent.txID)
		requireCode(t, <-childDone, codes.Aborted)
		require.Empty(t, b.order())
	})
}

func TestReplicaWaitsForCommittedBlocks(t *testing.T) {
	ledgers := &stubLedgers{}
	ledger := newStubBlockLedger(5)
	ledgers.join(testChannel, ledger)
	r := NewReplica(ledgers)
	rs := r.shard(testChannel, testShard, true)
	require.NoError(t, rs.apply(reserveEntry(7, 1, "tx1", "a", "1")))
	require.NoError(t, rs.apply(&shardlogpb.LogEntry{Position: pos(7, 2), Kind: &shardlogpb.LogEntry_Commit{Commit: &shardlogpb.Commit{BlockNumber: 6, TxIds: []string{"tx1"}}}}))

	// before the commit entry, nothing to wait for
	v, err := r.ViewAt(context.Background(), testChannel, testShard, 7, 1)
	require.NoError(t, err)
	requireView(t, v, "a", "1", "tx1")

	// after it, the view waits until the ledger has block 6
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err = r.ViewAt(ctx, testChannel, testShard, 7, 2)
	require.ErrorContains(t, err, "local ledger height 5 is below the required 7")

	got := make(chan error, 1)
	go func() {
		v, err := r.ViewAt(context.Background(), testChannel, testShard, 7, 2)
		if err == nil {
			if _, ok := v.Get(testShard, "a"); ok {
				err = errors.New("the committed producer is still visible")
			}
		}
		got <- err
	}()
	time.Sleep(20 * time.Millisecond)
	ledger.setHeight(7)
	require.NoError(t, <-got)

	// a replica on a peer without the channel cannot serve the view
	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	_, err = replicaSharing(t, &stubLedgers{}, rs).ViewAt(ctx2, testChannel, testShard, 7, 2)
	require.ErrorContains(t, err, "channel mychannel not found")
}

// replicaSharing returns a replica of ledgers that shares rs
func replicaSharing(t *testing.T, ledgers Ledgers, rs *replicaShard) *Replica {
	t.Helper()
	r := NewReplica(ledgers)
	r.shards[shardKey{testChannel, testShard}] = rs
	return r
}

func TestWatchOutcomes(t *testing.T) {
	f := newSequencerFixture(t, SequencerConfig{})
	f.seq.SetBroadcaster(&recordingBroadcaster{})
	ledgers := &stubLedgers{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.seq.watchOutcomes(ctx, testChannel, ledgers, 5*time.Millisecond)
	}()

	tx1 := reserveTx(t, f, pos(f.seq.epoch, 0), "alice", writeKey("a"))
	tx2 := reserveTx(t, f, pos(f.seq.epoch, 1), "bob", writeKey("b"))

	// the channel is joined later; the watcher reads from the height it finds then
	time.Sleep(20 * time.Millisecond)
	ledger := newStubBlockLedger(3)
	ledgers.join(testChannel, ledger)
	require.Eventually(t, func() bool {
		ledger.mu.Lock()
		defer ledger.mu.Unlock()
		return ledger.iterators > 0
	}, 5*time.Second, time.Millisecond)

	ledger.commit(testBlock(endorserTx(tx1.txID, pb.TxValidationCode_VALID)))
	ledger.commit(testBlock(endorserTx(tx2.txID, pb.TxValidationCode_MVCC_READ_CONFLICT)))
	require.Eventually(t, func() bool { return len(f.entries()) == 4 }, 5*time.Second, time.Millisecond)
	entries := f.entries()
	require.Equal(t, uint64(3), entries[2].GetCommit().GetBlockNumber())
	require.Equal(t, []string{tx1.txID}, entries[2].GetCommit().GetTxIds())
	require.Equal(t, []string{tx2.txID}, entries[3].GetDrop().GetTxIds())

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("watchOutcomes did not stop")
	}
}

func TestRunExpiresReservations(t *testing.T) {
	f := newSequencerFixture(t, SequencerConfig{ReservationTTL: 20 * time.Millisecond})
	go f.seq.Run(t.Context(), &stubLedgers{}, time.Millisecond)
	tx := reserveTx(t, f, pos(f.seq.epoch, 0), "alice", writeKey("a"))
	require.Eventually(t, func() bool { return len(f.entries()) == 2 }, 5*time.Second, 5*time.Millisecond)
	require.Equal(t, []string{tx.txID}, f.last().GetDrop().GetTxIds())
}
