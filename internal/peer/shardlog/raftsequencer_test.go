/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"context"
	"testing"
	"time"

	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// raftSequencers are sequencers in Raft mode whose groups share an in-memory network
type raftSequencers struct {
	t        *testing.T
	fixtures []*sequencerFixture
	groups   []*raftShard
	cancels  []context.CancelFunc
	net      *raftMemNet
}

func newRaftSequencers(t *testing.T, n int, conf SequencerConfig) *raftSequencers {
	rs := &raftSequencers{t: t, net: newRaftMemNet()}
	ledgers := &stubLedgers{}
	ledgers.join(testChannel, newStubBlockLedger(1))
	ids := make([]uint64, n)
	for i := range ids {
		ids[i] = uint64(i) + 1
	}
	key := shardKey{testChannel, testShard}
	rconf := RaftConfig{TickInterval: 10 * time.Millisecond, ElectionTicks: 10, HeartbeatTicks: 1}
	conf.Raft = true
	for i := range n {
		f := newSequencerFixture(t, conf)
		ctx, cancel := context.WithCancel(context.Background())
		g, err := f.seq.attachRaft(key, func(l *shardLog) (*raftShard, error) {
			return newRaftShard(key, uint64(i)+1, ids, l, newMemoryRaftStorage(), nil, false, rs.net, rconf, ledgers)
		})
		require.NoError(t, err)
		rs.net.attach(ctx, g)
		go g.run(ctx)
		rs.fixtures, rs.groups, rs.cancels = append(rs.fixtures, f), append(rs.groups, g), append(rs.cancels, cancel)
	}
	t.Cleanup(func() {
		for _, c := range rs.cancels {
			c()
		}
	})
	return rs
}

// leader waits for a sequencer that serves the shard, other than not
func (rs *raftSequencers) leader(not int) int {
	found := -1
	require.Eventually(rs.t, func() bool {
		for i, f := range rs.fixtures {
			if i != not && f.seq.serving(shardKey{testChannel, testShard}) != nil && rs.groups[i].log.currentEpoch() != 0 {
				found = i
				return true
			}
		}
		return false
	}, 10*time.Second, 5*time.Millisecond)
	return found
}

func TestRaftSequencerServesAndFailsOver(t *testing.T) {
	rs := newRaftSequencers(t, 3, SequencerConfig{ParentWaitTimeout: time.Second})
	l := rs.leader(-1)
	f := rs.fixtures[l]
	epoch := rs.groups[l].log.currentEpoch()
	parent, child := producerAndChildAt(t, f, epoch)
	swapped := reserveSwappable(t, f, epoch, 2)

	// a follower refuses writes, and serves its applied log to subscribers
	follower := (l + 1) % 3
	_, err := rs.fixtures[follower].seq.Reserve(context.Background(), &shardlogpb.ReserveRequest{Channel: testChannel, Shard: testShard})
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.Eventually(t, func() bool {
		stream, err := (&LocalSource{Sequencer: rs.fixtures[follower].seq}).Subscribe(context.Background(), testChannel, testShard, 0, 0)
		if err != nil {
			return false
		}
		var got []*shardlogpb.LogEntry
		for range 3 { // a snapshot of the empty prefix, then the first two reservations
			e, err := stream.Recv()
			if err != nil {
				return false
			}
			got = append(got, e)
		}
		return got[0].GetSnapshot() != nil && got[0].GetPosition().GetEpoch() == epoch &&
			got[1].GetReserve().GetTxId() == parent.txID && got[2].GetReserve().GetTxId() == child.txID
	}, 5*time.Second, 10*time.Millisecond)

	// the leader fails before either is confirmed: the new leader has both, and
	// confirms them, the child without waiting for its inherited parent
	rs.cancels[l]()
	l2 := rs.leader(l)
	f2 := rs.fixtures[l2]
	b := &recordingBroadcaster{}
	f2.seq.SetBroadcaster(b)
	require.Equal(t, epoch, rs.groups[l2].log.currentEpoch())
	require.NoError(t, confirm(f2, child.envelope))
	require.NoError(t, confirm(f2, parent.envelope))
	require.Equal(t, []string{child.txID, parent.txID}, b.order())

	// the new leader checks a Confirm against the replicated payload hash
	require.Equal(t, codes.PermissionDenied, status.Code(confirm(f2, swapped)))

	// expiry is proposed by the leader and applied by every member
	other := reserveTx(t, f2, pos(epoch, 3), "carol", func(b *rwsetutil.RWSetBuilder) {
		b.AddToWriteSet(testShard, "acctC", []byte("1"))
	})
	f2.seq.ttl = time.Millisecond
	time.Sleep(5 * time.Millisecond)
	f2.seq.expire()
	survivor := 3 - l - l2
	require.Eventually(t, func() bool {
		r := rs.groups[survivor].log.lookup(other.txID)
		return r != nil && rs.groups[survivor].log.outcomeOf(r) == outcomeDropped
	}, 5*time.Second, 5*time.Millisecond, "the drop reached the follower")
	require.Eventually(t, func() bool {
		return proto.Equal(rs.groups[l2].log.state(), rs.groups[survivor].log.state())
	}, 5*time.Second, 5*time.Millisecond)
}

// producerAndChildAt is producerAndChild in a given epoch
func producerAndChildAt(t *testing.T, f *sequencerFixture, epoch uint64) (pendingTx, pendingTx) {
	parent := reserveTx(t, f, pos(epoch, 0), "alice", func(b *rwsetutil.RWSetBuilder) {
		b.AddToReadSet(testShard, "acctA", nil)
		b.AddToWriteSet(testShard, "acctA", []byte("90"))
	})
	child := reserveTx(t, f, pos(epoch, 1), "bob", func(b *rwsetutil.RWSetBuilder) {
		b.AddToSpecReadSet(testShard, "acctA", parent.txID, valueHash("90"))
		b.AddToWriteSet(testShard, "acctA", []byte("70"))
	})
	return parent, child
}

// reserveSwappable reserves a transaction of dave through f and returns an
// envelope of it that carries another proposal response than the reserved one
func reserveSwappable(t *testing.T, f *sequencerFixture, epoch, index uint64) []byte {
	sp, spBytes := signedProposal(t, testChannel, testShard, "dave")
	build := func(b *rwsetutil.RWSetBuilder) { b.AddToWriteSet(testShard, "acctD", []byte("1")) }
	_, err := f.seq.Reserve(context.Background(), &shardlogpb.ReserveRequest{
		Channel: testChannel, Shard: testShard, Snapshot: pos(epoch, index), SignedProposal: spBytes, ProposalResponse: endorsedResponse(t, sp, 200, build),
	})
	require.NoError(t, err)
	swapped := endorsedResponse(t, sp, 200, func(b *rwsetutil.RWSetBuilder) { b.AddToWriteSet(testShard, "acctD", []byte("999")) })
	return envelopeFor(t, sp, swapped, "dave")
}
