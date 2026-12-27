/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"context"
	"crypto/sha256"
	"net"
	"testing"
	"time"

	"github.com/hyperledger/fabric/core/ledger"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
	"github.com/hyperledger/fabric/core/ledger/speculative"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/hyperledger/fabric/internal/pkg/comm"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func reserveEntry(epoch, index uint64, txID, key, value string) *shardlogpb.LogEntry {
	return &shardlogpb.LogEntry{
		Position: pos(epoch, index),
		Kind: &shardlogpb.LogEntry_Reserve{Reserve: &shardlogpb.Reserve{
			TxId:   txID,
			Writes: []*shardlogpb.Write{{Namespace: testShard, Key: key, Value: []byte(value)}},
		}},
	}
}

func requireView(t *testing.T, v speculative.View, key, value, producer string) {
	t.Helper()
	e, ok := v.Get(testShard, key)
	require.True(t, ok, "no overlay entry for %s", key)
	require.Equal(t, value, string(e.Value))
	require.Equal(t, producer, e.Producer)
}

func TestReplicaApply(t *testing.T) {
	r := NewReplica(&stubLedgers{})
	rs := r.shard(testChannel, testShard, true)

	require.NoError(t, rs.apply(reserveEntry(7, 1, "tx1", "a", "90")))
	require.NoError(t, rs.apply(&shardlogpb.LogEntry{Position: pos(7, 2), Kind: &shardlogpb.LogEntry_Drop{Drop: &shardlogpb.Drop{TxIds: []string{"tx1"}}}}))
	require.ErrorContains(t, rs.apply(reserveEntry(7, 4, "tx3", "a", "1")), "received while expecting 3")
	require.ErrorContains(t, rs.apply(&shardlogpb.LogEntry{Position: pos(7, 3)}), "no known kind")
	require.ErrorContains(t, rs.apply(reserveEntry(0, 3, "tx3", "a", "1")), "without epoch")

	v, err := r.ViewAt(context.Background(), testChannel, testShard, 7, 1)
	require.NoError(t, err)
	requireView(t, v, "a", "90", "tx1")
	v, err = r.ViewAt(context.Background(), testChannel, testShard, 7, 2)
	require.NoError(t, err)
	_, ok := v.Get(testShard, "a")
	require.False(t, ok, "dropped")

	// a new epoch replaces everything
	require.NoError(t, rs.apply(reserveEntry(8, 1, "tx9", "b", "5")))
	v, err = r.ViewAt(context.Background(), testChannel, testShard, 8, 1)
	require.NoError(t, err)
	requireView(t, v, "b", "5", "tx9")
	_, ok = v.Get(testShard, "a")
	require.False(t, ok)
}

func TestReplicaViewAtWaits(t *testing.T) {
	r := NewReplica(&stubLedgers{})
	rs := r.shard(testChannel, testShard, true)

	_, err := r.ViewAt(context.Background(), testChannel, "unknown", 7, 1)
	require.ErrorContains(t, err, "not replicated")

	// index 0 is the empty view in any epoch, even before the replica has an epoch
	ctx0, cancel0 := context.WithTimeout(context.Background(), time.Second)
	defer cancel0()
	v, err := r.ViewAt(ctx0, testChannel, testShard, 7, 0)
	require.NoError(t, err)
	_, ok := v.Get(testShard, "a")
	require.False(t, ok)

	// waits for the epoch, then for the index
	type viewResult struct {
		v   speculative.View
		err error
	}
	got := make(chan viewResult, 1)
	go func() {
		v, err := r.ViewAt(context.Background(), testChannel, testShard, 7, 2)
		got <- viewResult{v, err}
	}()
	require.NoError(t, rs.apply(reserveEntry(7, 1, "tx1", "a", "1")))
	select {
	case <-got:
		t.Fatal("returned before index 2")
	case <-time.After(50 * time.Millisecond):
	}
	require.NoError(t, rs.apply(reserveEntry(7, 2, "tx2", "b", "2")))
	res := <-got
	require.NoError(t, res.err)
	requireView(t, res.v, "b", "2", "tx2")

	// a hint from an epoch the replica never reaches times out
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err = r.ViewAt(ctx, testChannel, testShard, 99, 1)
	require.ErrorContains(t, err, "replica is in epoch 7, not 99")
	v, err = r.ViewAt(context.Background(), testChannel, testShard, 99, 0)
	require.NoError(t, err)
	_, ok = v.Get(testShard, "b")
	require.False(t, ok, "index 0 sees no reservation")

	// an epoch change while waiting for an index ends the wait
	waiting := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		_, err := r.ViewAt(ctx, testChannel, testShard, 7, 3)
		waiting <- err
	}()
	time.Sleep(20 * time.Millisecond)
	require.NoError(t, rs.apply(reserveEntry(8, 1, "tx3", "c", "3")))
	require.Error(t, <-waiting)
}

func TestReplicateFromLocalSource(t *testing.T) {
	f := newSequencerFixture(t, SequencerConfig{})
	r := NewReplica(&stubLedgers{})
	r.Track(testChannel, testShard)
	go r.Replicate(t.Context(), &LocalSource{Sequencer: f.seq}, testChannel, testShard, 10*time.Millisecond)

	req, txID := f.reserveRequest(t, pos(f.seq.epoch, 0), "alice", withdraw)
	_, err := f.seq.Reserve(context.Background(), req)
	require.NoError(t, err)

	waitCtx, waitCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer waitCancel()
	v, err := r.ViewAt(waitCtx, testChannel, testShard, f.seq.epoch, 1)
	require.NoError(t, err)
	requireView(t, v, "acctA", "90", txID)
}

// startSequencerServer serves f's sequencer on a local gRPC server
func startSequencerServer(t *testing.T, f *sequencerFixture) shardlogpb.ShardLogClient {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv, err := comm.NewGRPCServerFromListener(lis, comm.ServerConfig{})
	require.NoError(t, err)
	shardlogpb.RegisterShardLogServer(srv.Server(), f.seq)
	go func() { _ = srv.Start() }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return shardlogpb.NewShardLogClient(conn)
}

// builderSim is a minimal inner simulator recording through the real read-set builder
type builderSim struct {
	ledger.TxSimulator
	b *rwsetutil.RWSetBuilder
}

func (s *builderSim) GetState(ns, key string) ([]byte, error) {
	s.b.AddToReadSet(ns, key, nil)
	return []byte("100"), nil
}

func (s *builderSim) SetState(ns, key string, value []byte) error {
	s.b.AddToWriteSet(ns, key, value)
	return nil
}

func (s *builderSim) GetTxSimulationResults() (*ledger.TxSimulationResults, error) {
	return s.b.GetTxSimulationResults()
}

// Phase 3a gate: endorsers of two organisations replicating one sequencer over gRPC
// see identical views, so simulating the same proposal at the same position gives
// byte-identical read-write sets
func TestTwoReplicasOverGRPCAgree(t *testing.T) {
	f := newSequencerFixture(t, SequencerConfig{})
	client := startSequencerServer(t, f)

	ctx := t.Context()
	org1, org2 := NewReplica(&stubLedgers{}), NewReplica(&stubLedgers{})
	org1.Track(testChannel, testShard)
	org2.Track(testChannel, testShard)
	go org1.Replicate(ctx, &RemoteSource{Client: client, Signer: fakeSigner{}}, testChannel, testShard, 10*time.Millisecond)
	go org2.Replicate(ctx, &RemoteSource{Client: client, Signer: fakeSigner{}}, testChannel, testShard, 10*time.Millisecond)

	// a gateway gets the position, an endorser simulates, the gateway reserves
	_, spBytes := signedProposal(t, testChannel, testShard, "alice")
	cur, err := client.CurrentIndex(context.Background(), &shardlogpb.CurrentIndexRequest{Channel: testChannel, Shard: testShard, SignedProposal: spBytes})
	require.NoError(t, err)
	req, tx1 := f.reserveRequest(t, cur.GetPosition(), "alice", withdraw)
	r1, err := client.Reserve(context.Background(), req)
	require.NoError(t, err)
	req, tx2 := f.reserveRequest(t, r1.GetPosition(), "bob", func(b *rwsetutil.RWSetBuilder) {
		b.AddToReadSet(testShard, "acctA", nil)
		b.AddToWriteSet(testShard, "acctA", []byte("70"))
	})
	r2, err := client.Reserve(context.Background(), req)
	require.NoError(t, err)
	require.Equal(t, uint64(2), r2.GetPosition().GetIndex())

	sha := func(b []byte) ([]byte, error) { h := sha256.Sum256(b); return h[:], nil }
	simulate := func(r *Replica, index uint64) []byte {
		waitCtx, waitCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer waitCancel()
		v, err := r.ViewAt(waitCtx, testChannel, testShard, f.seq.epoch, index)
		require.NoError(t, err)
		s := speculative.NewSimulator(&builderSim{b: rwsetutil.NewRWSetBuilder()}, testShard, v, sha)
		_, err = s.GetState(testShard, "acctA")
		require.NoError(t, err)
		require.NoError(t, s.SetState(testShard, "acctA", []byte("65")))
		res, err := s.GetTxSimulationResults()
		require.NoError(t, err)
		b, err := res.GetPubSimulationBytes()
		require.NoError(t, err)
		return b
	}
	for _, index := range []uint64{1, 2} {
		require.Equal(t, simulate(org1, index), simulate(org2, index), "index %d", index)
	}

	v1, err := org1.ViewAt(context.Background(), testChannel, testShard, f.seq.epoch, 1)
	require.NoError(t, err)
	requireView(t, v1, "acctA", "90", tx1)
	v2, err := org2.ViewAt(context.Background(), testChannel, testShard, f.seq.epoch, 2)
	require.NoError(t, err)
	requireView(t, v2, "acctA", "70", tx2)
}

// TestRefusedSubscriptionIsNotSubscribed covers issue VL-28: a gRPC subscription
// returns before the leader has checked it; the replica reports itself subscribed
// (and so hands out positions) only once the leader has accepted it, and an idle,
// accepted subscription counts as subscribed although no entry has arrived
func TestRefusedSubscriptionIsNotSubscribed(t *testing.T) {
	f := newSequencerFixture(t, SequencerConfig{})
	client := startSequencerServer(t, f)

	t.Run("refused", func(t *testing.T) {
		_, err := (&RemoteSource{Client: client, Signer: fakeSigner{}}).Subscribe(t.Context(), testChannel, "not-a-shard", 0, 1)
		require.Error(t, err, "the refusal is returned by Subscribe, not at the first Recv")
	})

	t.Run("accepted and idle", func(t *testing.T) {
		stream, err := (&RemoteSource{Client: client, Signer: fakeSigner{}}).Subscribe(t.Context(), testChannel, testShard, f.seq.epoch, 1)
		require.NoError(t, err)
		require.NotNil(t, stream)
	})
}
