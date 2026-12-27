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

type confirmOnly struct {
	logClient
	err error
}

func (c confirmOnly) Confirm(context.Context, *shardlogpb.ConfirmRequest) (*shardlogpb.ConfirmResponse, error) {
	return &shardlogpb.ConfirmResponse{}, c.err
}

func TestGatewayConfirmFallsBack(t *testing.T) {
	for code, handled := range map[codes.Code]bool{
		codes.OK:          true,
		codes.NotFound:    false, // not reserved, or reserved with an earlier leader
		codes.Unavailable: false, // the leader is gone or not the leader any more
		codes.Aborted:     true,  // a parent was not submitted: the client must retry
		// every other failure is submitted as stock Fabric would submit it: the
		// leader is overloaded before it even looked the transaction up, timed out,
		// or refused the envelope, which the ordering service and validation then
		// judge as they judge any transaction
		codes.ResourceExhausted: false,
		codes.DeadlineExceeded:  false,
		codes.PermissionDenied:  false,
		codes.Internal:          false,
	} {
		var err error
		if code != codes.OK {
			err = status.Error(code, "x")
		}
		g := &GatewayShardLog{client: confirmOnly{err: err}}
		got, gotErr := g.Confirm(t.Context(), "ch", "cc", nil)
		require.Equal(t, handled, got, code.String())
		if handled {
			require.Equal(t, code, status.Code(gotErr), code.String())
		} else {
			require.NoError(t, gotErr, code.String())
		}
	}
}

type reserveAt struct {
	logClient
	pos *shardlogpb.Position
}

func (r reserveAt) Reserve(context.Context, *shardlogpb.ReserveRequest) (*shardlogpb.ReserveResponse, error) {
	return &shardlogpb.ReserveResponse{Position: r.pos}, nil
}

func TestGatewayReserveWaitsForLocalReplica(t *testing.T) {
	r := NewReplica(&stubLedgers{})
	rs := r.shard(testChannel, testShard, true)
	g := &GatewayShardLog{client: reserveAt{pos: pos(7, 1)}, replica: r}
	done := make(chan error, 1)
	go func() { done <- g.Reserve(t.Context(), testChannel, testShard, 0, 0, nil, nil, nil) }()
	select {
	case <-done:
		t.Fatal("Reserve returned before the replica applied the reservation")
	case <-time.After(50 * time.Millisecond):
	}
	require.NoError(t, rs.apply(reserveEntry(7, 1, "tx1", "a", "1")))
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("Reserve did not return once the replica applied the reservation")
	}
	// a replica that never gets there delays Reserve by the bound only
	g = &GatewayShardLog{client: reserveAt{pos: pos(9, 5)}, replica: r}
	start := time.Now()
	require.NoError(t, g.Reserve(t.Context(), testChannel, testShard, 0, 0, nil, nil, nil))
	require.InDelta(t, reserveVisibleTimeout.Seconds(), time.Since(start).Seconds(), 0.5)
}

func TestGatewayPositionFromLocalReplica(t *testing.T) {
	r := NewReplica(&stubLedgers{})
	rs := r.shard(testChannel, testShard, true)
	g := &GatewayShardLog{replica: r}
	// without a subscription to a leader the overlay may be stale: no speculation
	_, _, err := g.CurrentPosition(t.Context(), testChannel, testShard, nil)
	require.ErrorContains(t, err, "not subscribed to a leader")
	rs.setSubscribed(true)
	e, i, err := g.CurrentPosition(t.Context(), testChannel, testShard, nil)
	require.NoError(t, err)
	require.Equal(t, [2]uint64{0, 0}, [2]uint64{e, i}, "before any entry: the committed state")
	require.NoError(t, rs.apply(reserveEntry(7, 1, "tx1", "a", "1")))
	e, i, err = g.CurrentPosition(t.Context(), testChannel, testShard, nil)
	require.NoError(t, err)
	require.Equal(t, [2]uint64{7, 1}, [2]uint64{e, i})
}

// failingStream delivers nothing until fail is closed, then fails
type failingStream struct{ fail chan struct{} }

func (s failingStream) Recv() (*shardlogpb.LogEntry, error) {
	<-s.fail
	return nil, status.Error(codes.Unavailable, "leader gone")
}

type oneStreamSource struct{ stream EntryStream }

func (s oneStreamSource) Subscribe(context.Context, string, string, uint64, uint64) (EntryStream, error) {
	if s.stream == nil {
		return nil, status.Error(codes.Unavailable, "no leader")
	}
	return s.stream, nil
}

func TestReplicaSubscribedFollowsTheStream(t *testing.T) {
	r := NewReplica(&stubLedgers{})
	fail := make(chan struct{})
	r.Track(testChannel, testShard)
	go r.Replicate(t.Context(), oneStreamSource{stream: failingStream{fail: fail}}, testChannel, testShard, time.Hour)
	require.Eventually(t, func() bool {
		rs := r.shard(testChannel, testShard, false)
		return rs != nil && rs.isSubscribed()
	}, time.Second, time.Millisecond)
	close(fail)
	require.Eventually(t, func() bool { return !r.shard(testChannel, testShard, false).isSubscribed() }, time.Second, time.Millisecond)
}

type reserveConflict struct {
	logClient
	err error
}

func (r reserveConflict) Reserve(context.Context, *shardlogpb.ReserveRequest) (*shardlogpb.ReserveResponse, error) {
	return nil, r.err
}

// TestConflictTellsWhereToEndorseAgain covers issue VL-08: the sequencer reports
// the latest conflicting reservation, and the gateway's adapter returns the
// conflict only once the local replica has it, so that the transaction endorsed
// again at the replica's position does not conflict with it once more
func TestConflictTellsWhereToEndorseAgain(t *testing.T) {
	t.Run("the sequencer reports the latest conflicting reservation", func(t *testing.T) {
		f := newSequencerFixture(t, SequencerConfig{})
		e := f.seq.epoch
		reserveTx(t, f, pos(e, 0), "w1", writeKey("a"))
		reserveTx(t, f, pos(e, 1), "w2", writeKey("b"))
		reserveTx(t, f, pos(e, 2), "w3", writeKey("a"))
		// read a and b at index 0: a was written at 1 and 3, b at 2
		req, _ := f.reserveRequest(t, pos(e, 0), "reader", func(b *rwsetutil.RWSetBuilder) {
			b.AddToReadSet(testShard, "a", nil)
			b.AddToReadSet(testShard, "b", nil)
			b.AddToWriteSet(testShard, "c", []byte("1"))
		})
		_, err := f.seq.Reserve(t.Context(), req)
		requireCode(t, err, codes.Aborted)
		require.True(t, proto.Equal(pos(e, 3), conflictPosition(err)), "%v", conflictPosition(err))
	})

	t.Run("conflictPosition ignores other errors", func(t *testing.T) {
		require.Nil(t, conflictPosition(nil))
		require.Nil(t, conflictPosition(status.Error(codes.Aborted, "parent dropped")))
		require.Nil(t, conflictPosition(status.Error(codes.Unavailable, "down")))
	})

	t.Run("the adapter returns the conflict once the replica has it", func(t *testing.T) {
		st, err := status.New(codes.Aborted, "conflict").WithDetails(pos(7, 2))
		require.NoError(t, err)
		r := NewReplica(&stubLedgers{})
		rs := r.shard(testChannel, testShard, true)
		require.NoError(t, rs.apply(reserveEntry(7, 1, "tx1", "a", "1")))
		g := &GatewayShardLog{client: reserveConflict{err: st.Err()}, replica: r}
		done := make(chan error, 1)
		go func() { done <- g.Reserve(t.Context(), testChannel, testShard, 7, 0, nil, nil, nil) }()
		select {
		case <-done:
			t.Fatal("the conflict was returned before the replica reached the conflicting reservation")
		case <-time.After(50 * time.Millisecond):
		}
		require.NoError(t, rs.apply(reserveEntry(7, 2, "tx2", "a", "2")))
		select {
		case err := <-done:
			require.Equal(t, codes.Aborted, status.Code(err))
		case <-time.After(time.Second):
			t.Fatal("Reserve did not return once the replica reached the conflicting reservation")
		}
	})
}

// TestParentDroppedCarriesThePosition covers issue VL-25 at the service: the
// Aborted status for a dropped parent carries the drop's position, which the
// gateway's adapter waits for, like the position of an admission conflict
func TestParentDroppedCarriesThePosition(t *testing.T) {
	st := status.New(codes.Aborted, ErrParentDropped.Error())
	st, err := st.WithDetails(pos(7, 4))
	require.NoError(t, err)
	require.True(t, proto.Equal(pos(7, 4), conflictPosition(st.Err())))
}
