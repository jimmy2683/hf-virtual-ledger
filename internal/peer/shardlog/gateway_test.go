/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"context"
	"testing"
	"time"

	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
		codes.OK:               true,
		codes.NotFound:         false, // not reserved, or reserved with an earlier leader
		codes.Unavailable:      false, // the leader is gone or not the leader any more
		codes.Aborted:          true,  // a parent was not submitted: the client must retry
		codes.PermissionDenied: true,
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
	go func() { done <- g.Reserve(t.Context(), testChannel, testShard, 0, 0, nil, nil) }()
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
	require.NoError(t, g.Reserve(t.Context(), testChannel, testShard, 0, 0, nil, nil))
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
	go r.Replicate(t.Context(), oneStreamSource{stream: failingStream{fail: fail}}, testChannel, testShard, time.Hour)
	require.Eventually(t, func() bool {
		rs := r.shard(testChannel, testShard, false)
		return rs != nil && rs.isSubscribed()
	}, time.Second, time.Millisecond)
	close(fail)
	require.Eventually(t, func() bool { return !r.shard(testChannel, testShard, false).isSubscribed() }, time.Second, time.Millisecond)
}
