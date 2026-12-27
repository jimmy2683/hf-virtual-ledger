/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
)

func TestAdmission(t *testing.T) {
	a := newAdmission(2, 3, 2)
	r1, err := a.request()
	require.NoError(t, err)
	r2, err := a.request()
	require.NoError(t, err)
	_, err = a.request()
	requireCode(t, err, codes.ResourceExhausted)
	r1()
	r3, err := a.request()
	require.NoError(t, err, "a released slot is reused")
	r2()
	r3()

	s1, err := a.subscribe([]byte("peer-a"))
	require.NoError(t, err)
	s2, err := a.subscribe([]byte("peer-a"))
	require.NoError(t, err)
	_, err = a.subscribe([]byte("peer-a"))
	requireCode(t, err, codes.ResourceExhausted)
	require.ErrorContains(t, err, "as many as one identity may")
	s3, err := a.subscribe([]byte("peer-b"))
	require.NoError(t, err)
	_, err = a.subscribe([]byte("peer-c"))
	require.ErrorContains(t, err, "3 subscriptions, as many as it may")
	s1()
	s1() // releasing twice frees one slot only
	total, ofA := a.counts([]byte("peer-a"))
	require.Equal(t, 2, total)
	require.Equal(t, 1, ofA)
	s2()
	s3()
	total, ofA = a.counts([]byte("peer-a"))
	require.Zero(t, total)
	require.Zero(t, ofA)
	require.Empty(t, a.subsPerID, "no entry is kept for identities without subscriptions")
}

// TestSequencerAdmission is the regression test of issue VL-10: a caller cannot
// hold unbounded log streams, nor make the sequencer verify signatures of more
// requests than it may run at once or of requests too large to be reserved
func TestSequencerAdmission(t *testing.T) {
	t.Run("subscriptions are bounded per identity", func(t *testing.T) {
		f := newSequencerFixture(t, SequencerConfig{MaxSubscriptionsPerIdentity: 1})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		info := &shardlogpb.SubscribeInfo{Channel: testChannel, Shard: testShard, Epoch: f.seq.epoch, FromIndex: 1}
		srv := &fakeSubscribeServer{ctx: ctx, entries: make(chan *shardlogpb.LogEntry, 10)}
		done := make(chan error, 1)
		go func() { done <- f.seq.Subscribe(subscribeRequest(t, info, testChannel, time.Now()), srv) }()
		require.Eventually(t, func() bool { total, _ := f.seq.admission.counts(nil); return total == 1 }, 5*time.Second, 5*time.Millisecond)

		second := &fakeSubscribeServer{ctx: ctx, entries: make(chan *shardlogpb.LogEntry, 10)}
		err := f.seq.Subscribe(subscribeRequest(t, info, testChannel, time.Now()), second)
		requireCode(t, err, codes.ResourceExhausted)

		cancel()
		require.NoError(t, <-done)
		total, _ := f.seq.admission.counts(nil)
		require.Zero(t, total, "the ended stream released its slot")
	})

	t.Run("requests are refused before verification when the sequencer is busy", func(t *testing.T) {
		f := newSequencerFixture(t, SequencerConfig{MaxConcurrentRequests: 1})
		hold, err := f.seq.admission.request()
		require.NoError(t, err)
		req, _ := f.reserveRequest(t, pos(f.seq.epoch, 0), "alice", withdraw)
		_, err = f.seq.Reserve(context.Background(), req)
		requireCode(t, err, codes.ResourceExhausted)
		_, err = f.seq.CurrentIndex(context.Background(), &shardlogpb.CurrentIndexRequest{Channel: testChannel, Shard: testShard})
		requireCode(t, err, codes.ResourceExhausted)
		require.Empty(t, f.acl.calls, "no signature was checked")
		require.Empty(t, f.resources.policies, "no endorsement was checked")
		hold()
		_, err = f.seq.Reserve(context.Background(), req)
		require.NoError(t, err)
	})

	t.Run("an oversized request is refused before verification", func(t *testing.T) {
		f := newSequencerFixture(t, SequencerConfig{MaxReservationBytes: 1024})
		req, _ := f.reserveRequest(t, pos(f.seq.epoch, 0), "alice", func(b *rwsetutil.RWSetBuilder) {
			b.AddToWriteSet(testShard, "acctA", bytes.Repeat([]byte("x"), 128<<10))
		})
		_, err := f.seq.Reserve(context.Background(), req)
		requireCode(t, err, codes.ResourceExhausted)
		require.ErrorContains(t, err, "reserve request is")
		require.Empty(t, f.acl.calls, "no signature was checked")
		require.Empty(t, f.resources.policies, "no endorsement was checked")
	})

	t.Run("defaults and configuration", func(t *testing.T) {
		f := newSequencerFixture(t, SequencerConfig{})
		require.Equal(t, 512, cap(f.seq.admission.requests))
		require.Equal(t, 1024, f.seq.admission.maxSubs)
		require.Equal(t, 64, f.seq.admission.maxPerID)
		require.Equal(t, 4<<20+64<<10, f.seq.maxRequestSize)
		_, err := NewSequencer(SequencerConfig{MaxSubscriptions: -1}, nopACL{}, soakDeserializers{})
		require.ErrorContains(t, err, "must not be negative")
		_, err = ConfigFromViper(viperFrom(t, "peer:\n  shardLog:\n    enabled: true\n    shards:\n      ch: [cc]\n    sequencer:\n      enabled: true\n    maxSubscriptionsPerIdentity: -1\n"))
		require.ErrorContains(t, err, "peer.shardLog.maxSubscriptionsPerIdentity must be positive")
	})
}
