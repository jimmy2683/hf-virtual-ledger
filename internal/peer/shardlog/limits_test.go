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
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
)

// recountRetained recounts what a shard log holds, as the byte bound counts it
func recountRetained(l *shardLog) int64 {
	var n int64
	for _, e := range l.carried {
		n += entryBytes(e)
	}
	for _, e := range l.entries {
		n += entryBytes(e)
	}
	for _, r := range l.reserved {
		n += r.stateBytes()
	}
	return n
}

// TestReservationSizeLimits is a regression test of issue VL-04: one reservation
// cannot carry unbounded values or keys into every replica's memory
func TestReservationSizeLimits(t *testing.T) {
	big := func(b *rwsetutil.RWSetBuilder) {
		b.AddToWriteSet(testShard, "acctA", bytes.Repeat([]byte("x"), 4096))
	}
	manyKeys := func(b *rwsetutil.RWSetBuilder) {
		for _, k := range []string{"a", "b", "c", "d"} {
			b.AddToReadSet(testShard, k, nil)
		}
		b.AddToWriteSet(testShard, "e", []byte("1"))
	}
	tests := []struct {
		name  string
		conf  SequencerConfig
		build func(*rwsetutil.RWSetBuilder)
		msg   string
	}{
		{"too many bytes", SequencerConfig{MaxReservationBytes: 1024}, big, "holds 4"},
		{"too many keys", SequencerConfig{MaxReservationKeys: 4}, manyKeys, "reads or writes 5 keys, more than the 4 allowed"},
		{"the log is full", SequencerConfig{MaxRetainedBytes: 1024}, big, "as many bytes as it may retain"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newSequencerFixture(t, tt.conf)
			req, _ := f.reserveRequest(t, pos(f.seq.epoch, 0), "alice", tt.build)
			_, err := f.seq.Reserve(context.Background(), req)
			requireCode(t, err, codes.ResourceExhausted)
			require.ErrorContains(t, err, tt.msg)
			l := f.seq.slots[shardKey{testChannel, testShard}].log
			require.Equal(t, pos(f.seq.epoch, 0), l.position(), "nothing reserved")
			require.Zero(t, l.size().bytes)
		})
	}

	t.Run("within the limits", func(t *testing.T) {
		f := newSequencerFixture(t, SequencerConfig{MaxReservationBytes: 8192, MaxReservationKeys: 5, MaxRetainedBytes: 8192})
		req, _ := f.reserveRequest(t, pos(f.seq.epoch, 0), "alice", manyKeys)
		_, err := f.seq.Reserve(context.Background(), req)
		require.NoError(t, err)
	})

	t.Run("defaults", func(t *testing.T) {
		f := newSequencerFixture(t, SequencerConfig{})
		require.Equal(t, 1<<20, f.seq.maxResBytes)
		require.Equal(t, 10000, f.seq.maxResKeys)
		require.Equal(t, int64(256<<20), f.seq.maxRetained)
		require.Equal(t, int64(256<<20), f.seq.slots[shardKey{testChannel, testShard}].log.maxBytes)
	})
}

// TestMaxRetainedBytes checks that the bound counts what the log really holds,
// and that space comes back once resolved reservations leave the retention
func TestMaxRetainedBytes(t *testing.T) {
	r := func(id string) *reservation {
		return &reservation{txID: id, creator: []byte("creator"), prpHash: []byte("hash"), writes: writes("k-" + id)}
	}
	l := newShardLog(7, 0)
	one := r("tx1").bytes()
	l.maxBytes = 3 * one
	now := time.Unix(1000, 0)

	for _, id := range []string{"tx1", "tx2", "tx3"} {
		_, err := l.reserve(l.position(), r(id), now)
		require.NoError(t, err)
	}
	require.Equal(t, 3*one, l.size().bytes)
	require.Equal(t, recountRetained(l), l.size().bytes)
	_, err := l.reserve(l.position(), r("tx4"), now)
	require.ErrorIs(t, err, ErrLogFull)

	// resolving frees nothing yet: views up to a retention ago may still need them
	l.resolveBlock(1, []txOutcome{{"tx1", true}, {"tx2", true}, {"tx3", false}})
	require.Equal(t, 3*one, l.size().bytes)
	_, err = l.reserve(l.position(), r("tx4"), now)
	require.ErrorIs(t, err, ErrLogFull)

	// once they are below the horizon, they are forgotten and their bytes released.
	// tx1 and tx2 were committed before the new horizon (5); tx3 was dropped at it,
	// so its reservation is carried, as replicas carry it, until the next horizon
	l.advanceHorizon(now, time.Minute)
	now = now.Add(time.Minute)
	require.Equal(t, uint64(5), l.advanceHorizon(now, time.Minute))
	require.Equal(t, one, l.size().bytes, "only the carried tx3 remains")
	require.Equal(t, recountRetained(l), l.size().bytes)
	_, err = l.reserve(l.position(), r("tx4"), now)
	require.NoError(t, err)
	require.Equal(t, 2*one, l.size().bytes)

	l.resolveBlock(2, []txOutcome{{"tx4", true}})
	now = now.Add(time.Minute)
	l.advanceHorizon(now, time.Minute)
	now = now.Add(time.Minute)
	require.Equal(t, uint64(8), l.advanceHorizon(now, time.Minute))
	// tx3 (dropped at 5) is now below the horizon and released; tx4 was committed
	// at the horizon's own index (8), so it is carried like tx3 was before
	require.Nil(t, l.reserved["tx3"])
	require.NotNil(t, l.reserved["tx4"])
	require.Equal(t, one, l.size().bytes)
	require.Equal(t, recountRetained(l), l.size().bytes)
}
