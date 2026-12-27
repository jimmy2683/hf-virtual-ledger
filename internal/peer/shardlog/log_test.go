/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"testing"
	"time"

	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/stretchr/testify/require"
)

func pos(epoch, index uint64) *shardlogpb.Position {
	return &shardlogpb.Position{Epoch: epoch, Index: index}
}

func writes(keys ...string) []*shardlogpb.Write {
	var ws []*shardlogpb.Write
	for _, k := range keys {
		ws = append(ws, &shardlogpb.Write{Namespace: "bank", Key: k, Value: []byte("v-" + k)})
	}
	return ws
}

func res(txID string, readKeys []string, ws []*shardlogpb.Write) *reservation {
	return &reservation{txID: txID, readKeys: readKeys, writes: ws}
}

func TestShardLogReserve(t *testing.T) {
	l := newShardLog(7, 0)
	require.Equal(t, pos(7, 0), l.position())

	p, err := l.reserve(pos(7, 0), res("tx1", []string{"a"}, writes("a")), time.Time{})
	require.NoError(t, err)
	require.Equal(t, pos(7, 1), p)

	// tx2 was simulated after tx1's reservation: it may read and write a
	p, err = l.reserve(pos(7, 1), res("tx2", []string{"a"}, writes("a", "b")), time.Time{})
	require.NoError(t, err)
	require.Equal(t, pos(7, 2), p)

	// tx3 was simulated before tx2's reservation and read a: it would fail at commit
	_, err = l.reserve(pos(7, 1), res("tx3", []string{"a"}, writes("c")), time.Time{})
	require.ErrorIs(t, err, ErrConflict)
	// but a transaction from the same snapshot reading only c is fine
	_, err = l.reserve(pos(7, 1), res("tx4", []string{"c"}, writes("c")), time.Time{})
	require.NoError(t, err)

	_, err = l.reserve(pos(7, 3), res("tx1", nil, nil), time.Time{})
	require.ErrorIs(t, err, ErrDuplicate)
	_, err = l.reserve(pos(8, 3), res("tx5", nil, nil), time.Time{})
	require.ErrorIs(t, err, ErrEpoch)
	// index 0 is the committed state in every epoch; tx6 read a, which is reserved
	_, err = l.reserve(pos(8, 0), res("tx6", []string{"a"}, nil), time.Time{})
	require.ErrorIs(t, err, ErrConflict)
	_, err = l.reserve(pos(8, 0), res("tx7", []string{"z"}, writes("z")), time.Time{})
	require.NoError(t, err)
	_, err = l.reserve(pos(7, 9), res("tx5", nil, nil), time.Time{})
	require.ErrorContains(t, err, "beyond the end of the log")
	_, err = l.reserve(pos(7, 3), res("", nil, nil), time.Time{})
	require.ErrorContains(t, err, "without transaction ID")
	require.Equal(t, pos(7, 4), l.position())
}

func TestShardLogEntriesFrom(t *testing.T) {
	l := newShardLog(7, 0)
	entries, grown := l.entriesFrom(1)
	require.Empty(t, entries)
	// from 0, even an empty log starts with a snapshot, which carries the epoch
	entries, _ = l.entriesFrom(0)
	require.Len(t, entries, 1)
	require.Equal(t, pos(7, 0), entries[0].GetPosition())
	require.NotNil(t, entries[0].GetSnapshot())
	require.Empty(t, entries[0].GetSnapshot().GetReserves())

	_, err := l.reserve(pos(7, 0), res("tx1", nil, writes("a")), time.Time{})
	require.NoError(t, err)
	select {
	case <-grown:
	case <-time.After(time.Second):
		t.Fatal("grown not closed after an append")
	}
	_, err = l.reserve(pos(7, 1), res("tx2", nil, writes("b")), time.Time{})
	require.NoError(t, err)

	entries, _ = l.entriesFrom(0)
	require.Len(t, entries, 3)
	require.NotNil(t, entries[0].GetSnapshot())
	require.Equal(t, "tx1", entries[1].GetReserve().GetTxId())
	entries, _ = l.entriesFrom(1)
	require.Len(t, entries, 2)
	entries, _ = l.entriesFrom(2)
	require.Len(t, entries, 1)
	require.Equal(t, "tx2", entries[0].GetReserve().GetTxId())
	entries, _ = l.entriesFrom(3)
	require.Empty(t, entries)
}

func TestRateLimiter(t *testing.T) {
	now := time.Unix(1000, 0)
	r := newRateLimiter(2, 2)
	r.now = func() time.Time { return now }

	require.True(t, r.allow([]byte("alice")))
	require.True(t, r.allow([]byte("alice")))
	require.False(t, r.allow([]byte("alice")), "burst exhausted")
	require.True(t, r.allow([]byte("bob")), "buckets are per creator")

	now = now.Add(500 * time.Millisecond) // refills one token at 2/s
	require.True(t, r.allow([]byte("alice")))
	require.False(t, r.allow([]byte("alice")))

	unlimited := newRateLimiter(0, 0)
	for range 100 {
		require.True(t, unlimited.allow([]byte("alice")))
	}
}

// TestParentDroppedTellsWhereTheDropIs covers issue VL-25: a reservation that read
// from a dropped transaction is refused with the index of the drop entry, so that
// the gateway can wait for its replica to apply the drop before endorsing again
func TestParentDroppedTellsWhereTheDropIs(t *testing.T) {
	l := newShardLog(7, 0)
	now := time.Unix(1000, 0)
	_, err := l.reserve(l.position(), res("parent", nil, writes("a")), now)
	require.NoError(t, err)
	require.Equal(t, []string{"parent"}, l.drop("parent"))
	dropAt := l.position().GetIndex()

	child := res("child", []string{"a"}, writes("b"))
	child.parents = []string{"parent"}
	_, err = l.reserve(pos(7, 1), child, now)
	require.ErrorIs(t, err, ErrParentDropped)
	var pe *ParentDroppedError
	require.ErrorAs(t, err, &pe)
	require.Equal(t, dropAt, pe.Index)

	// endorsed again at the drop, the transaction no longer reads from the parent
	_, err = l.reserve(pos(7, dropAt), res("child", []string{"a"}, writes("b")), now)
	require.NoError(t, err)
}
