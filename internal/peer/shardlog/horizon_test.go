/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/hyperledger/fabric/core/ledger/speculative"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
)

// advance makes l's horizon the tail as of now, through two samples a retention apart
func advance(l *shardLog, now *time.Time) uint64 {
	l.advanceHorizon(*now, time.Minute)
	*now = now.Add(time.Minute)
	return l.advanceHorizon(*now, time.Minute)
}

func kinds(entries []*shardlogpb.LogEntry) []string {
	var out []string
	for _, e := range entries {
		var k string
		switch {
		case e.GetReserve() != nil:
			k = "reserve:" + e.GetReserve().GetTxId()
		case e.GetDrop() != nil:
			k = fmt.Sprintf("drop:%v", e.GetDrop().GetTxIds())
		case e.GetCommit() != nil:
			k = fmt.Sprintf("commit:%v", e.GetCommit().GetTxIds())
		case e.GetHorizon() != nil:
			k = fmt.Sprintf("horizon:%d", e.GetHorizon().GetIndex())
		case e.GetSnapshot() != nil:
			k = fmt.Sprintf("snapshot:h%d,height%d,%v", e.GetSnapshot().GetHorizon(), e.GetSnapshot().GetRequiredHeight(), kinds(e.GetSnapshot().GetReserves()))
		}
		out = append(out, fmt.Sprintf("%d=%s", e.GetPosition().GetIndex(), k))
	}
	return out
}

func TestHorizonTruncatesAndCollects(t *testing.T) {
	l := newShardLog(7, 0)
	now := time.Unix(1000, 0)
	_, err := l.reserve(pos(7, 0), res("tx1", nil, writes("a")), now)
	require.NoError(t, err)
	_, err = l.reserve(pos(7, 1), res("tx2", nil, writes("b")), now)
	require.NoError(t, err)
	_, err = l.reserve(pos(7, 2), res("tx3", nil, writes("c")), now)
	require.NoError(t, err)
	l.resolveBlock(5, []txOutcome{{"tx1", true}})
	l.drop("tx2")

	require.Equal(t, uint64(0), l.advanceHorizon(now, time.Minute), "nothing is a retention old yet")
	now = now.Add(time.Minute)
	require.Equal(t, uint64(5), l.advanceHorizon(now, time.Minute))

	// tx1 was committed before the horizon and is forgotten; tx2 was dropped at
	// it and tx3 is pending, so their reservations are carried
	require.Equal(t, logSize{entries: 2, carried: 2, reserved: 2, pending: 1, lastWrite: 0, samples: 1, bytes: recountRetained(l)}, l.size())
	require.Equal(t, 2*(int64(len("tx2"))+writesBytes(writes("b"))), l.size().bytes, "tx1 is forgotten; the carried tx2 and tx3 remain")
	entries, _ := l.entriesFrom(1)
	require.Equal(t, []string{
		"4=snapshot:h5,height6,[2=reserve:tx2 3=reserve:tx3]",
		"5=drop:[tx2]",
		"6=horizon:5",
	}, kinds(entries))
	entries, _ = l.entriesFrom(5)
	require.Equal(t, []string{"5=drop:[tx2]", "6=horizon:5"}, kinds(entries), "no snapshot for a subscriber at the base")
	entries, _ = l.entriesFrom(7)
	require.Empty(t, entries)

	// reservations simulated before the horizon are refused
	_, err = l.reserve(pos(7, 4), res("tx4", nil, nil), now)
	require.ErrorIs(t, err, ErrBelowHorizon)
	_, err = l.reserve(pos(7, 5), res("tx4", []string{"a", "b"}, writes("a")), now)
	require.NoError(t, err, "keys written before the horizon do not conflict")

	// the next horizon forgets tx2, and keeps carrying tx3 while it is pending
	require.Equal(t, uint64(7), advance(l, &now))
	entries, _ = l.entriesFrom(1)
	require.Equal(t, []string{"6=snapshot:h7,height6,[3=reserve:tx3]", "7=reserve:tx4", "8=horizon:7"}, kinds(entries))
	require.Nil(t, l.lookup("tx2"))
	require.NotNil(t, l.lookup("tx3"))

	// an idle log stops appending horizons
	require.Equal(t, uint64(8), advance(l, &now))
	require.Equal(t, uint64(0), advance(l, &now))
	require.Equal(t, uint64(0), advance(l, &now))
	require.Equal(t, uint64(9), l.position().GetIndex())
}

func TestHorizonForgetsResolvedIDs(t *testing.T) {
	l := newShardLog(7, 0)
	now := time.Unix(1000, 0)
	_, err := l.reserve(pos(7, 0), res("tx1", nil, writes("a")), now)
	require.NoError(t, err)
	l.drop("tx1")
	_, err = l.reserve(pos(7, 2), res("tx2", nil, writes("b")), now)
	require.NoError(t, err)
	_, err = l.reserve(pos(7, 3), res("tx1", nil, nil), now)
	require.ErrorIs(t, err, ErrDuplicate, "a resolved ID is remembered while views can see it")

	// once it was resolved before the horizon, the ID may be reserved again, and
	// a later snapshot carries the new reservation only
	require.Equal(t, uint64(3), advance(l, &now))
	_, err = l.reserve(pos(7, 4), res("tx1", nil, writes("c")), now)
	require.NoError(t, err)
	_, err = l.reserve(pos(7, 5), res("tx3", nil, writes("d")), now)
	require.NoError(t, err)
	require.Equal(t, uint64(6), advance(l, &now))
	entries, _ := l.entriesFrom(1)
	require.Equal(t, []string{"5=snapshot:h6,height0,[3=reserve:tx2 5=reserve:tx1]", "6=reserve:tx3", "7=horizon:6"}, kinds(entries))
}

func TestMaxLiveReservations(t *testing.T) {
	l := newShardLog(7, 2)
	now := time.Unix(1000, 0)
	_, err := l.reserve(pos(7, 0), res("tx1", nil, nil), now)
	require.NoError(t, err)
	_, err = l.reserve(pos(7, 1), res("tx2", nil, nil), now)
	require.NoError(t, err)
	_, err = l.reserve(pos(7, 2), res("tx3", nil, nil), now)
	require.ErrorIs(t, err, ErrTooManyReservations)
	l.resolveBlock(1, []txOutcome{{"tx1", true}})
	_, err = l.reserve(pos(7, 3), res("tx3", nil, nil), now)
	require.NoError(t, err, "a resolved reservation frees its place")

	f := newSequencerFixture(t, SequencerConfig{MaxLiveReservations: 1})
	reserveTx(t, f, pos(f.seq.epoch, 0), "alice", writeKey("a"))
	req, _ := f.reserveRequest(t, pos(f.seq.epoch, 1), "bob", writeKey("b"))
	_, err = f.seq.Reserve(context.Background(), req)
	requireCode(t, err, codes.ResourceExhausted)
}

func TestReserveBelowHorizonIsFailedPrecondition(t *testing.T) {
	f := newSequencerFixture(t, SequencerConfig{})
	reserveTx(t, f, pos(f.seq.epoch, 0), "alice", writeKey("a"))
	now := time.Unix(1000, 0)
	advance(f.log(), &now)
	req, _ := f.reserveRequest(t, pos(f.seq.epoch, 0), "bob", writeKey("b"))
	_, err := f.seq.Reserve(context.Background(), req)
	requireCode(t, err, codes.FailedPrecondition)
}

func TestReplicaRestoresFromSnapshot(t *testing.T) {
	r := NewReplica(&stubLedgers{})
	rs := r.shard(testChannel, testShard, true)
	changed := rs.epochChanged
	snapshot := &shardlogpb.LogEntry{Position: pos(7, 4), Kind: &shardlogpb.LogEntry_Snapshot{Snapshot: &shardlogpb.Snapshot{
		Horizon: 5, Reserves: []*shardlogpb.LogEntry{reserveEntry(7, 2, "tx2", "a", "2")},
	}}}
	require.NoError(t, rs.apply(snapshot))
	select {
	case <-changed:
	default:
		t.Fatal("restoring a new epoch did not signal an epoch change")
	}
	require.NoError(t, rs.apply(reserveEntry(7, 5, "tx5", "b", "5")))
	v, err := r.ViewAt(context.Background(), testChannel, testShard, 7, 5)
	require.NoError(t, err)
	requireView(t, v, "a", "2", "tx2")
	requireView(t, v, "b", "5", "tx5")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err = r.ViewAt(ctx, testChannel, testShard, 7, 4)
	require.ErrorContains(t, err, "below the horizon")

	// a snapshot of the same epoch must be newer than what is applied
	require.ErrorContains(t, rs.apply(snapshot), "snapshot at 4 received after entry 5")
	bad := &shardlogpb.LogEntry{Position: pos(7, 9), Kind: &shardlogpb.LogEntry_Snapshot{Snapshot: &shardlogpb.Snapshot{
		Horizon: 10, Reserves: []*shardlogpb.LogEntry{{Position: pos(7, 3), Kind: &shardlogpb.LogEntry_Drop{Drop: &shardlogpb.Drop{}}}},
	}}}
	require.ErrorContains(t, rs.apply(bad), "not a reservation of its epoch")
	bad.GetSnapshot().Reserves = []*shardlogpb.LogEntry{reserveEntry(6, 3, "tx3", "a", "3")}
	require.ErrorContains(t, rs.apply(bad), "not a reservation of its epoch")
	bad.GetSnapshot().Reserves = nil
	bad.GetSnapshot().Horizon = 11
	require.ErrorContains(t, rs.apply(bad), "horizon 11 is beyond its index 9")

	// a newer snapshot of the same epoch replaces the overlay
	require.NoError(t, rs.apply(&shardlogpb.LogEntry{Position: pos(7, 9), Kind: &shardlogpb.LogEntry_Snapshot{Snapshot: &shardlogpb.Snapshot{Horizon: 10, RequiredHeight: 3}}}))
	require.Equal(t, uint64(9), rs.overlay.AppliedIndex())
	require.Equal(t, uint64(3), rs.overlay.RequiredHeight(9))
}

// applyAll applies entries to rs and fails the test on an error
func applyAll(t *testing.T, rs *replicaShard, entries []*shardlogpb.LogEntry) {
	t.Helper()
	for _, e := range entries {
		require.NoError(t, rs.apply(e), "entry %v", kinds([]*shardlogpb.LogEntry{e}))
	}
}

func newReplicaShard() *replicaShard {
	return &replicaShard{overlay: speculative.NewOverlay(), epochChanged: make(chan struct{})}
}

// requireSameViews checks that a and b serve the same views, or refuse the same
// ones, at every index between from and tail
func requireSameViews(t *testing.T, a, b *replicaShard, from, tail uint64, keys []string) {
	t.Helper()
	require.Equal(t, a.overlay.AppliedIndex(), b.overlay.AppliedIndex())
	for i := from; i <= tail; i++ {
		va, errA := a.overlay.ViewAt(i)
		vb, errB := b.overlay.ViewAt(i)
		require.Equal(t, errA == nil, errB == nil, "index %d: %v / %v", i, errA, errB)
		if errA != nil {
			continue
		}
		require.Equal(t, a.overlay.RequiredHeight(i), b.overlay.RequiredHeight(i), "required height at %d", i)
		for _, k := range keys {
			ea, okA := va.Get(testShard, k)
			eb, okB := vb.Get(testShard, k)
			require.Equal(t, okA, okB, "key %s at %d", k, i)
			require.Equal(t, ea, eb, "key %s at %d", k, i)
		}
		// views in use keep what they can see (VL-12): release them, as endorsers do
		va.Release()
		vb.Release()
	}
}

// TestRestoredReplicaServesTheSameViews checks, over random logs, that a replica
// restored from a snapshot serves the same views at and after the horizon as a
// replica that applied every entry
func TestRestoredReplicaServesTheSameViews(t *testing.T) {
	keys := []string{"a", "b", "c", "d", "e", "f"}
	meaningful := 0 // comparisons after a horizon, with carried reservations
	for seed := range uint64(60) {
		t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, 1))
			l := newShardLog(7, 0)
			now := time.Unix(1000, 0)
			full := newReplicaShard()
			block := uint64(1)
			var txIDs []string
			n := 0
			for range 250 {
				switch op := rng.IntN(10); {
				case op < 5:
					// a reservation, sometimes reading from a recent one
					n++
					txID := fmt.Sprintf("tx%d", n)
					r := res(txID, nil, writes(keys[rng.IntN(len(keys))], keys[rng.IntN(len(keys))]))
					if len(txIDs) > 0 && rng.IntN(2) == 0 {
						r.parents = []string{txIDs[len(txIDs)-1-rng.IntN(min(3, len(txIDs)))]}
					}
					if _, err := l.reserve(l.position(), r, now); err == nil {
						txIDs = append(txIDs, txID)
					}
				case op < 7 && len(txIDs) > 0:
					// a block with a few outcomes
					var outcomes []txOutcome
					for range 1 + rng.IntN(3) {
						outcomes = append(outcomes, txOutcome{txIDs[rng.IntN(len(txIDs))], rng.IntN(4) != 0})
					}
					l.resolveBlock(block, outcomes)
					block += uint64(rng.IntN(3))
				case op < 8 && len(txIDs) > 0:
					l.drop(txIDs[rng.IntN(len(txIDs))])
				default:
					now = now.Add(time.Duration(rng.IntN(40)) * time.Second)
					l.advanceHorizon(now, time.Minute)
				}
				// the incremental byte count always equals a recount (VL-04)
				require.Equal(t, recountRetained(l), l.size().bytes, "retained bytes")
				// the full replica keeps up after every step
				entries, _ := l.entriesFrom(full.overlay.AppliedIndex() + 1)
				require.True(t, len(entries) == 0 || entries[0].GetSnapshot() == nil, "a replica that keeps up never needs a snapshot")
				applyAll(t, full, entries)

				if rng.IntN(25) == 0 {
					restored := newReplicaShard()
					entries, _ := l.entriesFrom(1)
					applyAll(t, restored, entries)
					if len(entries) > 0 && len(entries[0].GetSnapshot().GetReserves()) > 0 {
						meaningful++
					}
					tail := l.position().GetIndex()
					requireSameViews(t, full, restored, max(l.horizon, 1), tail, keys)
					// both refuse what is below the horizon
					if l.horizon > 1 {
						_, err := restored.overlay.ViewAt(l.horizon - 1)
						require.Error(t, err)
						_, err = full.overlay.ViewAt(l.horizon - 1)
						require.Error(t, err)
					}
				}
			}
			// what the full replica holds is no more than what views after its
			// horizon can see, plus pending reservations
			size := full.overlay.Size()
			require.LessOrEqual(t, size.Resolved, len(l.entries)*len(keys), "resolved producers are bounded by the retained log")
			require.True(t, slices.IsSorted(txIDsByIndex(l)), "sanity")
		})
	}
	t.Logf("%d comparisons of a restored replica with carried reservations", meaningful)
	require.Greater(t, meaningful, 50, "the random logs must exercise snapshots that carry reservations")
}

// txIDsByIndex returns the indices of the carried and retained entries, in the
// order the log holds them
func txIDsByIndex(l *shardLog) []uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []uint64
	for _, e := range append(slices.Clone(l.carried), l.entries...) {
		out = append(out, e.GetPosition().GetIndex())
	}
	return out
}
