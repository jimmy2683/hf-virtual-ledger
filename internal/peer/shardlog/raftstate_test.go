/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// randomCommands returns n commands a Raft leader could propose for one shard:
// reservations at random positions of the log as it stands, with random reads,
// writes and parents, drops, block outcomes and horizons, after an Init. It
// applies them to a reference log as it goes, so that most positions are valid;
// some reservations are still refused (conflicts, duplicates, bounds), which is
// part of what must be applied alike everywhere.
func randomCommands(seed uint64, n int) []*shardlogpb.RaftCommand {
	rng := rand.New(rand.NewPCG(seed, 7))
	const epoch = 42
	keys := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o", "p"}
	ref := raftLog(30, 1<<20)
	cmds := []*shardlogpb.RaftCommand{{Kind: &shardlogpb.RaftCommand_Init{Init: &shardlogpb.RaftInit{Epoch: epoch, FromBlock: 5}}}}
	ref.applyCommand(cmds[0], time.Unix(0, 0))
	var txIDs []string
	block := uint64(5)
	pick := func(k int) []string {
		var out []string
		for range k {
			out = append(out, keys[rng.IntN(len(keys))])
		}
		return out
	}
	pending := func() []string {
		ref.mu.Lock()
		defer ref.mu.Unlock()
		var out []string
		for _, id := range txIDs {
			if ref.pending[id] != nil {
				out = append(out, id)
			}
		}
		return out
	}
	for i := range n {
		ref.mu.Lock()
		horizon, tail := ref.horizon, ref.tailLocked()
		ref.mu.Unlock()
		var cmd *shardlogpb.RaftCommand
		switch r := rng.IntN(10); {
		case r < 6:
			id := fmt.Sprintf("tx%d", i)
			if len(txIDs) > 0 && rng.IntN(20) == 0 {
				id = txIDs[rng.IntN(len(txIDs))] // a duplicate, refused
			}
			var writes []*shardlogpb.Write
			for _, k := range pick(1 + rng.IntN(2)) {
				writes = append(writes, &shardlogpb.Write{Namespace: "cc", Key: k, Value: []byte(id)})
			}
			var parents []string
			if p := pending(); len(p) > 0 && rng.IntN(2) == 0 {
				parents = []string{p[rng.IntN(len(p))]}
			} else if len(txIDs) > 0 && rng.IntN(4) == 0 {
				parents = []string{txIDs[rng.IntN(len(txIDs))]} // possibly dropped: refused
			}
			snap := horizon + rng.Uint64N(tail-horizon+1)
			if rng.IntN(10) == 0 {
				snap = tail + 1 + rng.Uint64N(3) // beyond the tail: refused
			}
			cmd = reserveCommand(&shardlogpb.Position{Epoch: epoch, Index: snap}, &reservation{
				txID: id, creator: []byte("creator"), readKeys: pick(rng.IntN(2)), writes: writes, parents: parents, prpHash: []byte{1},
			})
			txIDs = append(txIDs, id)
		case r < 7 && len(txIDs) > 0:
			victim := txIDs[rng.IntN(len(txIDs))]
			if p := pending(); len(p) > 0 && rng.IntN(3) > 0 {
				victim = p[rng.IntN(len(p))]
			}
			cmd = &shardlogpb.RaftCommand{Kind: &shardlogpb.RaftCommand_Drop{Drop: &shardlogpb.Drop{TxIds: []string{victim}}}}
		case r < 9 && len(txIDs) > 0:
			res := &shardlogpb.RaftResolve{BlockNumber: block}
			block++
			p := pending()
			for range 1 + rng.IntN(4) {
				id := txIDs[rng.IntN(len(txIDs))]
				if len(p) > 0 && rng.IntN(3) > 0 {
					id = p[rng.IntN(len(p))]
				}
				res.Outcomes = append(res.Outcomes, &shardlogpb.RaftOutcome{TxId: id, Valid: rng.IntN(3) > 0})
			}
			cmd = &shardlogpb.RaftCommand{Kind: &shardlogpb.RaftCommand_Resolve{Resolve: res}}
		default:
			cmd = &shardlogpb.RaftCommand{Kind: &shardlogpb.RaftCommand_Horizon{Horizon: &shardlogpb.Horizon{Index: horizon + rng.Uint64N(tail-horizon+3)}}}
		}
		ref.applyCommand(cmd, time.Unix(0, 0))
		cmds = append(cmds, cmd)
	}
	return cmds
}

// raftLog returns an empty log as a Raft member holds it
func raftLog(maxLive int, maxBytes int64) *shardLog {
	l := newShardLog(0, maxLive)
	l.maxBytes = maxBytes
	l.raft = &raftShard{} // marks the log as Raft-driven (creators are hashed)
	return l
}

// applyCommands applies cmds through a marshal round trip, as Raft delivers them, and
// returns the results
func applyCommands(t *testing.T, l *shardLog, cmds []*shardlogpb.RaftCommand, now time.Time) []applyResult {
	t.Helper()
	var out []applyResult
	for _, c := range cmds {
		b, err := proto.Marshal(c)
		require.NoError(t, err)
		got := &shardlogpb.RaftCommand{}
		require.NoError(t, proto.Unmarshal(b, got))
		out = append(out, l.applyCommand(got, now))
	}
	return out
}

func requireSameLog(t *testing.T, want, got *shardLog, msg string) {
	t.Helper()
	require.True(t, proto.Equal(want.state(), got.state()), "%s: states differ", msg)
	we, _ := want.entriesFrom(0)
	ge, _ := got.entriesFrom(0)
	require.Equal(t, len(we), len(ge), "%s: served entries", msg)
	for i := range we {
		require.True(t, proto.Equal(we[i], ge[i]), "%s: entry %d differs", msg, i)
	}
}

// The gate of phase 7a: the same commands applied on two members, at different
// times, give the same state and serve the same entries; a member restored from a
// snapshot of another and given the rest of the commands ends the same too
func TestRaftStateIsDeterministic(t *testing.T) {
	kinds := map[string]int{}
	defer func() {
		// the commands exercised every kind of entry, and refusals
		for _, k := range []string{"reserve", "drop", "commit", "horizon", "refused"} {
			require.Positive(t, kinds[k], "no %s in any sequence", k)
		}
		t.Logf("applied: %v", kinds)
	}()
	for seed := range uint64(40) {
		cmds := randomCommands(seed, 400)
		a, b := raftLog(30, 1<<20), raftLog(30, 1<<20)
		ra := applyCommands(t, a, cmds, time.Unix(1000, 0))
		rb := applyCommands(t, b, cmds, time.Unix(5000, 0)) // another clock changes nothing replicated
		for i := range ra {
			require.Equal(t, ra[i].pos.GetIndex(), rb[i].pos.GetIndex(), "seed %d command %d position", seed, i)
			require.Equal(t, ra[i].err == nil, rb[i].err == nil, "seed %d command %d outcome", seed, i)
		}
		requireSameLog(t, a, b, fmt.Sprintf("seed %d", seed))
		for i, r := range ra {
			if cmds[i].GetReserve() != nil && r.err != nil {
				kinds["refused"]++
			}
		}
		all, _ := a.entriesFrom(0)
		for _, e := range append(all, a.carried...) {
			switch {
			case e.GetReserve() != nil:
				kinds["reserve"]++
			case e.GetDrop() != nil:
				kinds["drop"]++
			case e.GetCommit() != nil:
				kinds["commit"]++
			case e.GetHorizon() != nil:
				kinds["horizon"]++
			}
		}
		kinds["horizons-moved"] += int(min(a.horizon, 1))

		// indices are contiguous: a refused reservation took none
		entries, _ := a.entriesFrom(a.base)
		for i, e := range entries {
			require.Equal(t, a.base+uint64(i), e.GetPosition().GetIndex(), "seed %d", seed)
			require.Equal(t, uint64(42), e.GetPosition().GetEpoch())
		}

		// snapshot equivalence (issue R-09)
		mid := len(cmds) / 2
		c := raftLog(30, 1<<20)
		applyCommands(t, c, cmds[:mid], time.Unix(1000, 0))
		data, err := proto.Marshal(c.state())
		require.NoError(t, err)
		st := &shardlogpb.RaftState{}
		require.NoError(t, proto.Unmarshal(data, st))
		d := raftLog(30, 1<<20)
		require.NoError(t, d.restore(st, time.Unix(9000, 0)))
		applyCommands(t, d, cmds[mid:], time.Unix(9000, 0))
		requireSameLog(t, a, d, fmt.Sprintf("seed %d restored", seed))
	}
}

func TestRaftStateIgnoresALaterInit(t *testing.T) {
	l := raftLog(0, 0)
	applyCommands(t, l, []*shardlogpb.RaftCommand{
		{Kind: &shardlogpb.RaftCommand_Init{Init: &shardlogpb.RaftInit{Epoch: 7, FromBlock: 3}}},
		{Kind: &shardlogpb.RaftCommand_Init{Init: &shardlogpb.RaftInit{Epoch: 9, FromBlock: 30}}},
	}, time.Now())
	require.Equal(t, uint64(7), l.currentEpoch())
	require.Equal(t, uint64(3), l.firstUnresolvedBlock())
}

func TestRaftStateRefusesBeforeInit(t *testing.T) {
	l := raftLog(0, 0)
	res := applyCommands(t, l, []*shardlogpb.RaftCommand{reserveCommand(&shardlogpb.Position{}, &reservation{txID: "t", writes: []*shardlogpb.Write{{Key: "k"}}})}, time.Now())
	require.Error(t, res[0].err)
	entries, _ := l.entriesFrom(1)
	require.Empty(t, entries)
}

func TestRaftStateResolveIsIdempotent(t *testing.T) {
	l := raftLog(0, 0)
	write := []*shardlogpb.Write{{Namespace: "cc", Key: "k", Value: []byte("v")}}
	resolve := &shardlogpb.RaftCommand{Kind: &shardlogpb.RaftCommand_Resolve{Resolve: &shardlogpb.RaftResolve{
		BlockNumber: 4, Outcomes: []*shardlogpb.RaftOutcome{{TxId: "t1", Valid: true}},
	}}}
	applyCommands(t, l, []*shardlogpb.RaftCommand{
		{Kind: &shardlogpb.RaftCommand_Init{Init: &shardlogpb.RaftInit{Epoch: 1, FromBlock: 4}}},
		reserveCommand(&shardlogpb.Position{Epoch: 1}, &reservation{txID: "t1", writes: write}),
		resolve, resolve, // a new leader may read a block again
	}, time.Now())
	entries, _ := l.entriesFrom(1)
	require.Len(t, entries, 2, "one reserve, one commit")
	require.NotNil(t, entries[1].GetCommit())
	require.Equal(t, uint64(5), l.firstUnresolvedBlock())
}

func TestRaftStateHashesCreators(t *testing.T) {
	l := raftLog(0, 0)
	applyCommands(t, l, []*shardlogpb.RaftCommand{
		{Kind: &shardlogpb.RaftCommand_Init{Init: &shardlogpb.RaftInit{Epoch: 1}}},
		reserveCommand(&shardlogpb.Position{Epoch: 1}, &reservation{txID: "t1", creator: []byte("alice"), writes: []*shardlogpb.Write{{Key: "k"}}}),
	}, time.Now())
	r := l.lookup("t1")
	require.NotNil(t, r)
	require.True(t, l.matchesCreator(r, []byte("alice")))
	require.False(t, l.matchesCreator(r, []byte("bob")))
}
