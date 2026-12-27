/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"context"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"sync"
	"testing"
	"time"

	pb "github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// raftMemNet delivers Raft messages between the members of a test group, in order
// per receiver, and can cut members off
type raftMemNet struct {
	mu      sync.Mutex
	inboxes map[uint64]chan *raftpb.Message
	groups  map[uint64]*raftShard
	cut     map[uint64]bool // members whose messages, both ways, are lost
}

func newRaftMemNet() *raftMemNet {
	return &raftMemNet{inboxes: map[uint64]chan *raftpb.Message{}, groups: map[uint64]*raftShard{}, cut: map[uint64]bool{}}
}

// attach makes g reachable; its inbox is drained until ctx is done
func (n *raftMemNet) attach(ctx context.Context, g *raftShard) {
	inbox := make(chan *raftpb.Message, 4096)
	n.mu.Lock()
	n.inboxes[g.id], n.groups[g.id] = inbox, g
	n.mu.Unlock()
	go func() {
		for {
			select {
			case m := <-inbox:
				_ = g.step(ctx, m)
			case <-ctx.Done():
				return
			}
		}
	}()
}

func (n *raftMemNet) setCut(id uint64, cut bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cut[id] = cut
}

func (n *raftMemNet) send(_ *raftShard, msgs []*raftpb.Message) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, m := range msgs {
		inbox := n.inboxes[m.GetTo()]
		if inbox == nil || n.cut[m.GetFrom()] || n.cut[m.GetTo()] || n.groups[m.GetTo()] == nil {
			continue
		}
		select {
		case inbox <- proto.Clone(m).(*raftpb.Message):
		default: // lost, as on a congested network
		}
	}
}

// raftCluster is a test group of members sharing one stub ledger
type raftCluster struct {
	t       *testing.T
	net     *raftMemNet
	conf    RaftConfig
	ledger  *stubBlockLedger
	ledgers *stubLedgers
	disk    bool
	dirs    []string
	members []*raftMember
}

type raftMember struct {
	g      *raftShard
	cancel context.CancelFunc
	done   chan struct{}
}

var raftTestShard = shardKey{"ch", "cc"}

func newRaftCluster(t *testing.T, n int, disk bool) *raftCluster {
	c := &raftCluster{
		t:      t,
		net:    newRaftMemNet(),
		conf:   RaftConfig{TickInterval: 10 * time.Millisecond, ElectionTicks: 10, HeartbeatTicks: 1, SnapshotEntries: 10000},
		ledger: newStubBlockLedger(3),
		disk:   disk,
	}
	c.ledgers = &stubLedgers{}
	c.ledgers.join(raftTestShard.channel, c.ledger)
	for i := range n {
		c.dirs = append(c.dirs, filepath.Join(t.TempDir(), fmt.Sprintf("m%d", i+1)))
		c.members = append(c.members, nil)
	}
	t.Cleanup(func() {
		for i := range c.members {
			c.stop(i)
		}
	})
	return c
}

func (c *raftCluster) ids() []uint64 {
	var ids []uint64
	for i := range c.members {
		ids = append(ids, uint64(i)+1)
	}
	return ids
}

// start starts member i, from its directory if the cluster keeps state on disk
func (c *raftCluster) start(i int) {
	c.t.Helper()
	var store *raftStorage
	var snapshot *raftpb.Snapshot
	restart := false
	if c.disk {
		var err error
		store, snapshot, restart, err = openRaftStorage(c.dirs[i], 4)
		require.NoError(c.t, err)
	} else {
		store = newMemoryRaftStorage()
	}
	l := newShardLog(0, 0)
	g, err := newRaftShard(raftTestShard, uint64(i)+1, c.ids(), l, store, snapshot, restart, c.net, c.conf, c.ledgers)
	require.NoError(c.t, err)
	ctx, cancel := context.WithCancel(context.Background())
	c.net.attach(ctx, g)
	m := &raftMember{g: g, cancel: cancel, done: make(chan struct{})}
	c.members[i] = m
	go func() {
		defer close(m.done)
		g.run(ctx)
	}()
}

func (c *raftCluster) startAll() {
	for i := range c.members {
		c.start(i)
	}
}

// stop stops member i, as a crash would: nothing is flushed beyond what Raft
// already persisted
func (c *raftCluster) stop(i int) {
	m := c.members[i]
	if m == nil {
		return
	}
	m.cancel()
	<-m.done
	c.net.mu.Lock()
	delete(c.net.groups, m.g.id)
	c.net.mu.Unlock()
	c.members[i] = nil
}

// leader waits for a member that serves writes in an epoch, other than not
func (c *raftCluster) leader(not ...int) int {
	c.t.Helper()
	found := -1
	require.Eventually(c.t, func() bool {
		for i, m := range c.members {
			if m == nil || (len(not) > 0 && i == not[0]) {
				continue
			}
			if m.g.writable() && m.g.log.currentEpoch() != 0 {
				found = i
				return true
			}
		}
		return false
	}, 10*time.Second, 5*time.Millisecond, "no leader")
	return found
}

func (c *raftCluster) reserve(i int, txID string, snapshot uint64, parents ...string) applyResult {
	l := c.members[i].g.log
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return c.members[i].g.propose(ctx, reserveCommand(&shardlogpb.Position{Epoch: l.currentEpoch(), Index: snapshot}, &reservation{
		txID:    txID,
		creator: []byte("client"),
		writes:  []*shardlogpb.Write{{Namespace: "cc", Key: txID, Value: []byte(txID)}},
		parents: parents,
		prpHash: []byte{1},
	}))
}

// converged waits until every running member holds the same state as member i
func (c *raftCluster) converged(i int) {
	c.t.Helper()
	require.Eventually(c.t, func() bool {
		want := c.members[i].g.log.state()
		for _, m := range c.members {
			if m != nil && !proto.Equal(want, m.g.log.state()) {
				return false
			}
		}
		return true
	}, 10*time.Second, 10*time.Millisecond, "members did not converge")
}

func TestRaftGroupReplicatesTheLog(t *testing.T) {
	c := newRaftCluster(t, 3, false)
	c.startAll()
	l := c.leader()
	epoch := c.members[l].g.log.currentEpoch()
	require.NotZero(t, epoch)
	for i := range 20 {
		res := c.reserve(l, fmt.Sprintf("t%d", i), 0)
		require.NoError(t, res.err)
		require.Equal(t, uint64(i+1), res.pos.GetIndex(), "shard-log indices are contiguous")
		require.Equal(t, epoch, res.pos.GetEpoch())
	}
	// a refused reservation takes no index
	res := c.reserve(l, "t3", 0)
	require.ErrorIs(t, res.err, ErrDuplicate)
	require.NoError(t, c.reserve(l, "t20", 0).err)
	c.converged(l)
	entries, _ := c.members[(l+1)%3].g.log.entriesFrom(1)
	require.Len(t, entries, 21)
	require.Equal(t, uint64(21), entries[20].GetPosition().GetIndex())

	// a follower serves no writes
	f := (l + 1) % 3
	require.False(t, c.members[f].g.writable())
	res = c.reserve(f, "x", 0)
	require.Equal(t, codes.Unavailable, status.Code(res.err))
}

// Phase 7c's gate, in the small: the leader fails in the middle of a chain; the
// new leader has the log, the epoch and the pending reservations, the chain goes
// on at the next index, and no member's view moves back
func TestRaftGroupFailsOverWarm(t *testing.T) {
	c := newRaftCluster(t, 3, false)
	c.startAll()
	l := c.leader()
	epoch := c.members[l].g.log.currentEpoch()
	var last uint64
	parent := ""
	for i := range 10 {
		res := c.reserve(l, fmt.Sprintf("a%d", i), last, parentsOf(parent)...)
		require.NoError(t, res.err)
		last, parent = res.pos.GetIndex(), fmt.Sprintf("a%d", i)
	}
	c.converged(l)
	c.stop(l)
	l2 := c.leader(l)
	g2 := c.members[l2].g
	require.Equal(t, epoch, g2.log.currentEpoch(), "the epoch survives the leader")
	r := g2.log.lookup("a9")
	require.NotNil(t, r, "pending reservations survive the leader")
	require.True(t, g2.log.isInherited(r))
	require.True(t, g2.log.matchesCreator(r, []byte("client")), "a Confirm can be checked by the new leader")
	res := c.reserve(l2, "a10", last, "a9")
	require.NoError(t, res.err)
	require.Equal(t, last+1, res.pos.GetIndex(), "the chain continues at the next index")
	c.converged(l2)

	// the old leader comes back as a follower and catches up, without a reset
	c.start(l)
	c.converged(l2)
	require.Equal(t, epoch, c.members[l].g.log.currentEpoch())
}

func parentsOf(p string) []string {
	if p == "" {
		return nil
	}
	return []string{p}
}

// issue R-13: a leader cut off from the majority stops serving, the majority
// elects another, and after the partition heals every member holds the same log
func TestRaftGroupPartitionedLeaderStepsDown(t *testing.T) {
	c := newRaftCluster(t, 3, false)
	c.startAll()
	l := c.leader()
	require.NoError(t, c.reserve(l, "before", 0).err)
	c.converged(l)
	c.net.setCut(uint64(l)+1, true)
	require.Eventually(t, func() bool { return !c.members[l].g.writable() }, 5*time.Second, 5*time.Millisecond,
		"a leader without a quorum must step down (CheckQuorum)")
	res := c.reserve(l, "lost", 0)
	require.Equal(t, codes.Unavailable, status.Code(res.err))
	l2 := c.leader(l)
	res = c.reserve(l2, "after", 0)
	require.NoError(t, res.err)
	require.Equal(t, uint64(2), res.pos.GetIndex())
	c.net.setCut(uint64(l)+1, false)
	c.converged(l2)
	require.Nil(t, c.members[l].g.log.lookup("lost"), "nothing the cut-off leader proposed was applied")
}

// issue R-16: with a majority down there is no leader, and nobody serves
func TestRaftGroupWithoutMajorityHasNoLeader(t *testing.T) {
	c := newRaftCluster(t, 3, false)
	c.startAll()
	l := c.leader()
	c.stop((l + 1) % 3)
	c.stop((l + 2) % 3)
	require.Eventually(t, func() bool {
		_, known := c.members[l].g.leader()
		return !c.members[l].g.writable() && !known
	}, 5*time.Second, 5*time.Millisecond)
	select {
	case <-c.members[l].g.leaderLost():
	default:
		t.Fatal("subscriptions must end while no leader is known")
	}
}

// issue R-08: members persist their log; a member restarted from disk catches up,
// and a group restarted entirely keeps its epoch and never reuses an index
func TestRaftGroupRestartsFromDisk(t *testing.T) {
	c := newRaftCluster(t, 3, true)
	c.startAll()
	l := c.leader()
	epoch := c.members[l].g.log.currentEpoch()
	for i := range 5 {
		require.NoError(t, c.reserve(l, fmt.Sprintf("a%d", i), 0).err)
	}
	f := (l + 1) % 3
	c.converged(l)
	c.stop(f)
	for i := range 5 {
		require.NoError(t, c.reserve(l, fmt.Sprintf("b%d", i), 0).err)
	}
	c.start(f)
	c.converged(l)

	for i := range c.members {
		c.stop(i)
	}
	c.startAll()
	l = c.leader()
	require.Equal(t, epoch, c.members[l].g.log.currentEpoch(), "a restarted group keeps its epoch")
	res := c.reserve(l, "c0", 0)
	require.NoError(t, res.err)
	require.Equal(t, uint64(11), res.pos.GetIndex(), "indices continue after a restart")
	c.converged(l)
}

// issue R-09: a member far behind is brought up to date with a snapshot of the
// applied log, and serves the same entries as the others
func TestRaftGroupCatchesUpFromASnapshot(t *testing.T) {
	c := newRaftCluster(t, 3, true)
	c.conf.SnapshotEntries = 8
	c.startAll()
	l := c.leader()
	f := (l + 1) % 3
	c.converged(l)
	c.stop(f)
	for i := range 60 {
		require.NoError(t, c.reserve(l, fmt.Sprintf("t%d", i), 0).err)
	}
	first, err := c.members[l].g.store.ram.FirstIndex()
	require.NoError(t, err)
	require.Greater(t, first, uint64(10), "the leader compacted its raft log")
	c.start(f)
	c.converged(l)
	we, _ := c.members[l].g.log.entriesFrom(0)
	ge, _ := c.members[f].g.log.entriesFrom(0)
	require.Equal(t, len(we), len(ge))
	for i := range we {
		require.True(t, proto.Equal(we[i], ge[i]))
	}
}

// issue R-07: the leader resolves block outcomes, and a new leader resumes from
// the first block the log has not resolved, including blocks committed while it
// was a follower
func TestRaftGroupResolvesOutcomesAcrossLeaders(t *testing.T) {
	c := newRaftCluster(t, 3, false)
	c.startAll()
	l := c.leader()
	require.NoError(t, c.reserve(l, "t1", 0).err)
	require.NoError(t, c.reserve(l, "t2", 0).err)
	c.ledger.commit(testBlock(endorserTx("t1", pb.TxValidationCode_VALID)))
	require.Eventually(t, func() bool {
		r := c.members[l].g.log.lookup("t1")
		return r != nil && c.members[l].g.log.outcomeOf(r) == outcomeCommitted
	}, 5*time.Second, 5*time.Millisecond)
	c.converged(l)
	c.stop(l)
	// committed while no leader serves
	c.ledger.commit(testBlock(endorserTx("t2", pb.TxValidationCode_MVCC_READ_CONFLICT)))
	l2 := c.leader(l)
	require.Eventually(t, func() bool {
		r := c.members[l2].g.log.lookup("t2")
		return r != nil && c.members[l2].g.log.outcomeOf(r) == outcomeDropped
	}, 5*time.Second, 5*time.Millisecond, "the new leader resolves blocks committed before it led")
	c.converged(l2)
}

// The gate of phase 7b: under random crashes, restarts and partitions, members
// never hold different entries at the same position, and no position is given to
// two reservations
func TestRaftGroupStaysConsistentUnderFaults(t *testing.T) {
	if testing.Short() {
		t.Skip("fault injection takes a while")
	}
	rng := newTestRand(11)
	c := newRaftCluster(t, 5, true)
	c.conf.SnapshotEntries = 25
	c.startAll()
	seen := map[uint64]*shardlogpb.LogEntry{} // position -> the entry every member must hold there
	granted := map[uint64]string{}            // index -> the reservation it was granted to
	var epoch uint64
	check := func() {
		for _, m := range c.members {
			if m == nil {
				continue
			}
			if e := m.g.log.currentEpoch(); e != 0 {
				if epoch == 0 {
					epoch = e
				}
				require.Equal(t, epoch, e, "the epoch never changes while some member keeps its state")
			}
			entries, _ := m.g.log.entriesFrom(0)
			for _, e := range entries {
				if e.GetSnapshot() != nil {
					continue
				}
				i := e.GetPosition().GetIndex()
				if prev, ok := seen[i]; ok {
					require.True(t, proto.Equal(prev, e), "members disagree at index %d", i)
				} else {
					seen[i] = e
				}
			}
		}
	}
	tx := 0
	faulty := func() int { // members stopped or cut off
		n := 0
		c.net.mu.Lock()
		defer c.net.mu.Unlock()
		for i, m := range c.members {
			if m == nil || c.net.cut[uint64(i)+1] {
				n++
			}
		}
		return n
	}
	for step := range 300 {
		switch r := rng.IntN(10); {
		case r < 8:
			for _, m := range c.members {
				if m == nil || !m.g.writable() {
					continue
				}
				for range 5 {
					id := fmt.Sprintf("t%d", tx)
					tx++
					ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
					res := m.g.propose(ctx, reserveCommand(&shardlogpb.Position{Epoch: m.g.log.currentEpoch()}, &reservation{
						txID: id, creator: []byte("c"), writes: []*shardlogpb.Write{{Namespace: "cc", Key: id}}, prpHash: []byte{1},
					}))
					cancel()
					if res.err == nil {
						if prev, ok := granted[res.pos.GetIndex()]; ok {
							t.Fatalf("step %d: index %d granted to %s and %s", step, res.pos.GetIndex(), prev, id)
						}
						granted[res.pos.GetIndex()] = id
					}
				}
				break
			}
		case r < 9:
			// crash or restart a member; at most two are faulty at once, mostly
			i := rng.IntN(len(c.members))
			switch {
			case c.members[i] == nil:
				c.start(i)
			case faulty() < 2 || rng.IntN(5) == 0:
				c.stop(i)
			}
		default:
			id := uint64(rng.IntN(len(c.members))) + 1
			c.net.mu.Lock()
			cut := c.net.cut[id]
			c.net.mu.Unlock()
			if cut || faulty() < 2 || rng.IntN(5) == 0 {
				c.net.setCut(id, !cut)
			}
		}
		time.Sleep(time.Duration(rng.IntN(20)) * time.Millisecond)
		check()
	}
	// heal everything: every member converges on one log holding every granted reservation
	for i := range c.members {
		c.net.setCut(uint64(i)+1, false)
		if c.members[i] == nil {
			c.start(i)
		}
	}
	l := c.leader()
	c.converged(l)
	check()
	for index, id := range granted {
		r := c.members[l].g.log.lookup(id)
		require.NotNil(t, r, "granted reservation %s was lost", id)
		require.Equal(t, index, r.index)
	}
	t.Logf("%d reservations granted, %d positions checked", len(granted), len(seen))
}

func newTestRand(seed uint64) *rand.Rand { return rand.New(rand.NewPCG(seed, 1)) }
