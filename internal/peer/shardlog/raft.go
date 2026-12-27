/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"sync"
	"time"

	cb "github.com/hyperledger/fabric-protos-go-apiv2/common"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/pkg/errors"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// RaftConfig configures the Raft mode of a shard's candidates
type RaftConfig struct {
	// DataDir holds each group's write-ahead log and snapshots; empty keeps them
	// in memory only, which is safe only if a member never restarts (tests)
	DataDir string
	// TickInterval is Raft's clock; zero means 100 ms
	TickInterval time.Duration
	// ElectionTicks and HeartbeatTicks are Raft's election and heartbeat timeouts,
	// in ticks; zero means 10 and 1
	ElectionTicks  int
	HeartbeatTicks int
	// SnapshotEntries is how many applied Raft entries trigger a snapshot that
	// compacts the Raft log; zero means 10000
	SnapshotEntries uint64
	// MaxInflightMsgs and MaxSizePerMsg bound the appends in flight to one member;
	// zero means 256 and 1 MiB
	MaxInflightMsgs int
	MaxSizePerMsg   uint64
}

func (c RaftConfig) withDefaults() RaftConfig {
	if c.TickInterval == 0 {
		c.TickInterval = 100 * time.Millisecond
	}
	if c.ElectionTicks == 0 {
		c.ElectionTicks = 10
	}
	if c.HeartbeatTicks == 0 {
		c.HeartbeatTicks = 1
	}
	if c.SnapshotEntries == 0 {
		c.SnapshotEntries = 10000
	}
	if c.MaxInflightMsgs == 0 {
		c.MaxInflightMsgs = 256
	}
	if c.MaxSizePerMsg == 0 {
		c.MaxSizePerMsg = 1 << 20
	}
	return c
}

func (c RaftConfig) validate() error {
	if c.TickInterval < 0 || c.ElectionTicks < 0 || c.HeartbeatTicks < 0 || c.MaxInflightMsgs < 0 {
		return errors.New("shard log raft: timeouts and bounds must not be negative")
	}
	d := c.withDefaults()
	if d.ElectionTicks <= d.HeartbeatTicks {
		return errors.Errorf("shard log raft: electionTicks (%d) must exceed heartbeatTicks (%d)", d.ElectionTicks, d.HeartbeatTicks)
	}
	return nil
}

// raftMessenger delivers a group's Raft messages to the other members. It must
// not block: Raft tolerates lost messages, not a stalled loop.
type raftMessenger interface {
	send(g *raftShard, msgs []*raftpb.Message)
}

// raftShard is this member's part of one shard's Raft group: the Raft node, its
// storage, and the shard log its committed commands are applied to
type raftShard struct {
	key     shardKey
	id      uint64 // Raft node ID: candidate index + 1
	members []uint64
	log     *shardLog
	node    raft.Node
	store   *raftStorage
	net     raftMessenger
	conf    RaftConfig
	ledgers Ledgers
	now     func() time.Time

	// owned by the run loop
	applied   uint64
	snapIndex uint64
	confState *raftpb.ConfState

	mu       sync.Mutex
	lead     uint64        // the leader this member knows of; 0 for none
	term     uint64        // the term in which this member leads
	ready    bool          // leading, and every entry of earlier terms is applied
	readyCh  chan struct{} // closed when ready; replaced when leadership ends
	noLeader chan struct{} // closed while no leader is known; replaced when one is
	waiters  map[uint64]chan applyResult
	duties   context.CancelFunc // the leader's goroutines
	stopped  bool
}

// newRaftShard starts this member's Raft node for a shard. With storage that
// held a write-ahead log the node restarts from it (and from snapshot, if any);
// otherwise it starts a new group of members.
func newRaftShard(key shardKey, id uint64, members []uint64, log *shardLog, store *raftStorage, snapshot *raftpb.Snapshot,
	restart bool, net raftMessenger, conf RaftConfig, ledgers Ledgers,
) (*raftShard, error) {
	conf = conf.withDefaults()
	g := &raftShard{
		key: key, id: id, members: members, log: log, store: store, net: net, conf: conf, ledgers: ledgers, now: time.Now,
		readyCh: make(chan struct{}), noLeader: make(chan struct{}), waiters: make(map[uint64]chan applyResult),
	}
	close(g.noLeader) // no leader is known yet
	log.raft = g
	if snapshot != nil && !raft.IsEmptySnap(snapshot) {
		st := &shardlogpb.RaftState{}
		if err := proto.Unmarshal(snapshot.GetData(), st); err != nil {
			return nil, errors.Wrap(err, "malformed shard log snapshot")
		}
		if err := log.restore(st, g.now()); err != nil {
			return nil, err
		}
		g.applied = snapshot.GetMetadata().GetIndex()
		g.snapIndex = g.applied
		g.confState = snapshot.GetMetadata().GetConfState()
	}
	rc := &raft.Config{
		ID:                        id,
		ElectionTick:              conf.ElectionTicks,
		HeartbeatTick:             conf.HeartbeatTicks,
		Storage:                   store.ram,
		Applied:                   g.applied,
		MaxSizePerMsg:             conf.MaxSizePerMsg,
		MaxInflightMsgs:           conf.MaxInflightMsgs,
		MaxUncommittedEntriesSize: 1 << 30,
		CheckQuorum:               true, // a leader cut off from a majority steps down (issue R-13)
		PreVote:                   true, // a member that was cut off does not depose a working leader
		DisableProposalForwarding: true, // only the leader proposes, and only for itself
		Logger:                    raftLogger{},
	}
	last, _ := store.ram.LastIndex()
	if restart && (last > 0 || g.applied > 0) {
		g.node = raft.RestartNode(rc)
	} else {
		peers := make([]raft.Peer, 0, len(members))
		for _, m := range members {
			peers = append(peers, raft.Peer{ID: m})
		}
		g.node = raft.StartNode(rc, peers)
	}
	return g, nil
}

// run drives the Raft node until ctx is done
func (g *raftShard) run(ctx context.Context) {
	ticker := time.NewTicker(g.conf.TickInterval)
	defer ticker.Stop()
	defer g.stop()
	for {
		select {
		case <-ticker.C:
			g.node.Tick()
		case rd := <-g.node.Ready():
			if err := g.handle(ctx, rd); err != nil {
				logger.Errorw("Shard log raft member stopped", "channel", g.key.channel, "shard", g.key.shard, "error", err)
				return
			}
			g.node.Advance()
		case <-ctx.Done():
			return
		}
	}
}

func (g *raftShard) stop() {
	g.node.Stop()
	g.mu.Lock()
	g.stopped = true
	g.leaderLostLocked(0)
	g.mu.Unlock()
	if err := g.store.close(); err != nil {
		logger.Warnw("Closing the shard log raft storage", "error", err)
	}
	g.log.close()
}

// handle processes one Ready: persist, then send, then apply (the order etcd raft
// requires of a member that is not using asynchronous storage writes)
func (g *raftShard) handle(ctx context.Context, rd raft.Ready) error {
	if err := g.store.save(rd.HardState, rd.Entries, rd.Snapshot); err != nil {
		return err
	}
	if !raft.IsEmptySnap(rd.Snapshot) {
		st := &shardlogpb.RaftState{}
		if err := proto.Unmarshal(rd.Snapshot.GetData(), st); err != nil {
			return errors.Wrap(err, "malformed shard log snapshot")
		}
		if err := g.log.restore(st, g.now()); err != nil {
			return err
		}
		g.applied = rd.Snapshot.GetMetadata().GetIndex()
		g.snapIndex = g.applied
		g.confState = rd.Snapshot.GetMetadata().GetConfState()
		logger.Infow("Shard log raft member restored from a snapshot", "channel", g.key.channel, "shard", g.key.shard, "index", g.applied)
	}
	if len(rd.Messages) > 0 {
		g.net.send(g, rd.Messages)
	}
	if rd.SoftState != nil {
		g.leadership(ctx, rd.SoftState)
	}
	if err := g.apply(rd.CommittedEntries); err != nil {
		return err
	}
	if g.applied-g.snapIndex >= g.conf.SnapshotEntries && g.confState != nil {
		data, err := proto.Marshal(g.log.state())
		if err != nil {
			return err
		}
		if err := g.store.takeSnapshot(g.applied, g.confState, data); err != nil {
			return err
		}
		g.snapIndex = g.applied
	}
	return nil
}

// apply applies committed entries to the shard log and answers their proposers
func (g *raftShard) apply(entries []*raftpb.Entry) error {
	for _, e := range entries {
		if e.GetIndex() <= g.applied {
			continue
		}
		switch e.GetType() {
		case raftpb.EntryNormal:
			g.applyNormal(e)
		case raftpb.EntryConfChange:
			cc := &raftpb.ConfChange{}
			if err := proto.Unmarshal(e.GetData(), cc); err != nil {
				return errors.Wrap(err, "malformed raft configuration change")
			}
			g.confState = g.node.ApplyConfChange(cc)
		case raftpb.EntryConfChangeV2:
			cc := &raftpb.ConfChangeV2{}
			if err := proto.Unmarshal(e.GetData(), cc); err != nil {
				return errors.Wrap(err, "malformed raft configuration change")
			}
			g.confState = g.node.ApplyConfChange(cc)
		}
		g.applied = e.GetIndex()
	}
	return nil
}

func (g *raftShard) applyNormal(e *raftpb.Entry) {
	g.mu.Lock()
	leading, term := g.lead == g.id, g.term
	g.mu.Unlock()
	if len(e.GetData()) == 0 {
		// the empty entry a leader appends when its term starts: once it is applied,
		// so is everything committed before, and the leader may serve (issue R-14)
		if leading && e.GetTerm() == term {
			g.mu.Lock()
			if !g.ready && g.lead == g.id && g.term == term {
				g.ready = true
				close(g.readyCh)
			}
			g.mu.Unlock()
		}
		return
	}
	cmd := &shardlogpb.RaftCommand{}
	if err := proto.Unmarshal(e.GetData(), cmd); err != nil {
		// every member skips the same malformed entry
		logger.Errorw("Skipping a malformed shard log command", "channel", g.key.channel, "shard", g.key.shard, "raftIndex", e.GetIndex(), "error", err)
		return
	}
	res := g.log.applyCommand(cmd, g.now())
	if r := cmd.GetReserve(); r != nil && res.err == nil && leading && e.GetTerm() < term {
		// proposed by an earlier leader and committed under this one
		g.log.markInherited(r.GetTxId())
	}
	if id := cmd.GetRequestId(); id != 0 {
		g.mu.Lock()
		ch := g.waiters[id]
		delete(g.waiters, id)
		g.mu.Unlock()
		if ch != nil {
			ch <- res
		}
	}
}

// leadership follows the leader this member knows of: it starts the leader's
// duties when this member becomes the leader and ends them when it stops
func (g *raftShard) leadership(ctx context.Context, ss *raft.SoftState) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if ss.Lead == g.lead {
		return
	}
	if g.lead == g.id {
		logger.Infow("No longer leading shard", "channel", g.key.channel, "shard", g.key.shard, "term", g.term, "newLeader", ss.Lead)
	}
	g.leaderLostLocked(ss.Lead)
	if ss.Lead == 0 {
		return
	}
	select {
	case <-g.noLeader:
		g.noLeader = make(chan struct{})
	default:
	}
	if ss.Lead == g.id {
		g.term = g.node.Status().GetTerm()
		n := g.log.inherit(g.now())
		dctx, cancel := context.WithCancel(ctx)
		g.duties = cancel
		readyCh := g.readyCh
		go g.lead_(dctx, readyCh, n)
	}
}

// leaderLostLocked ends this member's leadership, if it led, and records lead as
// the leader it knows of now
func (g *raftShard) leaderLostLocked(lead uint64) {
	if g.duties != nil {
		g.duties()
		g.duties = nil
	}
	if g.ready {
		g.readyCh = make(chan struct{})
	}
	g.ready = false
	for id, ch := range g.waiters {
		ch <- applyResult{err: status.Errorf(codes.Unavailable, "%s any more: the raft leadership changed", ErrNotLeader)}
		delete(g.waiters, id)
	}
	g.lead = lead
	if lead == 0 {
		select {
		case <-g.noLeader:
		default:
			close(g.noLeader)
		}
	}
}

// lead_ runs the leader's duties until ctx is done: once every earlier entry is
// applied, it fixes the epoch if the group has none, then resolves the outcomes
// of committed blocks from where the log left off (issue R-07)
func (g *raftShard) lead_(ctx context.Context, readyCh <-chan struct{}, inherited int) {
	select {
	case <-readyCh:
	case <-ctx.Done():
		return
	}
	for g.log.currentEpoch() == 0 {
		if err := g.proposeInit(ctx); err != nil {
			logger.Debugw("Cannot fix the shard log epoch yet", "channel", g.key.channel, "shard", g.key.shard, "error", err)
		}
		if g.log.waitEpoch(ctx, g.conf.TickInterval*time.Duration(g.conf.ElectionTicks)) && ctx.Err() == nil {
			break
		}
		if ctx.Err() != nil {
			return
		}
	}
	g.mu.Lock()
	term := g.term
	g.mu.Unlock()
	logger.Infow("Leading shard", "channel", g.key.channel, "shard", g.key.shard, "epoch", g.log.currentEpoch(), "raftTerm", term, "inherited", inherited)
	g.resolveOutcomes(ctx)
}

// proposeInit proposes the group's epoch, starting at the local ledger's height
func (g *raftShard) proposeInit(ctx context.Context) error {
	height, err := ledgerHeight(g.ledgers, g.key.channel)
	if err != nil {
		return err
	}
	epoch, err := newEpoch()
	if err != nil {
		return err
	}
	g.proposeAsync(&shardlogpb.RaftCommand{Kind: &shardlogpb.RaftCommand_Init{Init: &shardlogpb.RaftInit{Epoch: epoch, FromBlock: height}}})
	return nil
}

// resolveOutcomes reads the blocks this member commits, from the first block the
// log has not resolved, and proposes their outcomes, until ctx is done
func (g *raftShard) resolveOutcomes(ctx context.Context) {
	retry := g.conf.TickInterval * time.Duration(g.conf.ElectionTicks)
	for ctx.Err() == nil {
		err := g.readBlocks(ctx, g.log.firstUnresolvedBlock())
		if ctx.Err() != nil {
			return
		}
		logger.Debugw("Commit outcomes not available; retrying", "channel", g.key.channel, "error", err)
		select {
		case <-time.After(retry):
		case <-ctx.Done():
			return
		}
	}
}

func (g *raftShard) readBlocks(ctx context.Context, from uint64) error {
	l, err := g.ledgers.Ledger(g.key.channel)
	if err != nil {
		return err
	}
	itr, err := l.GetBlocksIterator(from)
	if err != nil {
		return err
	}
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-ctx.Done():
		case <-stop:
		}
		itr.Close()
	}()
	for {
		result, err := itr.Next()
		if err != nil {
			return err
		}
		block, ok := result.(*cb.Block)
		if !ok || block == nil {
			return errors.New("block iterator closed")
		}
		outcomes := blockOutcomes(block)
		if len(outcomes) == 0 {
			continue
		}
		resolve := &shardlogpb.RaftResolve{BlockNumber: block.GetHeader().GetNumber()}
		for _, o := range outcomes {
			resolve.Outcomes = append(resolve.Outcomes, &shardlogpb.RaftOutcome{TxId: o.txID, Valid: o.valid})
		}
		g.proposeAsync(&shardlogpb.RaftCommand{Kind: &shardlogpb.RaftCommand_Resolve{Resolve: resolve}})
	}
}

// writable reports whether this member may serve writes: it leads, and has
// applied every entry committed before its term
func (g *raftShard) writable() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.ready && !g.stopped
}

// leader returns the leader this member knows of, as a candidate index
func (g *raftShard) leader() (uint32, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.lead == 0 || g.stopped {
		return 0, false
	}
	return uint32(g.lead - 1), true
}

// leaderLost returns a channel that is closed while no leader is known
func (g *raftShard) leaderLost() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.noLeader
}

// propose proposes cmd and waits until it is applied here, ctx is done, or this
// member stops leading
func (g *raftShard) propose(ctx context.Context, cmd *shardlogpb.RaftCommand) applyResult {
	id, err := requestID()
	if err != nil {
		return applyResult{err: err}
	}
	cmd.RequestId = id
	data, err := proto.Marshal(cmd)
	if err != nil {
		return applyResult{err: err}
	}
	ch := make(chan applyResult, 1)
	g.mu.Lock()
	if !g.ready || g.stopped {
		g.mu.Unlock()
		return applyResult{err: status.Errorf(codes.Unavailable, "%s: shard %s of channel %s", ErrNotLeader, g.key.shard, g.key.channel)}
	}
	g.waiters[id] = ch
	g.mu.Unlock()
	forget := func() {
		g.mu.Lock()
		delete(g.waiters, id)
		g.mu.Unlock()
	}
	if err := g.node.Propose(ctx, data); err != nil {
		forget()
		return applyResult{err: status.Errorf(codes.Unavailable, "the raft leader did not accept the proposal: %s", err)}
	}
	select {
	case res := <-ch:
		return res
	case <-ctx.Done():
		forget()
		return applyResult{err: status.FromContextError(ctx.Err()).Err()}
	}
}

// proposeAsync proposes cmd without waiting for it; a lost proposal is proposed
// again by whoever needs it (expiry and outcome reading run again)
func (g *raftShard) proposeAsync(cmd *shardlogpb.RaftCommand) {
	if !g.writable() {
		return
	}
	data, err := proto.Marshal(cmd)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), g.conf.TickInterval*time.Duration(g.conf.ElectionTicks))
	defer cancel()
	if err := g.node.Propose(ctx, data); err != nil {
		logger.Debugw("Shard log raft proposal not accepted", "channel", g.key.channel, "shard", g.key.shard, "error", err)
	}
}

// proposeDrop proposes to drop a reservation and its pending descendants
func (g *raftShard) proposeDrop(txIDs ...string) {
	if len(txIDs) == 0 {
		return
	}
	go g.proposeAsync(&shardlogpb.RaftCommand{Kind: &shardlogpb.RaftCommand_Drop{Drop: &shardlogpb.Drop{TxIds: txIDs}}})
}

// step hands a message from another member to the Raft node
func (g *raftShard) step(ctx context.Context, m *raftpb.Message) error {
	return g.node.Step(ctx, m)
}

func requestID() (uint64, error) {
	for {
		var b [8]byte
		if _, err := crand.Read(b[:]); err != nil {
			return 0, err
		}
		if id := binary.BigEndian.Uint64(b[:]); id != 0 {
			return id, nil
		}
	}
}

// raftLogger sends etcd raft's log to the shard log's logger
type raftLogger struct{}

func (raftLogger) Debug(v ...any)                   { logger.Debug(v...) }
func (raftLogger) Debugf(format string, v ...any)   { logger.Debugf(format, v...) }
func (raftLogger) Error(v ...any)                   { logger.Error(v...) }
func (raftLogger) Errorf(format string, v ...any)   { logger.Errorf(format, v...) }
func (raftLogger) Info(v ...any)                    { logger.Debug(v...) }
func (raftLogger) Infof(format string, v ...any)    { logger.Debugf(format, v...) }
func (raftLogger) Warning(v ...any)                 { logger.Warn(v...) }
func (raftLogger) Warningf(format string, v ...any) { logger.Warnf(format, v...) }
func (raftLogger) Fatal(v ...any)                   { logger.Fatal(v...) }
func (raftLogger) Fatalf(format string, v ...any)   { logger.Fatalf(format, v...) }
func (raftLogger) Panic(v ...any)                   { logger.Panic(v...) }
func (raftLogger) Panicf(format string, v ...any)   { logger.Panicf(format, v...) }
