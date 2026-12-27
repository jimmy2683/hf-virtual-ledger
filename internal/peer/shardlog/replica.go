/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"context"
	"io"
	"sync"
	"time"

	"github.com/hyperledger/fabric/core/ledger/speculative"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/pkg/errors"
)

// EntryStream delivers log entries in order
type EntryStream interface {
	Recv() (*shardlogpb.LogEntry, error)
}

// Source subscribes to a shard log. Entries arrive from index from of epoch, or,
// when epoch is not current, from a snapshot of the current epoch.
type Source interface {
	Subscribe(ctx context.Context, channel, shard string, epoch, from uint64) (EntryStream, error)
}

// Replica keeps a speculative overlay per replicated shard and serves views of
// it to the endorser. It implements endorser.SpeculationViewProvider.
type Replica struct {
	mu      sync.RWMutex
	shards  map[shardKey]*replicaShard
	ledgers Ledgers
}

type replicaShard struct {
	mu           sync.RWMutex
	epoch        uint64 // 0 until the first entry arrives
	overlay      *speculative.Overlay
	epochChanged chan struct{} // closed and replaced when epoch changes
	// subscribed is true while a subscription to the leader is open. Without one,
	// the overlay may hold reservations that no one will drop or commit any more,
	// for example after the leader failed.
	subscribed bool
}

func (rs *replicaShard) setSubscribed(subscribed bool) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	rs.subscribed = subscribed
}

// isSubscribed reports whether a subscription to the leader is open
func (rs *replicaShard) isSubscribed() bool {
	rs.mu.RLock()
	defer rs.mu.RUnlock()
	return rs.subscribed
}

// heightPollInterval is how often a view waiting for the local ledger checks its height
const heightPollInterval = 10 * time.Millisecond

// NewReplica returns a Replica with no shards. Views of a log index after a
// commit entry wait until the local ledger, from ledgers, has that block.
func NewReplica(ledgers Ledgers) *Replica {
	return &Replica{shards: make(map[shardKey]*replicaShard), ledgers: ledgers}
}

func (r *Replica) shard(channel, shard string, create bool) *replicaShard {
	key := shardKey{channel, shard}
	r.mu.RLock()
	rs, ok := r.shards[key]
	r.mu.RUnlock()
	if ok || !create {
		return rs
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if rs, ok = r.shards[key]; !ok {
		rs = &replicaShard{overlay: speculative.NewOverlay(), epochChanged: make(chan struct{})}
		r.shards[key] = rs
	}
	return rs
}

// position returns the epoch and the last applied index
func (rs *replicaShard) position() (uint64, uint64) {
	rs.mu.RLock()
	defer rs.mu.RUnlock()
	return rs.epoch, rs.overlay.AppliedIndex()
}

// apply applies the next log entry; entries must be contiguous within an epoch
func (rs *replicaShard) apply(e *shardlogpb.LogEntry) error {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	pos := e.GetPosition()
	if pos.GetEpoch() == 0 {
		return errors.New("log entry without epoch")
	}
	if snap := e.GetSnapshot(); snap != nil {
		return rs.restoreLocked(pos, snap)
	}
	if pos.GetEpoch() != rs.epoch {
		// the sequencer restarted: everything known so far belongs to an older log
		rs.setEpochLocked(pos.GetEpoch(), speculative.NewOverlay())
	}
	if want := rs.overlay.AppliedIndex() + 1; pos.GetIndex() != want {
		return errors.Errorf("log entry %d received while expecting %d", pos.GetIndex(), want)
	}
	switch kind := e.GetKind().(type) {
	case *shardlogpb.LogEntry_Reserve:
		return rs.overlay.ApplyReserve(pos.GetIndex(), kind.Reserve.GetTxId(), overlayWrites(kind.Reserve))
	case *shardlogpb.LogEntry_Drop:
		return rs.overlay.ApplyDrop(pos.GetIndex(), kind.Drop.GetTxIds()...)
	case *shardlogpb.LogEntry_Commit:
		return rs.overlay.ApplyCommit(pos.GetIndex(), kind.Commit.GetBlockNumber(), kind.Commit.GetTxIds()...)
	case *shardlogpb.LogEntry_Horizon:
		return rs.overlay.ApplyHorizon(pos.GetIndex(), kind.Horizon.GetIndex())
	default:
		return errors.Errorf("log entry %d has no known kind", pos.GetIndex())
	}
}

func (rs *replicaShard) setEpochLocked(epoch uint64, overlay *speculative.Overlay) {
	rs.overlay = overlay
	if epoch != rs.epoch {
		rs.epoch = epoch
		close(rs.epochChanged)
		rs.epochChanged = make(chan struct{})
	}
}

// restoreLocked replaces the overlay with the state a snapshot at pos describes
func (rs *replicaShard) restoreLocked(pos *shardlogpb.Position, snap *shardlogpb.Snapshot) error {
	if pos.GetEpoch() == rs.epoch && pos.GetIndex() <= rs.overlay.AppliedIndex() {
		return errors.Errorf("snapshot at %d received after entry %d", pos.GetIndex(), rs.overlay.AppliedIndex())
	}
	reserves := make([]speculative.Reserved, 0, len(snap.GetReserves()))
	for _, e := range snap.GetReserves() {
		reserve := e.GetReserve()
		if reserve == nil || e.GetPosition().GetEpoch() != pos.GetEpoch() {
			return errors.Errorf("snapshot at %d carries an entry that is not a reservation of its epoch", pos.GetIndex())
		}
		reserves = append(reserves, speculative.Reserved{
			Index:    e.GetPosition().GetIndex(),
			Producer: reserve.GetTxId(),
			Writes:   overlayWrites(reserve),
		})
	}
	overlay, err := speculative.RestoreOverlay(pos.GetIndex(), snap.GetHorizon(), snap.GetRequiredHeight(), reserves)
	if err != nil {
		return errors.WithMessagef(err, "snapshot at %d", pos.GetIndex())
	}
	rs.setEpochLocked(pos.GetEpoch(), overlay)
	return nil
}

func overlayWrites(r *shardlogpb.Reserve) []speculative.Write {
	writes := make([]speculative.Write, 0, len(r.GetWrites()))
	for _, w := range r.GetWrites() {
		writes = append(writes, speculative.Write{
			Namespace: w.GetNamespace(),
			Key:       w.GetKey(),
			Value:     w.GetValue(),
			IsDelete:  w.GetIsDelete(),
		})
	}
	return writes
}

// Track registers a shard this replica serves, before its replication starts, so
// that views of it are waited for rather than refused as not replicated while the
// replicating goroutine has yet to run
func (r *Replica) Track(channel, shard string) {
	r.shard(channel, shard, true)
}

// Replicate subscribes to a shard log through source and applies its entries until
// ctx is done, resubscribing after errors with the given delay
func (r *Replica) Replicate(ctx context.Context, source Source, channel, shard string, retryDelay time.Duration) {
	rs := r.shard(channel, shard, true)
	for ctx.Err() == nil {
		epoch, applied := rs.position()
		// a context per attempt, so that an abandoned subscription is torn down
		attemptCtx, cancel := context.WithCancel(ctx)
		stream, err := source.Subscribe(attemptCtx, channel, shard, epoch, applied+1)
		if err == nil {
			rs.setSubscribed(true)
			err = r.consume(rs, stream, channel, shard)
			rs.setSubscribed(false)
		}
		cancel()
		if ctx.Err() != nil {
			return
		}
		logger.Warnw("Shard log subscription interrupted; retrying", "channel", channel, "shard", shard, "error", err)
		select {
		case <-time.After(retryDelay):
		case <-ctx.Done():
			return
		}
	}
}

func (r *Replica) consume(rs *replicaShard, stream EntryStream, channel, shard string) error {
	for {
		e, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return errors.New("stream closed")
		}
		if err != nil {
			return err
		}
		if err := rs.apply(e); err != nil {
			return err
		}
		if snap := e.GetSnapshot(); snap != nil && (e.GetPosition().GetIndex() > 0 || len(snap.GetReserves()) > 0) {
			logger.Infow("Shard log replica restored from a snapshot", "channel", channel, "shard", shard,
				"index", e.GetPosition().GetIndex(), "horizon", snap.GetHorizon(), "reservations", len(snap.GetReserves()))
		}
	}
}

// ViewAt implements endorser.SpeculationViewProvider. It waits until the replica
// is in epoch and has applied index, and the local ledger has every block that a
// commit entry up to index refers to, or until ctx is done.
func (r *Replica) ViewAt(ctx context.Context, channel, shard string, epoch, index uint64) (speculative.View, error) {
	rs := r.shard(channel, shard, false)
	if rs == nil {
		return nil, errors.Errorf("shard %s of channel %s is not replicated by this peer", shard, channel)
	}
	for {
		rs.mu.RLock()
		currentEpoch, overlay, epochChanged := rs.epoch, rs.overlay, rs.epochChanged
		rs.mu.RUnlock()
		if index == 0 {
			// the empty prefix of every log, whatever its epoch: no speculative
			// writes are visible. A replica learns the epoch from its first entry,
			// so before the first reservation it cannot match one.
			return overlay.ViewAt(0)
		}
		if currentEpoch != epoch {
			// the replica has not caught up with a sequencer restart yet, or the
			// hint is from an older epoch: wait for the next epoch change
			select {
			case <-epochChanged:
				continue
			case <-ctx.Done():
				return nil, errors.Errorf("shard log replica is in epoch %d, not %d", currentEpoch, epoch)
			}
		}
		if err := overlay.WaitFor(ctx, index); err != nil {
			return nil, err
		}
		rs.mu.RLock()
		unchanged := rs.overlay == overlay
		rs.mu.RUnlock()
		if !unchanged {
			return nil, errors.Errorf("the shard log replica was reset (new epoch or snapshot) while waiting for index %d", index)
		}
		if err := r.waitForHeight(ctx, channel, overlay.RequiredHeight(index)); err != nil {
			return nil, errors.WithMessagef(err, "shard log index %d", index)
		}
		return overlay.ViewAt(index)
	}
}

// waitApplied waits until the replica of a shard has applied pos, has moved to
// another epoch after reaching pos's epoch, or ctx is done
func (r *Replica) waitApplied(ctx context.Context, channel, shard string, pos *shardlogpb.Position) {
	rs := r.shard(channel, shard, false)
	if rs == nil {
		return
	}
	for {
		rs.mu.RLock()
		epoch, overlay, epochChanged := rs.epoch, rs.overlay, rs.epochChanged
		rs.mu.RUnlock()
		if epoch == pos.GetEpoch() {
			_ = overlay.WaitFor(ctx, pos.GetIndex())
			return
		}
		select {
		case <-epochChanged:
		case <-ctx.Done():
			return
		}
	}
}

// waitForHeight waits until the local ledger of channel has at least height blocks
func (r *Replica) waitForHeight(ctx context.Context, channel string, height uint64) error {
	if height == 0 {
		return nil
	}
	for {
		current, err := ledgerHeight(r.ledgers, channel)
		if err != nil {
			return err
		}
		if current >= height {
			return nil
		}
		select {
		case <-time.After(heightPollInterval):
		case <-ctx.Done():
			return errors.Errorf("local ledger height %d is below the required %d", current, height)
		}
	}
}
