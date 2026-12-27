/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"cmp"
	"context"
	"crypto/sha256"
	"slices"
	"time"

	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/pkg/errors"
)

// The Raft mode's state machine. A Raft leader proposes commands; every member
// applies the committed ones, in log order, to its own shardLog. Applying reads
// neither the clock (except to start the leader-local timers of a reservation,
// which never reach the log), nor the ledger, nor map iteration order, so members
// that applied the same commands hold the same entries at the same positions.
// A refused reservation appends nothing: shard-log indices count accepted entries
// only, and never Raft indices (issue R-03).

// applyResult is what applying a command produced, for the request that proposed it
type applyResult struct {
	pos *shardlogpb.Position
	err error
}

// creatorHash is what a Raft-mode reservation keeps of its creator: a Confirm
// must come from the same identity, and a hash is all a check needs
func creatorHash(creator []byte) []byte {
	h := sha256.Sum256(creator)
	return h[:]
}

// applyCommand applies one committed command at now (used only for the timers of a
// new reservation)
func (l *shardLog) applyCommand(cmd *shardlogpb.RaftCommand, now time.Time) applyResult {
	switch kind := cmd.GetKind().(type) {
	case *shardlogpb.RaftCommand_Init:
		l.applyInit(kind.Init)
		return applyResult{}
	case *shardlogpb.RaftCommand_Reserve:
		pos, err := l.reserve(kind.Reserve.GetSnapshot(), reservationOf(kind.Reserve), now)
		return applyResult{pos: pos, err: err}
	case *shardlogpb.RaftCommand_Drop:
		l.drop(kind.Drop.GetTxIds()...)
		return applyResult{}
	case *shardlogpb.RaftCommand_Resolve:
		l.applyResolve(kind.Resolve)
		return applyResult{}
	case *shardlogpb.RaftCommand_Horizon:
		l.applyHorizon(kind.Horizon.GetIndex())
		return applyResult{}
	default:
		return applyResult{err: errors.New("raft command of no known kind")}
	}
}

// reservationOf is the reservation a Raft command asks for; its creator is the
// creator's hash
func reservationOf(r *shardlogpb.RaftReserve) *reservation {
	return &reservation{
		txID:     r.GetTxId(),
		creator:  r.GetCreatorHash(),
		readKeys: r.GetReadKeys(),
		writes:   r.GetWrites(),
		parents:  r.GetParents(),
		prpHash:  r.GetPrpHash(),
	}
}

// reserveCommand is the command that asks for r, simulated at snapshot
func reserveCommand(snapshot *shardlogpb.Position, r *reservation) *shardlogpb.RaftCommand {
	return &shardlogpb.RaftCommand{Kind: &shardlogpb.RaftCommand_Reserve{Reserve: &shardlogpb.RaftReserve{
		Snapshot:    snapshot,
		TxId:        r.txID,
		Writes:      r.writes,
		ReadKeys:    r.readKeys,
		Parents:     r.parents,
		CreatorHash: creatorHash(r.creator),
		PrpHash:     r.prpHash,
	}}}
}

// applyInit fixes the epoch, once: a later Init, proposed by a leader that had not
// yet applied the first, changes nothing
func (l *shardLog) applyInit(init *shardlogpb.RaftInit) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.epoch != 0 || init.GetEpoch() == 0 {
		return
	}
	l.epoch = init.GetEpoch()
	l.nextBlock = init.GetFromBlock()
	close(l.grown) // subscribers waiting for an epoch
	l.grown = make(chan struct{})
}

// applyResolve records a block's outcomes and that blocks before it need not be
// read again. Resolving a block twice changes nothing the second time.
func (l *shardLog) applyResolve(r *shardlogpb.RaftResolve) {
	outcomes := make([]txOutcome, 0, len(r.GetOutcomes()))
	for _, o := range r.GetOutcomes() {
		outcomes = append(outcomes, txOutcome{txID: o.GetTxId(), valid: o.GetValid()})
	}
	l.resolveBlock(r.GetBlockNumber(), outcomes)
	l.mu.Lock()
	l.nextBlock = max(l.nextBlock, r.GetBlockNumber()+1)
	l.mu.Unlock()
}

// applyHorizon moves the horizon to h if it may move there: above the horizon, at
// most the tail, and with something other than a horizon appended since the last
// one. The leader chose h from its clock; whether it applies depends only on the log.
func (l *shardLog) applyHorizon(h uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.epoch == 0 || h <= l.horizon || h > l.tailLocked() || l.lastNonHorizon < l.horizon {
		return
	}
	l.setHorizonLocked(h)
}

// expireRoots returns, in log order, the pending reservations that advanceHorizon's
// sibling expire would drop at now, without dropping them: a Raft leader proposes
// their drop instead
func (l *shardLog) expireRoots(now time.Time, ttl, commitTimeout time.Duration) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var roots []*reservationState
	for _, r := range l.pending {
		switch {
		case r.ackedAt.IsZero() && !r.isConfirmed() && now.Sub(r.reservedAt) > ttl:
			roots = append(roots, r)
		case !r.ackedAt.IsZero() && now.Sub(r.ackedAt) > commitTimeout:
			roots = append(roots, r)
		}
	}
	slices.SortFunc(roots, func(a, b *reservationState) int { return cmp.Compare(a.index, b.index) })
	ids := make([]string, 0, len(roots))
	for _, r := range roots {
		ids = append(ids, r.txID)
	}
	return ids
}

// horizonCandidate records the tail at now and returns the horizon advanceHorizon
// would set, without setting it, or zero
func (l *shardLog) horizonCandidate(now time.Time, retention time.Duration) uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.samples = append(l.samples, tailSample{at: now, tail: l.tailLocked()})
	var candidate uint64
	for len(l.samples) > 0 && now.Sub(l.samples[0].at) >= retention {
		candidate = l.samples[0].tail
		l.samples = l.samples[1:]
	}
	if candidate <= l.horizon || l.lastNonHorizon < l.horizon {
		return 0
	}
	return candidate
}

// inherit restarts, at now, the leader-local timers of every pending reservation
// and marks them inherited: this member has just become the leader, and what the
// earlier leader confirmed, submitted or was acknowledged is not replicated
// (issue R-06). A confirmed transaction does not wait for an inherited parent's
// submission; the parent's client retries its Confirm here.
func (l *shardLog) inherit(now time.Time) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, r := range l.pending {
		r.inherited = true
		r.reservedAt = now
		r.ackedAt = time.Time{}
	}
	return len(l.pending)
}

// state returns the applied state as a Raft snapshot (issue R-09)
func (l *shardLog) state() *shardlogpb.RaftState {
	l.mu.Lock()
	defer l.mu.Unlock()
	st := &shardlogpb.RaftState{
		Epoch:          l.epoch,
		NextBlock:      l.nextBlock,
		Base:           l.base,
		Horizon:        l.horizon,
		BaseHeight:     l.baseHeight,
		LastNonHorizon: l.lastNonHorizon,
		Entries:        slices.Clone(l.entries),
		Carried:        slices.Clone(l.carried),
		LastWrite:      make(map[string]uint64, len(l.lastWrite)),
		Retained:       l.retained,
	}
	for k, v := range l.lastWrite {
		st.LastWrite[k] = v
	}
	rs := make([]*reservationState, 0, len(l.reserved))
	for _, r := range l.reserved {
		rs = append(rs, r)
	}
	slices.SortFunc(rs, func(a, b *reservationState) int { return cmp.Compare(a.index, b.index) })
	for _, r := range rs {
		st.Reservations = append(st.Reservations, &shardlogpb.RaftReservation{
			TxId:        r.txID,
			Index:       r.index,
			CreatorHash: r.creator,
			PrpHash:     r.prpHash,
			Parents:     r.parents,
			Outcome:     uint32(r.outcome),
			ResolvedAt:  r.resolvedAt,
			Children:    r.children,
		})
	}
	return st
}

// restore replaces the log's state with st, at now (the timers of its pending
// reservations start then). Subscribers behind the restored log's first entry
// receive a snapshot next.
func (l *shardLog) restore(st *shardlogpb.RaftState, now time.Time) error {
	if st.GetBase() == 0 {
		return errors.New("raft state without a base index")
	}
	reserved := make(map[string]*reservationState, len(st.GetReservations()))
	pending := make(map[string]*reservationState)
	for _, r := range st.GetReservations() {
		o := outcome(r.GetOutcome())
		if o != outcomePending && o != outcomeCommitted && o != outcomeDropped {
			return errors.Errorf("reservation %s has an unknown outcome %d", r.GetTxId(), r.GetOutcome())
		}
		rs := &reservationState{
			txID:       r.GetTxId(),
			index:      r.GetIndex(),
			creator:    r.GetCreatorHash(),
			prpHash:    r.GetPrpHash(),
			parents:    r.GetParents(),
			reservedAt: now,
			outcome:    o,
			resolvedAt: r.GetResolvedAt(),
			children:   r.GetChildren(),
			inherited:  true,
			submitted:  make(chan struct{}),
			resolved:   make(chan struct{}),
		}
		if o == outcomePending {
			pending[rs.txID] = rs
		} else {
			close(rs.resolved)
			// resolved before this member restored it: nothing will submit it here
			if o == outcomeDropped {
				rs.settle(dropErr(rs.txID))
			} else {
				rs.settle(nil)
			}
		}
		reserved[rs.txID] = rs
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	// a restored reservation that was pending here and resolved in st releases its waiters
	for id, old := range l.pending {
		if r := reserved[id]; r == nil || r.outcome != outcomePending {
			old.setOutcomeLocked(outcomeDropped)
			old.settle(dropErr(id))
		}
	}
	l.epoch = st.GetEpoch()
	l.nextBlock = st.GetNextBlock()
	l.base = st.GetBase()
	l.horizon = st.GetHorizon()
	l.baseHeight = st.GetBaseHeight()
	l.lastNonHorizon = st.GetLastNonHorizon()
	l.entries = slices.Clone(st.GetEntries())
	l.carried = slices.Clone(st.GetCarried())
	l.lastWrite = make(map[string]uint64, len(st.GetLastWrite()))
	for k, v := range st.GetLastWrite() {
		l.lastWrite[k] = v
	}
	l.reserved = reserved
	l.pending = pending
	l.retained = st.GetRetained()
	l.samples = nil
	close(l.grown)
	l.grown = make(chan struct{})
	return nil
}

// currentEpoch returns the log's epoch; zero until a Raft group fixed it
func (l *shardLog) currentEpoch() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.epoch
}

// waitEpoch waits up to timeout for the log to have an epoch, and reports whether it has
func (l *shardLog) waitEpoch(ctx context.Context, timeout time.Duration) bool {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		l.mu.Lock()
		epoch, grown := l.epoch, l.grown
		l.mu.Unlock()
		if epoch != 0 {
			return true
		}
		select {
		case <-grown:
		case <-timer.C:
			return false
		case <-ctx.Done():
			return false
		}
	}
}

// firstUnresolvedBlock is the first block whose outcomes the log has not resolved
func (l *shardLog) firstUnresolvedBlock() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.nextBlock
}

// markInherited marks a reservation as reserved under an earlier leader
func (l *shardLog) markInherited(txID string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if r := l.reserved[txID]; r != nil {
		r.inherited = true
	}
}
