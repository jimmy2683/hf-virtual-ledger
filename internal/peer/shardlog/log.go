/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

// Package shardlog implements the Virtual Ledger shard log: a sequencer orders
// the reservations of each shard (a chaincode on a channel), and endorsers
// replicate the log into a speculative overlay. The log is only a hint: a wrong,
// lost or forged entry can make transactions abort at commit time, but cannot
// make the ledger inconsistent. See docs/virtual-ledger/DESIGN.md.
package shardlog

import (
	"bytes"
	"cmp"
	"slices"
	"sync"
	"time"

	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/pkg/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrConflict is returned when a reservation read a key that a later reservation
// in the log wrote: the transaction would fail validation at commit time
var ErrConflict = errors.New("a key read by the transaction was reserved by a later transaction")

// ConflictError is an ErrConflict that tells the index of the latest conflicting
// reservation: a transaction endorsed again at or after it no longer conflicts
// with it
type ConflictError struct {
	Index uint64
}

func (e *ConflictError) Error() string        { return ErrConflict.Error() }
func (e *ConflictError) Is(target error) bool { return target == ErrConflict }

// ErrParentDropped is returned when a reservation read from a transaction that was
// dropped: the transaction would fail validation at commit time
var ErrParentDropped = errors.New("the transaction read from a transaction that will not commit")

// ParentDroppedError is an ErrParentDropped that tells the index of the drop
// entry: a transaction endorsed again at or after it no longer reads the dropped
// transaction's writes
type ParentDroppedError struct {
	Index uint64
}

func (e *ParentDroppedError) Error() string        { return ErrParentDropped.Error() }
func (e *ParentDroppedError) Is(target error) bool { return target == ErrParentDropped }

// ErrEpoch is returned when a position refers to another epoch of the log
var ErrEpoch = errors.New("position is from another epoch of the shard log")

// ErrDuplicate is returned when a transaction is reserved twice
var ErrDuplicate = errors.New("transaction already reserved")

// ErrBelowHorizon is returned when a reservation was simulated at a position that
// is no longer served
var ErrBelowHorizon = errors.New("the snapshot is below the shard log's horizon; endorse the transaction again")

// ErrNotLeader is returned when this peer does not lead the shard
var ErrNotLeader = errors.New("this peer does not lead the shard")

// ErrTooManyReservations is returned when a shard has as many unresolved
// reservations as it may hold
var ErrTooManyReservations = errors.New("the shard log holds too many unresolved reservations")

// ErrLogFull is returned when a reservation would take a shard log above the
// bytes it may retain
var ErrLogFull = errors.New("the shard log holds as many bytes as it may retain")

// shardLog is the sequencer's log of one shard in one epoch. entries[i] has
// index base+i. The log lives in memory; a sequencer restart starts a new epoch.
type shardLog struct {
	mu        sync.Mutex
	epoch     uint64
	entries   []*shardlogpb.LogEntry
	lastWrite map[string]uint64            // key -> index of the latest reservation writing it
	reserved  map[string]*reservationState // transaction ID -> its reservation
	pending   map[string]*reservationState // the reservations that are not resolved yet
	grown     chan struct{}                // closed and replaced whenever entries are appended
	done      chan struct{}                // closed when this peer stops serving the log
	closeOnce sync.Once                    // closes done
	maxLive   int                          // bound on len(pending); zero means none
	maxBytes  int64                        // bound on retained; zero means none
	retained  int64                        // bytes held by reservation entries and reservation states

	// Views below the horizon are refused, so what only they could see is
	// forgotten: entries before base (which equals the horizon once it is set)
	// are dropped, except the reservations later views can still see.
	horizon        uint64
	base           uint64                 // index of entries[0]
	carried        []*shardlogpb.LogEntry // reserve entries before base still visible at or after it
	baseHeight     uint64                 // the ledger height views at base-1 need
	lastNonHorizon uint64                 // index of the last entry that is not a horizon
	samples        []tailSample           // the tail over time, to find the tail as of a retention ago

	// Raft mode: the members apply the same commands to their own logs
	raft      *raftShard // the group whose leader proposes this log's changes; nil in the other modes
	nextBlock uint64     // the first block whose outcomes are not yet resolved
}

// matchesCreator reports whether creator made reservation r: Raft-mode logs keep
// only the creator's hash
func (l *shardLog) matchesCreator(r *reservationState, creator []byte) bool {
	if l.raft != nil {
		return bytes.Equal(r.creator, creatorHash(creator))
	}
	return bytes.Equal(r.creator, creator)
}

// tailSample is the index of the last entry at a time
type tailSample struct {
	at   time.Time
	tail uint64
}

// outcome is what became of a reservation
type outcome int

const (
	outcomePending   outcome = iota // reserved, not yet committed or dropped
	outcomeCommitted                // committed valid; a commit entry hides it from later views
	outcomeDropped                  // will not commit; a drop entry hides it from later views
)

// reservationState tracks a reserved transaction until it is resolved
type reservationState struct {
	txID       string
	index      uint64
	creator    []byte
	prpHash    []byte   // SHA-256 of the endorsed proposal response payload
	parents    []string // producers of the transaction's speculative reads
	reservedAt time.Time

	// guarded by the shard log's mutex
	outcome    outcome
	inherited  bool      // Raft mode: reserved under an earlier leader; its submission is not known here
	resolvedAt uint64    // index of the entry that dropped or committed it
	children   []string  // pending reservations that read from this one, when they were reserved
	ackedAt    time.Time // when the ordering service acknowledged the broadcast

	mu        sync.Mutex
	confirmed bool
	once      sync.Once
	submitted chan struct{} // closed when the broadcast is acknowledged or has failed
	err       error         // the broadcast result, set before submitted is closed

	resolved chan struct{} // closed, under the shard log's mutex, once committed or dropped
}

// setOutcomeLocked records that the reservation was committed or dropped and
// releases those waiting for its resolution; the shard log's mutex must be held
func (r *reservationState) setOutcomeLocked(o outcome) {
	r.outcome = o
	select {
	case <-r.resolved:
	default:
		close(r.resolved)
	}
}

// writesBytes is what a reservation's writes hold
func writesBytes(writes []*shardlogpb.Write) int64 {
	var n int64
	for _, w := range writes {
		n += int64(len(w.GetNamespace()) + len(w.GetKey()) + len(w.GetValue()))
	}
	return n
}

// entryBytes is what a log entry holds, as counted against the log's byte bound:
// the transaction ID and writes of a reservation; other entries are small
func entryBytes(e *shardlogpb.LogEntry) int64 {
	r := e.GetReserve()
	if r == nil {
		return 0
	}
	return int64(len(r.GetTxId())) + writesBytes(r.GetWrites())
}

// stateBytes is what a reservation's state holds besides its log entry
func (r *reservationState) stateBytes() int64 {
	n := int64(len(r.creator) + len(r.prpHash))
	for _, p := range r.parents {
		n += int64(len(p))
	}
	return n
}

// claim marks the reservation confirmed and reports whether this call did so
func (r *reservationState) claim() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.confirmed {
		return false
	}
	r.confirmed = true
	return true
}

func (r *reservationState) isConfirmed() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.confirmed
}

// finish records the submission result and releases everything waiting on it
func (r *reservationState) finish(err error) {
	r.once.Do(func() {
		r.err = err
		close(r.submitted)
	})
}

// settle finishes a reservation that was resolved before it was confirmed, so that
// it is never submitted and nothing waits for it: a later Confirm returns err
func (r *reservationState) settle(err error) {
	if r.claim() {
		r.finish(err)
	}
}

func newShardLog(epoch uint64, maxLive int) *shardLog {
	return &shardLog{
		epoch:     epoch,
		lastWrite: make(map[string]uint64),
		reserved:  make(map[string]*reservationState),
		pending:   make(map[string]*reservationState),
		grown:     make(chan struct{}),
		done:      make(chan struct{}),
		maxLive:   maxLive,
		base:      1,
	}
}

// close ends the log's subscriptions; the log itself stays readable for the
// submissions still running
func (l *shardLog) close() {
	l.closeOnce.Do(func() { close(l.done) })
}

func (l *shardLog) tailLocked() uint64 {
	return l.base + uint64(len(l.entries)) - 1
}

// appendLocked appends an entry of kind at the next index and returns its position
func (l *shardLog) appendLocked(kind func(*shardlogpb.LogEntry)) *shardlogpb.Position {
	entry := &shardlogpb.LogEntry{Position: &shardlogpb.Position{Epoch: l.epoch, Index: l.tailLocked() + 1}}
	kind(entry)
	l.entries = append(l.entries, entry)
	if entry.GetHorizon() == nil {
		l.lastNonHorizon = entry.GetPosition().GetIndex()
	}
	close(l.grown)
	l.grown = make(chan struct{})
	return entry.GetPosition()
}

// position returns the position of the last entry
func (l *shardLog) position() *shardlogpb.Position {
	l.mu.Lock()
	defer l.mu.Unlock()
	return &shardlogpb.Position{Epoch: l.epoch, Index: l.tailLocked()}
}

// reserve appends a reservation of r's writes, made at time now. It fails if
// snapshot is not a position of this log (index 0, the committed state, is a
// position of every epoch's log), if the transaction was already
// reserved, if a reservation after snapshot wrote one of the keys it read, or if
// it read from a reservation that was dropped.
func (l *shardLog) reserve(snapshot *shardlogpb.Position, r *reservation, now time.Time) (*shardlogpb.Position, error) {
	txID, writes := r.txID, r.writes
	if txID == "" {
		return nil, errors.New("reservation without transaction ID")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.admitLocked(snapshot, r); err != nil {
		return nil, err
	}
	pos := l.appendLocked(func(e *shardlogpb.LogEntry) {
		e.Kind = &shardlogpb.LogEntry_Reserve{Reserve: &shardlogpb.Reserve{TxId: txID, Writes: writes}}
	})
	for _, w := range writes {
		l.lastWrite[w.GetKey()] = pos.GetIndex()
	}
	rs := &reservationState{
		txID:       txID,
		index:      pos.GetIndex(),
		creator:    r.creator,
		prpHash:    r.prpHash,
		parents:    r.parents,
		reservedAt: now,
		submitted:  make(chan struct{}),
		resolved:   make(chan struct{}),
	}
	for _, p := range r.parents {
		if parent := l.pending[p]; parent != nil {
			parent.children = append(parent.children, txID)
		}
	}
	l.reserved[txID] = rs
	l.pending[txID] = rs
	l.retained += entryBytes(l.entries[len(l.entries)-1]) + rs.stateBytes()
	return pos, nil
}

// admitLocked is the admission check of reserve: it depends only on the log's
// state, never on the clock, so that every Raft member decides alike
func (l *shardLog) admitLocked(snapshot *shardlogpb.Position, r *reservation) error {
	if l.epoch == 0 {
		return status.Error(codes.Unavailable, "the shard log has no epoch yet")
	}
	if snapshot.GetEpoch() != l.epoch && snapshot.GetIndex() != 0 {
		return ErrEpoch
	}
	if snapshot.GetIndex() > l.tailLocked() {
		return errors.Errorf("snapshot index %d is beyond the end of the log (%d)", snapshot.GetIndex(), l.tailLocked())
	}
	if snapshot.GetIndex() < l.horizon {
		// the admission check below cannot see writes before the horizon
		return ErrBelowHorizon
	}
	if _, ok := l.reserved[r.txID]; ok {
		return ErrDuplicate
	}
	if l.maxLive > 0 && len(l.pending) >= l.maxLive {
		return ErrTooManyReservations
	}
	if l.maxBytes > 0 && l.retained+r.bytes() > l.maxBytes {
		return ErrLogFull
	}
	var conflict uint64
	for _, k := range r.readKeys {
		if w := l.lastWrite[k]; w > snapshot.GetIndex() {
			conflict = max(conflict, w)
		}
	}
	if conflict > 0 {
		return &ConflictError{Index: conflict}
	}
	for _, p := range r.parents {
		if parent := l.reserved[p]; parent != nil && parent.outcome == outcomeDropped {
			return &ParentDroppedError{Index: parent.resolvedAt}
		}
	}
	return nil
}

// admissible runs the admission check without reserving: a Raft leader refuses
// at once what would be refused when applied, instead of replicating it
func (l *shardLog) admissible(snapshot *shardlogpb.Position, r *reservation) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.admitLocked(snapshot, r)
}

// lookup returns the reservation of txID, or nil
func (l *shardLog) lookup(txID string) *reservationState {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.reserved[txID]
}

// isInherited reports whether r was reserved under an earlier Raft leader
func (l *shardLog) isInherited(r *reservationState) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return r.inherited
}

// outcomeOf returns what became of r so far
func (l *shardLog) outcomeOf(r *reservationState) outcome {
	l.mu.Lock()
	defer l.mu.Unlock()
	return r.outcome
}

// dropErr is what a Confirm of a dropped, unconfirmed reservation returns
func dropErr(txID string) error {
	return status.Errorf(codes.Aborted, "the reservation of transaction %s was dropped; endorse it again", txID)
}

// dropLocked appends one drop entry for the pending reservations among roots and
// their pending descendants, and returns their transaction IDs
func (l *shardLog) dropLocked(roots []string) []string {
	var ids []string
	queue := slices.Clone(roots)
	for len(queue) > 0 {
		r := l.pending[queue[0]]
		queue = queue[1:]
		if r == nil {
			continue // resolved, or reached twice
		}
		r.setOutcomeLocked(outcomeDropped)
		delete(l.pending, r.txID)
		ids = append(ids, r.txID)
		queue = append(queue, r.children...)
	}
	if len(ids) == 0 {
		return nil
	}
	pos := l.appendLocked(func(e *shardlogpb.LogEntry) {
		e.Kind = &shardlogpb.LogEntry_Drop{Drop: &shardlogpb.Drop{TxIds: ids}}
	})
	for _, id := range ids {
		r := l.reserved[id]
		r.children = nil
		r.resolvedAt = pos.GetIndex()
		r.settle(dropErr(id))
	}
	return ids
}

// drop drops the pending reservations among roots and their pending descendants
func (l *shardLog) drop(roots ...string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.dropLocked(roots)
}

// resolveBlock records the outcomes of a committed block: one commit entry for
// the pending reservations that are valid, then one drop entry for the invalid
// ones and their pending descendants. The first outcome of a transaction ID wins.
func (l *shardLog) resolveBlock(block uint64, outcomes []txOutcome) (committed, dropped []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var invalid []string
	seen := map[string]bool{}
	for _, o := range outcomes {
		if seen[o.txID] {
			continue
		}
		seen[o.txID] = true
		r := l.pending[o.txID]
		if r == nil {
			continue
		}
		if !o.valid {
			invalid = append(invalid, o.txID)
			continue
		}
		r.setOutcomeLocked(outcomeCommitted)
		r.children = nil
		delete(l.pending, o.txID)
		committed = append(committed, o.txID)
	}
	if len(committed) > 0 {
		pos := l.appendLocked(func(e *shardlogpb.LogEntry) {
			e.Kind = &shardlogpb.LogEntry_Commit{Commit: &shardlogpb.Commit{BlockNumber: block, TxIds: committed}}
		})
		for _, id := range committed {
			r := l.reserved[id]
			r.resolvedAt = pos.GetIndex()
			// a client broadcast it outside the shard log: there is nothing left to submit
			r.settle(nil)
		}
	}
	return committed, l.dropLocked(invalid)
}

// acknowledged records that the ordering service accepted r's broadcast at now
func (l *shardLog) acknowledged(r *reservationState, now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	r.ackedAt = now
}

// expire drops, with their pending descendants, the reservations not confirmed
// within ttl of being reserved, and those acknowledged by the ordering service but
// not committed within commitTimeout of that
func (l *shardLog) expire(now time.Time, ttl, commitTimeout time.Duration) []string {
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
	// in log order, so that the drop entry does not depend on map iteration
	slices.SortFunc(roots, func(a, b *reservationState) int { return cmp.Compare(a.index, b.index) })
	ids := make([]string, 0, len(roots))
	for _, r := range roots {
		ids = append(ids, r.txID)
	}
	return l.dropLocked(ids)
}

// advanceHorizon records the tail at now and, if the tail as of retention ago is
// above the horizon and something other than a horizon was appended since the
// horizon, appends a horizon entry at that tail and forgets what only views below
// it could see. It returns the new horizon, or zero if it did not move.
func (l *shardLog) advanceHorizon(now time.Time, retention time.Duration) uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.samples = append(l.samples, tailSample{at: now, tail: l.tailLocked()})
	var candidate uint64
	for len(l.samples) > 0 && now.Sub(l.samples[0].at) >= retention {
		candidate = l.samples[0].tail // tails only grow: the last one popped is the highest
		l.samples = l.samples[1:]
	}
	if candidate <= l.horizon || l.lastNonHorizon < l.horizon {
		return 0
	}
	l.setHorizonLocked(candidate)
	return candidate
}

// setHorizonLocked appends a horizon entry for h, which must be above the current
// horizon and at most the tail, and truncates the log to start at h
func (l *shardLog) setHorizonLocked(h uint64) {
	l.appendLocked(func(e *shardlogpb.LogEntry) {
		e.Kind = &shardlogpb.LogEntry_Horizon{Horizon: &shardlogpb.Horizon{Index: h}}
	})
	l.horizon = h
	// a reservation entry stays visible at or after h if its reservation was not
	// resolved before h (the index tells a reused transaction ID apart)
	visible := func(e *shardlogpb.LogEntry) bool {
		r := l.reserved[e.GetReserve().GetTxId()]
		return r != nil && r.index == e.GetPosition().GetIndex() && (r.outcome == outcomePending || r.resolvedAt >= h)
	}
	carried := slices.DeleteFunc(l.carried, func(e *shardlogpb.LogEntry) bool {
		if visible(e) {
			return false
		}
		l.retained -= entryBytes(e)
		return true
	})
	for _, e := range l.entries[:h-l.base] {
		switch {
		case e.GetReserve() != nil && visible(e):
			carried = append(carried, e)
		case e.GetReserve() != nil:
			l.retained -= entryBytes(e)
		case e.GetCommit() != nil:
			l.baseHeight = max(l.baseHeight, e.GetCommit().GetBlockNumber()+1)
		}
	}
	l.carried = carried
	l.entries = slices.Clone(l.entries[h-l.base:])
	l.base = h
	for id, r := range l.reserved {
		if r.outcome != outcomePending && r.resolvedAt < h {
			l.retained -= r.stateBytes()
			delete(l.reserved, id)
		}
	}
	// reservations simulated before h are refused, so earlier writes cannot conflict
	for k, index := range l.lastWrite {
		if index < h {
			delete(l.lastWrite, k)
		}
	}
}

// snapshotLocked returns the state of the log as of base-1, for a subscriber that
// is behind the first retained entry
func (l *shardLog) snapshotLocked() *shardlogpb.LogEntry {
	return &shardlogpb.LogEntry{
		Position: &shardlogpb.Position{Epoch: l.epoch, Index: l.base - 1},
		Kind: &shardlogpb.LogEntry_Snapshot{Snapshot: &shardlogpb.Snapshot{
			Horizon:        l.horizon,
			RequiredHeight: l.baseHeight,
			Reserves:       slices.Clone(l.carried),
		}},
	}
}

// entriesFrom returns the entries with index >= from, preceded by a snapshot if
// from is before the first retained entry, and a channel that is closed when more
// entries are appended. From 0, the entries always start with a snapshot, even of
// an empty log, so that a subscriber from another epoch learns this one at once.
func (l *shardLog) entriesFrom(from uint64) ([]*shardlogpb.LogEntry, <-chan struct{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var entries []*shardlogpb.LogEntry
	if from < l.base {
		entries = append(entries, l.snapshotLocked())
		from = l.base
	}
	if from <= l.tailLocked() {
		entries = append(entries, l.entries[from-l.base:]...)
	}
	return entries, l.grown
}

// retainedBytes returns the bytes the log holds in reservation entries and
// reservation states (bounded by peer.shardLog.maxRetainedBytes)
func (l *shardLog) retainedBytes() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.retained
}

// logSize describes how much a shard log holds
type logSize struct {
	entries, carried, reserved, pending, lastWrite, samples int
	bytes                                                   int64
}

func (l *shardLog) size() logSize {
	l.mu.Lock()
	defer l.mu.Unlock()
	return logSize{
		entries: len(l.entries), carried: len(l.carried), reserved: len(l.reserved),
		pending: len(l.pending), lastWrite: len(l.lastWrite), samples: len(l.samples),
		bytes: l.retained,
	}
}
