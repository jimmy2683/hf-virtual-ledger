/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hyperledger/fabric-lib-go/common/flogging"
	cb "github.com/hyperledger/fabric-protos-go-apiv2/common"
	"github.com/hyperledger/fabric/core/aclmgmt/resources"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/pkg/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var logger = flogging.MustGetLogger("shardlog")

type shardKey struct {
	channel, shard string
}

// DefaultReservationBurst is the burst of the per-creator reservation rate limit
// when none is configured (peer.shardLog.reservationBurst)
const DefaultReservationBurst = 100

// SequencerConfig configures a Sequencer
type SequencerConfig struct {
	// Metrics, if set, receives the sequencer's metrics
	Metrics *Metrics
	// Shards lists, per channel, the shards (chaincode names) this peer sequences
	Shards map[string][]string
	// ReservationsPerSecond and ReservationBurst bound the reservations of one
	// creator identity; a rate of zero disables the limit, and a burst of zero
	// means DefaultReservationBurst, like the other zero values here
	ReservationsPerSecond float64
	ReservationBurst      int
	// MaxClockSkew bounds the age of a subscription request; zero means 15 minutes
	MaxClockSkew time.Duration
	// ParentWaitTimeout bounds how long a confirmed transaction waits for its parents
	// to be submitted; zero means 5 seconds
	ParentWaitTimeout time.Duration
	// BroadcastTimeout bounds one broadcast to the ordering service; zero means 30 seconds
	BroadcastTimeout time.Duration
	// ReservationTTL is how long a reservation may stay unconfirmed before it is
	// dropped; zero means 10 seconds
	ReservationTTL time.Duration
	// CommitTimeout is how long a transaction acknowledged by the ordering service
	// may stay without a commit outcome before its reservation is dropped; zero
	// means 60 seconds
	CommitTimeout time.Duration
	// ViewRetention is how long a position stays usable for endorsement and
	// reservation; afterwards the log forgets what only older views could see.
	// Zero means 2 minutes.
	ViewRetention time.Duration
	// MaxLiveReservations bounds the unresolved reservations of each shard; zero
	// means 10000
	MaxLiveReservations int
	// MaxReservationBytes bounds what one reservation holds (its transaction ID,
	// writes, creator and parents); zero means 1 MiB
	MaxReservationBytes int
	// MaxReservationKeys bounds the keys one reservation read or wrote in the
	// shard; zero means 10000
	MaxReservationKeys int
	// MaxRetainedBytes bounds the bytes each shard log retains: its reservation
	// entries, including resolved ones kept until the horizon, and their states;
	// zero means 256 MiB
	MaxRetainedBytes int64
	// MaxConcurrentRequests bounds the CurrentIndex, Reserve and Confirm requests
	// handled at once; zero means 512
	MaxConcurrentRequests int
	// MaxSubscriptions and MaxSubscriptionsPerIdentity bound the Subscribe streams
	// served at once, in total and per subscriber identity; zero means 1024 and 64
	MaxSubscriptions            int
	MaxSubscriptionsPerIdentity int
	// ParentOrdering is ParentOrderingAcknowledged (the default, also when empty)
	// or ParentOrderingCommitted; it applies to channels whose ordering service
	// does not preserve the order of sequential broadcasts (BFT)
	ParentOrdering string
	// Leased starts every shard without a log: a shard is served only while an
	// Election holds its lease. Otherwise this peer serves every shard from the start.
	Leased bool
	// Raft starts every shard without a log: each shard's log is attached with its
	// Raft group (attachRaft), and served for writes while this member leads it
	Raft bool
}

// validate refuses negative values: zero selects a default, but a negative value
// would silently disable a bound or expire everything at once
func (c SequencerConfig) validate() error {
	for name, v := range map[string]int64{
		"ReservationBurst":    int64(c.ReservationBurst),
		"MaxClockSkew":        int64(c.MaxClockSkew),
		"ParentWaitTimeout":   int64(c.ParentWaitTimeout),
		"BroadcastTimeout":    int64(c.BroadcastTimeout),
		"ReservationTTL":      int64(c.ReservationTTL),
		"CommitTimeout":       int64(c.CommitTimeout),
		"ViewRetention":       int64(c.ViewRetention),
		"MaxLiveReservations": int64(c.MaxLiveReservations),
		"MaxReservationBytes": int64(c.MaxReservationBytes),
		"MaxReservationKeys":  int64(c.MaxReservationKeys),
		"MaxRetainedBytes":    c.MaxRetainedBytes,

		"MaxConcurrentRequests":       int64(c.MaxConcurrentRequests),
		"MaxSubscriptions":            int64(c.MaxSubscriptions),
		"MaxSubscriptionsPerIdentity": int64(c.MaxSubscriptionsPerIdentity),
	} {
		if v < 0 {
			return errors.Errorf("shard log sequencer: %s must not be negative (%d)", name, v)
		}
	}
	if c.ReservationsPerSecond < 0 {
		return errors.Errorf("shard log sequencer: ReservationsPerSecond must not be negative (%v)", c.ReservationsPerSecond)
	}
	switch c.ParentOrdering {
	case "", ParentOrderingAcknowledged, ParentOrderingCommitted:
	default:
		return errors.Errorf("shard log sequencer: ParentOrdering must be %q or %q, not %q", ParentOrderingAcknowledged, ParentOrderingCommitted, c.ParentOrdering)
	}
	return nil
}

// Sequencer orders the reservations of the shards configured on this peer and
// serves their logs. It implements shardlogpb.ShardLogServer.
type Sequencer struct {
	metrics *Metrics // nil without a metrics provider
	shardlogpb.UnimplementedShardLogServer

	acl       ACLProvider
	resources VerifierResources
	limiter   *rateLimiter
	maxSkew   time.Duration
	now       func() time.Time
	epoch     uint64 // the epoch of every log of a sequencer without leases
	slots     map[shardKey]*shardSlot
	raftMode  bool // the shards' logs are driven by Raft groups
	maxLive   int
	// bounds on one reservation and on what a shard log retains
	maxResBytes int
	maxResKeys  int
	maxRetained int64

	parentOrdering string
	admission      *admission
	maxRequestSize int // bound on a reserve request's size, checked before verification

	parentWait       time.Duration
	broadcastTimeout time.Duration
	broadcaster      atomic.Pointer[Broadcaster]
	ttl              time.Duration
	commitTimeout    time.Duration
	retention        time.Duration
}

// shardSlot holds the log of a configured shard while this peer serves it
type shardSlot struct {
	mu    sync.Mutex
	log   *shardLog   // nil while this peer does not lead the shard (Raft mode: the applied log, always)
	until time.Time   // when this peer's lease ends; zero for a sequencer without leases
	timer *time.Timer // stops the log when the lease ends
	raft  *raftShard  // Raft mode: this member's part of the shard's group
}

// serving returns the log if this peer serves the shard's writes at now
func (slot *shardSlot) serving(now time.Time) *shardLog {
	slot.mu.Lock()
	defer slot.mu.Unlock()
	if slot.raft != nil {
		if slot.log != nil && slot.raft.writable() {
			return slot.log
		}
		return nil
	}
	if slot.log == nil || (!slot.until.IsZero() && !now.Before(slot.until)) {
		return nil
	}
	return slot.log
}

// group returns the slot's Raft group, or nil
func (slot *shardSlot) group() *raftShard {
	slot.mu.Lock()
	defer slot.mu.Unlock()
	return slot.raft
}

// stopLocked closes the log, ending its subscriptions
func (slot *shardSlot) stopLocked() {
	if slot.timer != nil {
		slot.timer.Stop()
		slot.timer = nil
	}
	if slot.log != nil {
		slot.log.close()
		slot.log = nil
	}
}

// NewSequencer returns a Sequencer. Without leases, its logs start a new, random
// epoch; with leases, each log starts one when this peer begins to lead its shard.
func NewSequencer(conf SequencerConfig, acl ACLProvider, resources VerifierResources) (*Sequencer, error) {
	if err := conf.validate(); err != nil {
		return nil, err
	}
	epoch, err := newEpoch()
	if err != nil {
		return nil, err
	}
	s := &Sequencer{
		metrics:   conf.Metrics,
		acl:       acl,
		resources: resources,
		limiter:   newRateLimiter(conf.ReservationsPerSecond, cmp.Or(conf.ReservationBurst, DefaultReservationBurst)),
		maxSkew:   conf.MaxClockSkew,
		now:       time.Now,
		epoch:     epoch,
		slots:     make(map[shardKey]*shardSlot),
		raftMode:  conf.Raft,
	}
	if s.maxSkew == 0 {
		s.maxSkew = 15 * time.Minute
	}
	s.parentWait = conf.ParentWaitTimeout
	if s.parentWait == 0 {
		s.parentWait = 5 * time.Second
	}
	s.broadcastTimeout = conf.BroadcastTimeout
	if s.broadcastTimeout == 0 {
		s.broadcastTimeout = 30 * time.Second
	}
	s.ttl = conf.ReservationTTL
	if s.ttl == 0 {
		s.ttl = 10 * time.Second
	}
	s.commitTimeout = conf.CommitTimeout
	if s.commitTimeout == 0 {
		s.commitTimeout = 60 * time.Second
	}
	s.retention = conf.ViewRetention
	if s.retention == 0 {
		s.retention = 2 * time.Minute
	}
	s.maxLive = conf.MaxLiveReservations
	if s.maxLive == 0 {
		s.maxLive = 10000
	}
	s.maxResBytes = conf.MaxReservationBytes
	if s.maxResBytes == 0 {
		s.maxResBytes = 1 << 20
	}
	s.maxResKeys = conf.MaxReservationKeys
	if s.maxResKeys == 0 {
		s.maxResKeys = 10000
	}
	s.maxRetained = conf.MaxRetainedBytes
	if s.maxRetained == 0 {
		s.maxRetained = 256 << 20
	}
	s.parentOrdering = conf.ParentOrdering
	if s.parentOrdering == "" {
		s.parentOrdering = ParentOrderingAcknowledged
	}
	maxRequests, maxSubs, maxPerID := conf.MaxConcurrentRequests, conf.MaxSubscriptions, conf.MaxSubscriptionsPerIdentity
	if maxRequests == 0 {
		maxRequests = 512
	}
	if maxSubs == 0 {
		maxSubs = 1024
	}
	if maxPerID == 0 {
		maxPerID = 64
	}
	s.admission = newAdmission(maxRequests, maxSubs, maxPerID)
	// a request carries the proposal, the endorsed response and the endorsements:
	// well within four reservations' worth plus headroom when legitimate
	s.maxRequestSize = 4*s.maxResBytes + 64<<10
	for channel, shards := range conf.Shards {
		for _, shard := range shards {
			slot := &shardSlot{}
			if !conf.Leased && !conf.Raft {
				slot.log = s.newLog(epoch)
			}
			s.slots[shardKey{channel, shard}] = slot
		}
	}
	switch {
	case conf.Raft:
		logger.Infow("Shard log sequencer started; shards are served while this peer leads their raft group", "shards", conf.Shards)
	case conf.Leased:
		logger.Infow("Shard log sequencer started; shards are served while this peer holds their lease", "shards", conf.Shards)
	default:
		logger.Infow("Shard log sequencer started", "epoch", epoch, "shards", conf.Shards)
	}
	return s, nil
}

// attachRaft gives key's slot a log driven by a Raft group, which mk creates around
// it. The log has no epoch until the group's first leader fixes one.
func (s *Sequencer) attachRaft(key shardKey, mk func(*shardLog) (*raftShard, error)) (*raftShard, error) {
	slot := s.slots[key]
	if slot == nil {
		return nil, errors.Errorf("shard %s of channel %s is not configured", key.shard, key.channel)
	}
	l := s.newLog(0)
	g, err := mk(l)
	if err != nil {
		return nil, err
	}
	slot.mu.Lock()
	slot.log, slot.raft = l, g
	slot.mu.Unlock()
	return g, nil
}

// readable returns the log of a shard for subscribers, and a channel closed when
// its stream must end. A Raft member serves its applied log while it knows a
// leader, whoever leads (issue R-15); otherwise only the serving leader does.
func (s *Sequencer) readable(channel, shard string) (*shardLog, <-chan struct{}, error) {
	slot, ok := s.slots[shardKey{channel, shard}]
	if !ok || slot.group() == nil {
		l, err := s.shardLog(channel, shard)
		return l, nil, err
	}
	g := slot.group()
	if _, known := g.leader(); !known || g.log.currentEpoch() == 0 {
		return nil, nil, status.Errorf(codes.Unavailable, "shard %s of channel %s has no raft leader or no epoch yet", shard, channel)
	}
	return g.log, g.leaderLost(), nil
}

// newLog returns an empty shard log in epoch with this sequencer's bounds
func (s *Sequencer) newLog(epoch uint64) *shardLog {
	l := newShardLog(epoch, s.maxLive)
	l.maxBytes = s.maxRetained
	return l
}

// lead serves key until until, starting a log in a new epoch unless this peer
// already serves the shard. It is called whenever the lease is won or renewed.
func (s *Sequencer) lead(key shardKey, until time.Time) {
	slot := s.slots[key]
	if slot == nil {
		return
	}
	slot.mu.Lock()
	defer slot.mu.Unlock()
	now := s.now()
	if !now.Before(until) {
		return
	}
	if slot.log != nil && !now.Before(slot.until) {
		// the lease ran out before it was renewed: another peer may have led since
		slot.stopLocked()
	}
	if slot.log == nil {
		epoch, err := newEpoch()
		if err != nil {
			logger.Errorw("Cannot start a shard log", "channel", key.channel, "shard", key.shard, "error", err)
			return
		}
		slot.log = s.newLog(epoch)
		logger.Infow("Leading shard", "channel", key.channel, "shard", key.shard, "epoch", epoch, "leaseEnds", until)
	}
	slot.until = until
	if slot.timer != nil {
		slot.timer.Stop()
	}
	slot.timer = time.AfterFunc(until.Sub(now), func() { s.lapse(key) })
}

// lapse stops serving key if its lease has ended
func (s *Sequencer) lapse(key shardKey) {
	slot := s.slots[key]
	slot.mu.Lock()
	defer slot.mu.Unlock()
	if slot.log != nil && !slot.until.IsZero() && !s.now().Before(slot.until) {
		logger.Infow("Lease ended; no longer leading shard", "channel", key.channel, "shard", key.shard, "epoch", slot.log.epoch)
		slot.stopLocked()
	}
}

// serving returns the log of key if this peer serves it now, or nil
func (s *Sequencer) serving(key shardKey) *shardLog {
	if slot := s.slots[key]; slot != nil {
		return slot.serving(s.now())
	}
	return nil
}

// newEpoch returns a random, non-zero epoch; zero means "no epoch yet"
func newEpoch() (uint64, error) {
	for {
		var b [8]byte
		if _, err := rand.Read(b[:]); err != nil {
			return 0, errors.Wrap(err, "generating shard log epoch")
		}
		if e := binary.BigEndian.Uint64(b[:]); e != 0 {
			return e, nil
		}
	}
}

// shardLog returns the log of a shard. It fails with NotFound if the shard is
// not configured on this peer, and with Unavailable (ErrNotLeader) if this peer
// does not lead it now.
func (s *Sequencer) shardLog(channel, shard string) (*shardLog, error) {
	slot, ok := s.slots[shardKey{channel, shard}]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "shard %s of channel %s is not sequenced by this peer", shard, channel)
	}
	if l := slot.serving(s.now()); l != nil {
		return l, nil
	}
	return nil, status.Errorf(codes.Unavailable, "%s: shard %s of channel %s", ErrNotLeader, shard, channel)
}

// CurrentIndex returns the position of the last entry of a shard log, for a
// client that may propose on the channel
func (s *Sequencer) CurrentIndex(_ context.Context, req *shardlogpb.CurrentIndexRequest) (*shardlogpb.CurrentIndexResponse, error) {
	release, err := s.admission.request()
	if err != nil {
		return nil, err
	}
	defer release()
	l, err := s.shardLog(req.GetChannel(), req.GetShard())
	if err != nil {
		return nil, err
	}
	if _, _, err := checkProposal(s.acl, req.GetChannel(), req.GetShard(), req.GetSignedProposal()); err != nil {
		return nil, status.Error(codes.PermissionDenied, err.Error())
	}
	return &shardlogpb.CurrentIndexResponse{Position: l.position()}, nil
}

// Reserve appends a verified reservation to a shard log
func (s *Sequencer) Reserve(ctx context.Context, req *shardlogpb.ReserveRequest) (*shardlogpb.ReserveResponse, error) {
	release, err := s.admission.request()
	if err != nil {
		return nil, err
	}
	defer release()
	l, err := s.shardLog(req.GetChannel(), req.GetShard())
	if err != nil {
		return nil, err
	}
	// refuse what cannot fit before spending CPU on its signatures
	if size := proto.Size(req); size > s.maxRequestSize {
		return nil, status.Errorf(codes.ResourceExhausted, "the reserve request is %d bytes, more than the %d allowed", size, s.maxRequestSize)
	}
	r, err := verifyReservation(s.acl, s.resources, req)
	if err != nil {
		return nil, status.Error(codes.PermissionDenied, err.Error())
	}
	if b := r.bytes(); b > int64(s.maxResBytes) {
		return nil, status.Errorf(codes.ResourceExhausted, "the reservation holds %d bytes, more than the %d allowed", b, s.maxResBytes)
	}
	if k := r.keys(); k > s.maxResKeys {
		return nil, status.Errorf(codes.ResourceExhausted, "the reservation reads or writes %d keys, more than the %d allowed", k, s.maxResKeys)
	}
	if !s.limiter.allow(r.creator) {
		return nil, status.Error(codes.ResourceExhausted, "reservation rate limit exceeded")
	}
	// the log forgets resolved transactions at its horizon, so a reused ID is
	// caught here, against the ledger, rather than at commit with its readers
	if checker, ok := s.resources.(TxIDChecker); ok {
		exists, err := checker.TxIDExists(req.GetChannel(), r.txID)
		if err != nil {
			return nil, status.Errorf(codes.Unavailable, "cannot check the ledger for transaction %s: %s", r.txID, err)
		}
		if exists {
			return nil, status.Errorf(codes.AlreadyExists, "transaction %s is already in the ledger", r.txID)
		}
	}
	var pos *shardlogpb.Position
	if l.raft != nil {
		// refuse at once what the log would refuse now; what is admitted is decided
		// again when the command is applied, on every member alike
		if err = l.admissible(req.GetSnapshot(), r); err == nil {
			res := l.raft.propose(ctx, reserveCommand(req.GetSnapshot(), r))
			pos, err = res.pos, res.err
		}
	} else {
		pos, err = l.reserve(req.GetSnapshot(), r, s.now())
	}
	if _, ok := status.FromError(err); ok && err != nil {
		return nil, err // already a gRPC status, such as Unavailable from a lost leadership
	}
	switch {
	case err == nil:
		logger.Debugw("Reserved", "channel", req.GetChannel(), "shard", req.GetShard(), "txID", r.txID, "index", pos.GetIndex())
		return &shardlogpb.ReserveResponse{Position: pos}, nil
	case errors.Is(err, ErrConflict):
		// tell where the conflict is, so that the transaction is endorsed again at
		// or after it rather than at a position that still conflicts
		st := status.New(codes.Aborted, err.Error())
		var ce *ConflictError
		if errors.As(err, &ce) {
			if withPos, derr := st.WithDetails(&shardlogpb.Position{Epoch: l.epoch, Index: ce.Index}); derr == nil {
				st = withPos
			}
		}
		return nil, st.Err()
	case errors.Is(err, ErrParentDropped):
		// tell where the drop is, so that the transaction is endorsed again at a
		// position where the dropped transaction's writes are gone
		st := status.New(codes.Aborted, err.Error())
		var pe *ParentDroppedError
		if errors.As(err, &pe) {
			if withPos, derr := st.WithDetails(&shardlogpb.Position{Epoch: l.epoch, Index: pe.Index}); derr == nil {
				st = withPos
			}
		}
		return nil, st.Err()
	case errors.Is(err, ErrEpoch), errors.Is(err, ErrBelowHorizon):
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, ErrTooManyReservations), errors.Is(err, ErrLogFull):
		return nil, status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, ErrDuplicate):
		return nil, status.Error(codes.AlreadyExists, err.Error())
	default:
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
}

// Run resolves reservations until ctx is done: it reads the outcomes of the blocks
// this peer commits on each sequenced channel from ledgers, expires the
// reservations that are not confirmed or not committed in time, and advances the
// horizon of each log
func (s *Sequencer) Run(ctx context.Context, ledgers Ledgers, retryDelay time.Duration) {
	channels := map[string]bool{}
	for key := range s.slots {
		if !s.raftMode {
			channels[key.channel] = true
		}
	}
	for channel := range channels {
		go s.watchOutcomes(ctx, channel, ledgers, retryDelay)
	}
	ticker := time.NewTicker(s.sweepInterval())
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			s.expire()
		case <-ctx.Done():
			return
		}
	}
}

// sweepInterval is a quarter of the shorter timeout, between 10 ms and 1 s
func (s *Sequencer) sweepInterval() time.Duration {
	return min(max(min(s.ttl, s.commitTimeout)/4, 10*time.Millisecond), time.Second)
}

// expire drops the reservations of every shard that timed out, and advances the
// horizons
func (s *Sequencer) expire() {
	now := s.now()
	for key := range s.slots {
		l := s.serving(key)
		if l == nil {
			continue
		}
		if l.raft != nil {
			// the leader decides from its clock and proposes; the members apply
			if roots := l.expireRoots(now, s.ttl, s.commitTimeout); len(roots) > 0 {
				logger.Infow("Dropping reservations that timed out, with their descendants", "channel", key.channel, "shard", key.shard, "roots", len(roots))
				l.raft.proposeDrop(roots...)
			}
			if h := l.horizonCandidate(now, s.retention); h != 0 {
				go l.raft.proposeAsync(&shardlogpb.RaftCommand{Kind: &shardlogpb.RaftCommand_Horizon{Horizon: &shardlogpb.Horizon{Index: h}}})
			}
			if s.metrics != nil {
				s.metrics.RetainedBytes.With("channel", key.channel, "shard", key.shard).Set(float64(l.retainedBytes()))
			}
			continue
		}
		if dropped := l.expire(now, s.ttl, s.commitTimeout); len(dropped) > 0 {
			logger.Infow("Dropped reservations that timed out, with their descendants", "channel", key.channel, "shard", key.shard, "dropped", len(dropped))
		}
		if h := l.advanceHorizon(now, s.retention); h != 0 {
			logger.Debugw("Advanced the shard log horizon", "channel", key.channel, "shard", key.shard, "horizon", h)
		}
		if s.metrics != nil {
			s.metrics.RetainedBytes.With("channel", key.channel, "shard", key.shard).Set(float64(l.retainedBytes()))
		}
	}
}

// checkSubscription verifies a subscription envelope and returns what it asks for
func (s *Sequencer) checkSubscription(req *shardlogpb.SubscribeRequest) (*shardlogpb.SubscribeInfo, *shardLog, []byte, error) {
	env := &cb.Envelope{}
	if err := proto.Unmarshal(req.GetEnvelope(), env); err != nil {
		return nil, nil, nil, status.Errorf(codes.InvalidArgument, "malformed envelope: %s", err)
	}
	payload, err := protoutil.UnmarshalPayload(env.GetPayload())
	if err != nil {
		return nil, nil, nil, status.Errorf(codes.InvalidArgument, "malformed payload: %s", err)
	}
	chdr, err := protoutil.UnmarshalChannelHeader(payload.GetHeader().GetChannelHeader())
	if err != nil {
		return nil, nil, nil, status.Errorf(codes.InvalidArgument, "malformed channel header: %s", err)
	}
	info := &shardlogpb.SubscribeInfo{}
	if err := proto.Unmarshal(payload.GetData(), info); err != nil {
		return nil, nil, nil, status.Errorf(codes.InvalidArgument, "malformed subscription: %s", err)
	}
	if chdr.GetChannelId() != info.GetChannel() {
		return nil, nil, nil, status.Error(codes.InvalidArgument, "envelope channel does not match the subscription")
	}
	if ts := chdr.GetTimestamp(); ts == nil || s.now().Sub(ts.AsTime()).Abs() > s.maxSkew {
		return nil, nil, nil, status.Error(codes.InvalidArgument, "subscription timestamp missing or outside the allowed clock skew")
	}
	l, _, err := s.readable(info.GetChannel(), info.GetShard())
	if err != nil {
		return nil, nil, nil, err
	}
	if err := s.acl.CheckACL(resources.Event_Block, info.GetChannel(), env); err != nil {
		return nil, nil, nil, status.Errorf(codes.PermissionDenied, "subscriber may not read the channel: %s", err)
	}
	shdr, err := protoutil.UnmarshalSignatureHeader(payload.GetHeader().GetSignatureHeader())
	if err != nil {
		return nil, nil, nil, status.Errorf(codes.InvalidArgument, "malformed signature header: %s", err)
	}
	return info, l, shdr.GetCreator(), nil
}

// subscriptionAcceptedHeader is the header with which the leader accepts a subscription
const subscriptionAcceptedHeader = "shardlog-subscription-accepted"

// Subscribe streams the entries of a shard log to a channel reader
func (s *Sequencer) Subscribe(req *shardlogpb.SubscribeRequest, stream shardlogpb.ShardLog_SubscribeServer) error {
	releaseRequest, err := s.admission.request()
	if err != nil {
		return err
	}
	info, l, creator, err := s.checkSubscription(req)
	releaseRequest() // the check is the expensive part; the stream is bounded below
	if err != nil {
		return err
	}
	release, err := s.admission.subscribe(creator)
	if err != nil {
		return err
	}
	defer release()
	// tell the subscriber it was accepted before any entry is due: an idle log
	// sends nothing, and the subscriber waits for this header (RemoteSource)
	if err := stream.SendHeader(metadata.Pairs(subscriptionAcceptedHeader, "true")); err != nil {
		return err
	}
	var stop <-chan struct{}
	if l.raft != nil {
		stop = l.raft.leaderLost()
	}
	from := info.GetFromIndex()
	if info.GetEpoch() != l.currentEpoch() {
		from = 0 // starts with a snapshot, which tells the subscriber the epoch
	}
	return streamEntries(stream.Context(), l, from, stream.Send, stop)
}

// streamEntries sends the entries of l from index from, then each new entry,
// until ctx is done, l is closed because this peer stopped leading its shard, or
// stop is closed (a Raft member that lost its leader)
func streamEntries(ctx context.Context, l *shardLog, from uint64, send func(*shardlogpb.LogEntry) error, stop <-chan struct{}) error {
	for {
		entries, grown := l.entriesFrom(from)
		for _, e := range entries {
			if err := send(e); err != nil {
				return err
			}
			from = e.GetPosition().GetIndex() + 1
		}
		select {
		case <-grown:
		case <-l.done:
			return status.Errorf(codes.Unavailable, "%s any more", ErrNotLeader)
		case <-stop:
			return status.Error(codes.Unavailable, "the shard's raft group has no leader")
		case <-ctx.Done():
			return nil
		}
	}
}
