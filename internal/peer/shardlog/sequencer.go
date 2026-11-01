/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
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
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var logger = flogging.MustGetLogger("shardlog")

type shardKey struct {
	channel, shard string
}

// SequencerConfig configures a Sequencer
type SequencerConfig struct {
	// Shards lists, per channel, the shards (chaincode names) this peer sequences
	Shards map[string][]string
	// ReservationsPerSecond and ReservationBurst bound the reservations of one
	// creator identity; a rate of zero disables the limit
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
	// Leased starts every shard without a log: a shard is served only while an
	// Election holds its lease. Otherwise this peer serves every shard from the start.
	Leased bool
}

// Sequencer orders the reservations of the shards configured on this peer and
// serves their logs. It implements shardlogpb.ShardLogServer.
type Sequencer struct {
	shardlogpb.UnimplementedShardLogServer

	acl           ACLProvider
	deserializers IdentityDeserializerProvider
	limiter       *rateLimiter
	maxSkew       time.Duration
	now           func() time.Time
	epoch         uint64 // the epoch of every log of a sequencer without leases
	slots         map[shardKey]*shardSlot
	maxLive       int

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
	log   *shardLog   // nil while this peer does not lead the shard
	until time.Time   // when this peer's lease ends; zero for a sequencer without leases
	timer *time.Timer // stops the log when the lease ends
}

// serving returns the log if this peer serves the shard at now
func (slot *shardSlot) serving(now time.Time) *shardLog {
	slot.mu.Lock()
	defer slot.mu.Unlock()
	if slot.log == nil || (!slot.until.IsZero() && !now.Before(slot.until)) {
		return nil
	}
	return slot.log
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
func NewSequencer(conf SequencerConfig, acl ACLProvider, deserializers IdentityDeserializerProvider) (*Sequencer, error) {
	epoch, err := newEpoch()
	if err != nil {
		return nil, err
	}
	s := &Sequencer{
		acl:           acl,
		deserializers: deserializers,
		limiter:       newRateLimiter(conf.ReservationsPerSecond, conf.ReservationBurst),
		maxSkew:       conf.MaxClockSkew,
		now:           time.Now,
		epoch:         epoch,
		slots:         make(map[shardKey]*shardSlot),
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
	for channel, shards := range conf.Shards {
		for _, shard := range shards {
			slot := &shardSlot{}
			if !conf.Leased {
				slot.log = newShardLog(epoch, s.maxLive)
			}
			s.slots[shardKey{channel, shard}] = slot
		}
	}
	if conf.Leased {
		logger.Infow("Shard log sequencer started; shards are served while this peer holds their lease", "shards", conf.Shards)
	} else {
		logger.Infow("Shard log sequencer started", "epoch", epoch, "shards", conf.Shards)
	}
	return s, nil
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
		slot.log = newShardLog(epoch, s.maxLive)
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
func (s *Sequencer) Reserve(_ context.Context, req *shardlogpb.ReserveRequest) (*shardlogpb.ReserveResponse, error) {
	l, err := s.shardLog(req.GetChannel(), req.GetShard())
	if err != nil {
		return nil, err
	}
	r, err := verifyReservation(s.acl, s.deserializers, req)
	if err != nil {
		return nil, status.Error(codes.PermissionDenied, err.Error())
	}
	if !s.limiter.allow(r.creator) {
		return nil, status.Error(codes.ResourceExhausted, "reservation rate limit exceeded")
	}
	pos, err := l.reserve(req.GetSnapshot(), r, s.now())
	switch {
	case err == nil:
		logger.Debugw("Reserved", "channel", req.GetChannel(), "shard", req.GetShard(), "txID", r.txID, "index", pos.GetIndex())
		return &shardlogpb.ReserveResponse{Position: pos}, nil
	case errors.Is(err, ErrConflict), errors.Is(err, ErrParentDropped):
		return nil, status.Error(codes.Aborted, err.Error())
	case errors.Is(err, ErrEpoch), errors.Is(err, ErrBelowHorizon):
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, ErrTooManyReservations):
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
		channels[key.channel] = true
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
		if dropped := l.expire(now, s.ttl, s.commitTimeout); len(dropped) > 0 {
			logger.Infow("Dropped reservations that timed out, with their descendants", "channel", key.channel, "shard", key.shard, "dropped", len(dropped))
		}
		if h := l.advanceHorizon(now, s.retention); h != 0 {
			logger.Debugw("Advanced the shard log horizon", "channel", key.channel, "shard", key.shard, "horizon", h)
		}
	}
}

// checkSubscription verifies a subscription envelope and returns what it asks for
func (s *Sequencer) checkSubscription(req *shardlogpb.SubscribeRequest) (*shardlogpb.SubscribeInfo, *shardLog, error) {
	env := &cb.Envelope{}
	if err := proto.Unmarshal(req.GetEnvelope(), env); err != nil {
		return nil, nil, status.Errorf(codes.InvalidArgument, "malformed envelope: %s", err)
	}
	payload, err := protoutil.UnmarshalPayload(env.GetPayload())
	if err != nil {
		return nil, nil, status.Errorf(codes.InvalidArgument, "malformed payload: %s", err)
	}
	chdr, err := protoutil.UnmarshalChannelHeader(payload.GetHeader().GetChannelHeader())
	if err != nil {
		return nil, nil, status.Errorf(codes.InvalidArgument, "malformed channel header: %s", err)
	}
	info := &shardlogpb.SubscribeInfo{}
	if err := proto.Unmarshal(payload.GetData(), info); err != nil {
		return nil, nil, status.Errorf(codes.InvalidArgument, "malformed subscription: %s", err)
	}
	if chdr.GetChannelId() != info.GetChannel() {
		return nil, nil, status.Error(codes.InvalidArgument, "envelope channel does not match the subscription")
	}
	if ts := chdr.GetTimestamp(); ts == nil || s.now().Sub(ts.AsTime()).Abs() > s.maxSkew {
		return nil, nil, status.Error(codes.InvalidArgument, "subscription timestamp missing or outside the allowed clock skew")
	}
	l, err := s.shardLog(info.GetChannel(), info.GetShard())
	if err != nil {
		return nil, nil, err
	}
	if err := s.acl.CheckACL(resources.Event_Block, info.GetChannel(), env); err != nil {
		return nil, nil, status.Errorf(codes.PermissionDenied, "subscriber may not read the channel: %s", err)
	}
	return info, l, nil
}

// Subscribe streams the entries of a shard log to a channel reader
func (s *Sequencer) Subscribe(req *shardlogpb.SubscribeRequest, stream shardlogpb.ShardLog_SubscribeServer) error {
	info, l, err := s.checkSubscription(req)
	if err != nil {
		return err
	}
	from := info.GetFromIndex()
	if info.GetEpoch() != l.epoch {
		from = 0 // starts with a snapshot, which tells the subscriber the epoch
	}
	return streamEntries(stream.Context(), l, from, stream.Send)
}

// streamEntries sends the entries of l from index from, then each new entry,
// until ctx is done or l is closed because this peer stopped leading its shard
func streamEntries(ctx context.Context, l *shardLog, from uint64, send func(*shardlogpb.LogEntry) error) error {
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
		case <-ctx.Done():
			return nil
		}
	}
}
