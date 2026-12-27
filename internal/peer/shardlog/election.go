/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/pem"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	cb "github.com/hyperledger/fabric-protos-go-apiv2/common"
	mspproto "github.com/hyperledger/fabric-protos-go-apiv2/msp"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/pkg/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Candidate is a peer that may lead shards. Every participating peer lists the
// same candidates in the same order; a candidate is known by its index.
type Candidate struct {
	Address string
	MSPID   string
	// SignCert, when set, is the DER of the candidate's signing certificate: only
	// that peer may speak as this candidate. Without it, any peer of MSPID may.
	SignCert []byte
}

// signerCert returns the DER of the certificate in a serialized identity
func signerCert(serializedIdentity []byte) ([]byte, error) {
	sid := &mspproto.SerializedIdentity{}
	if err := proto.Unmarshal(serializedIdentity, sid); err != nil {
		return nil, errors.Wrap(err, "malformed serialized identity")
	}
	block, _ := pem.Decode(sid.GetIdBytes())
	if block == nil {
		return nil, errors.New("the identity holds no PEM certificate")
	}
	return block.Bytes, nil
}

// preference returns the candidates' indices in the order in which they should
// lead a shard: rendezvous (highest random weight) hashing, so that shards spread
// evenly and a failure moves only the failed candidate's shards
func preference(candidates []Candidate, channel, shard string) []uint32 {
	scores := make([]uint64, len(candidates))
	order := make([]uint32, len(candidates))
	for i, c := range candidates {
		h := sha256.Sum256([]byte(channel + "\x00" + shard + "\x00" + c.Address))
		scores[i] = binary.BigEndian.Uint64(h[:8])
		order[i] = uint32(i)
	}
	slices.SortStableFunc(order, func(a, b uint32) int {
		switch {
		case scores[a] > scores[b]:
			return -1
		case scores[a] < scores[b]:
			return 1
		}
		return 0
	})
	return order
}

// leaseSender sends a lease message to another candidate
type leaseSender interface {
	send(ctx context.Context, to uint32, msg *shardlogpb.LeaseMessage) (*shardlogpb.LeaseResponse, error)
}

// ElectionConfig configures an Election
type ElectionConfig struct {
	Candidates []Candidate
	// Self is this peer's index in Candidates
	Self uint32
	// Shards lists, per channel, the shards to elect leaders for
	Shards map[string][]string
	// LeaseDuration is the length of a lease; zero means 5 seconds
	LeaseDuration time.Duration
	// MaxClockSkew bounds the age of a lease request; zero means 15 minutes
	MaxClockSkew time.Duration
}

// Election runs this candidate's part of electing shard leaders: it answers the
// lease protocol as an acceptor, campaigns for the shards it prefers or that have
// no leader, and keeps the sequencer serving exactly the shards whose lease it
// holds. It implements shardlogpb.ShardLeaseServer.
type Election struct {
	shardlogpb.UnimplementedShardLeaseServer

	self          uint32
	candidates    []Candidate
	duration      time.Duration
	maxSkew       time.Duration
	now           func() time.Time
	acceptor      *acceptor
	shards        map[shardKey]*electedShard
	sender        leaseSender
	seq           *Sequencer
	deserializers IdentityDeserializerProvider
	// admission bounds the lease messages verified at once, apart from the
	// sequencer's requests, so that neither can starve the other
	admission *admission
}

// leaseRequestsPerShard bounds, per candidate and elected shard, the lease
// messages an acceptor verifies at once; honest candidates send one at a time
const leaseRequestsPerShard = 4

type electedShard struct {
	mu           sync.Mutex
	prop         *proposer
	rank         int       // this candidate's place in the shard's preference order
	noLeaseSince time.Time // when this candidate last found the shard without a leader
}

// NewElection returns an Election for seq, which must have been created with
// Leased set. Its acceptor refuses every request for one lease duration, so that
// nothing it granted before a restart is still live when it starts answering.
func NewElection(conf ElectionConfig, seq *Sequencer, sender leaseSender, deserializers IdentityDeserializerProvider) (*Election, error) {
	if int(conf.Self) >= len(conf.Candidates) {
		return nil, errors.Errorf("candidate index %d is not in the list of %d candidates", conf.Self, len(conf.Candidates))
	}
	duration := conf.LeaseDuration
	if duration == 0 {
		duration = 5 * time.Second
	}
	if duration < 10*time.Millisecond {
		return nil, errors.Errorf("lease duration %s is too short", duration)
	}
	maxSkew := conf.MaxClockSkew
	if maxSkew < 0 {
		return nil, errors.Errorf("maximum clock skew %s is negative", maxSkew)
	}
	if maxSkew == 0 {
		maxSkew = 15 * time.Minute
	}
	e := &Election{
		self:          conf.Self,
		candidates:    conf.Candidates,
		duration:      duration,
		maxSkew:       maxSkew,
		now:           time.Now,
		shards:        make(map[shardKey]*electedShard),
		sender:        sender,
		seq:           seq,
		deserializers: deserializers,
	}
	e.acceptor = newAcceptor(e.now(), duration, duration)
	elected := 0
	for _, shards := range conf.Shards {
		elected += len(shards)
	}
	e.admission = newAdmission(max(64, leaseRequestsPerShard*len(conf.Candidates)*elected), 0, 0)
	for channel, shards := range conf.Shards {
		for _, shard := range shards {
			key := shardKey{channel, shard}
			e.shards[key] = &electedShard{
				prop: newProposer(key, conf.Self, len(conf.Candidates), duration),
				rank: slices.Index(preference(conf.Candidates, channel, shard), conf.Self),
			}
		}
	}
	return e, nil
}

// Run campaigns for and renews shard leases until ctx is done
func (e *Election) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for key, sh := range e.shards {
		wg.Go(func() {
			tick := e.duration / 10
			for {
				e.step(ctx, key, sh)
				select {
				case <-time.After(tick/2 + rand.N(tick)):
				case <-ctx.Done():
					return
				}
			}
		})
	}
	wg.Wait()
}

// step renews the lease of key once a third of it has passed, or campaigns when
// no candidate seems to lead it and the candidates preferred to this one had their
// turn
func (e *Election) step(ctx context.Context, key shardKey, sh *electedShard) {
	now := e.now()
	sh.mu.Lock()
	leading := sh.prop.leading(now)
	renewDue := !now.Before(sh.prop.leaseUntil.Add(-2 * e.duration / 3))
	blocked := now.Before(sh.prop.blockedUntil)
	sh.mu.Unlock()
	switch {
	case leading:
		if !renewDue {
			return
		}
	case blocked, !e.acceptor.ready(now):
		// while its own acceptor waits after starting, this candidate knows nothing
		// of the shard's lease, and the preference order would not be followed
		return
	default:
		if l := e.acceptor.lease(now, key); l != nil && l.GetHolder() != e.self {
			sh.noLeaseSince = time.Time{}
			return
		}
		if sh.noLeaseSince.IsZero() {
			sh.noLeaseSince = now
		}
		if now.Before(sh.noLeaseSince.Add(time.Duration(sh.rank) * e.duration / 5)) {
			return
		}
	}
	e.round(ctx, key, sh)
}

// round runs one round of the lease protocol for key and, if this candidate
// holds the lease afterwards, has the sequencer serve the shard until it ends
func (e *Election) round(ctx context.Context, key shardKey, sh *electedShard) {
	sh.mu.Lock()
	prepare := sh.prop.begin()
	sh.mu.Unlock()
	if propose := e.exchange(ctx, sh, prepare); propose != nil {
		e.exchange(ctx, sh, propose)
	}
	sh.mu.Lock()
	leading, until := sh.prop.leading(e.now()), sh.prop.leaseUntil
	sh.mu.Unlock()
	if leading {
		e.seq.lead(key, until)
	} else {
		logger.Debugw("Lease round did not win the shard", "channel", key.channel, "shard", key.shard, "ballot", prepare.GetBallot().GetCounter())
	}
}

// exchange sends msg to every candidate and feeds the replies to the proposer
// until the round ends or moves on; it returns the proposal to send next, if any
func (e *Election) exchange(ctx context.Context, sh *electedShard, msg *shardlogpb.LeaseMessage) *shardlogpb.LeaseMessage {
	// every message may take the whole phase to arrive, even when the round is
	// decided earlier: a slow acceptor still receives the proposal (it starts its
	// timer on receipt, after the holder, which keeps rule 2), and its reply still
	// tells its boot. The sends end at the phase timeout or when ctx is done.
	ctx, cancel := context.WithTimeout(ctx, e.duration/5)
	var sends sync.WaitGroup
	defer func() {
		go func() {
			sends.Wait()
			cancel()
		}()
	}()
	type reply struct {
		from uint32
		resp *shardlogpb.LeaseResponse
	}
	replies := make(chan reply, len(e.candidates))
	for i := range e.candidates {
		to := uint32(i)
		sends.Add(1)
		go func() {
			defer sends.Done()
			if to == e.self {
				replies <- reply{to, e.acceptor.handle(e.now(), msg)}
				return
			}
			resp, err := e.sender.send(ctx, to, msg)
			if err != nil {
				logger.Debugw("Lease message not answered", "candidate", e.candidates[to].Address, "error", err)
				resp = &shardlogpb.LeaseResponse{}
			}
			// a reply that arrives after the round moved on still tells the
			// acceptor's boot, so that the next proposal names it (VL-13)
			sh.mu.Lock()
			sh.prop.learnBoot(to, resp)
			sh.mu.Unlock()
			replies <- reply{to, resp}
		}()
	}
	for range e.candidates {
		r := <-replies
		sh.mu.Lock()
		next := sh.prop.onReply(e.now(), r.from, msg, r.resp)
		over := !sh.prop.inProgress()
		sh.mu.Unlock()
		if next != nil {
			return next
		}
		if over {
			return nil
		}
	}
	return nil
}

// leaseOf returns the live lease of key as this candidate knows it: its own, or
// the one its acceptor accepted
func (e *Election) leaseOf(key shardKey) *shardlogpb.Lease {
	sh := e.shards[key]
	if sh == nil {
		return nil
	}
	now := e.now()
	sh.mu.Lock()
	until := sh.prop.leaseUntil
	sh.mu.Unlock()
	if now.Before(until) {
		return &shardlogpb.Lease{Holder: e.self, RemainingMs: uint64(until.Sub(now) / time.Millisecond)}
	}
	return e.acceptor.lease(now, key)
}

// Leader implements shardlogpb.ShardLeaseServer. It tells anyone which candidate
// leads a shard, as far as this candidate knows: leadership is not secret.
func (e *Election) Leader(_ context.Context, req *shardlogpb.LeaderRequest) (*shardlogpb.LeaderResponse, error) {
	key := shardKey{req.GetChannel(), req.GetShard()}
	if e.shards[key] == nil {
		return nil, status.Errorf(codes.NotFound, "shard %s of channel %s is not elected by this peer", key.shard, key.channel)
	}
	return &shardlogpb.LeaderResponse{Lease: e.leaseOf(key)}, nil
}

// Lease implements shardlogpb.ShardLeaseServer: it answers another candidate's
// signed lease message as an acceptor. A message beyond the bound on concurrent
// verifications is refused before any parsing or signature check.
func (e *Election) Lease(_ context.Context, req *shardlogpb.LeaseRequest) (*shardlogpb.LeaseResponse, error) {
	release, err := e.admission.request()
	if err != nil {
		return nil, err
	}
	msg, err := e.checkLease(req)
	release()
	if err != nil {
		return nil, err
	}
	return e.acceptor.handle(e.now(), msg), nil
}

// checkLease verifies that a lease request was signed by a peer of the MSP of the
// candidate it claims to come from, recently, for a shard elected here
func (e *Election) checkLease(req *shardlogpb.LeaseRequest) (*shardlogpb.LeaseMessage, error) {
	env := &cb.Envelope{}
	if err := proto.Unmarshal(req.GetEnvelope(), env); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "malformed envelope: %s", err)
	}
	payload, err := protoutil.UnmarshalPayload(env.GetPayload())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "malformed payload: %s", err)
	}
	chdr, err := protoutil.UnmarshalChannelHeader(payload.GetHeader().GetChannelHeader())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "malformed channel header: %s", err)
	}
	shdr, err := protoutil.UnmarshalSignatureHeader(payload.GetHeader().GetSignatureHeader())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "malformed signature header: %s", err)
	}
	msg := &shardlogpb.LeaseMessage{}
	if err := proto.Unmarshal(payload.GetData(), msg); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "malformed lease message: %s", err)
	}
	if chdr.GetChannelId() != msg.GetChannel() {
		return nil, status.Error(codes.InvalidArgument, "envelope channel does not match the lease message")
	}
	if ts := chdr.GetTimestamp(); ts == nil || e.now().Sub(ts.AsTime()).Abs() > e.maxSkew {
		return nil, status.Error(codes.InvalidArgument, "lease message timestamp missing or outside the allowed clock skew")
	}
	if e.shards[shardKey{msg.GetChannel(), msg.GetShard()}] == nil {
		return nil, status.Errorf(codes.NotFound, "shard %s of channel %s is not elected by this peer", msg.GetShard(), msg.GetChannel())
	}
	from := msg.GetCandidate()
	if int(from) >= len(e.candidates) || from == e.self || msg.GetBallot().GetCandidate() != from {
		return nil, status.Errorf(codes.InvalidArgument, "lease message from candidate %d with a ballot of candidate %d", from, msg.GetBallot().GetCandidate())
	}
	deserializer, err := e.deserializers.IdentityDeserializer(msg.GetChannel())
	if err != nil {
		return nil, status.Error(codes.NotFound, err.Error())
	}
	id, err := deserializer.DeserializeIdentity(shdr.GetCreator())
	if err != nil {
		return nil, status.Errorf(codes.PermissionDenied, "lease message signer is not a member of the channel: %s", err)
	}
	mspID := e.candidates[from].MSPID
	if id.GetMSPIdentifier() != mspID {
		return nil, status.Errorf(codes.PermissionDenied, "lease message signer is from %s, not candidate %d's %s", id.GetMSPIdentifier(), from, mspID)
	}
	if err := id.Validate(); err != nil {
		return nil, status.Errorf(codes.PermissionDenied, "lease message signer is not valid: %s", err)
	}
	if err := id.Verify(env.GetPayload(), env.GetSignature()); err != nil {
		return nil, status.Errorf(codes.PermissionDenied, "lease message signature is not valid: %s", err)
	}
	if err := requirePeerRole(id); err != nil {
		return nil, status.Errorf(codes.PermissionDenied, "lease message signer is not a peer: %s", err)
	}
	if pinned := e.candidates[from].SignCert; len(pinned) > 0 {
		cert, err := signerCert(shdr.GetCreator())
		if err != nil || !bytes.Equal(cert, pinned) {
			return nil, status.Errorf(codes.PermissionDenied, "lease message signer is not candidate %d's peer", from)
		}
	}
	return msg, nil
}

// RemoteLeases sends lease messages to other candidates over gRPC, signed by this
// peer
type RemoteLeases struct {
	Clients map[uint32]shardlogpb.ShardLeaseClient
	Signer  Signer
}

func (r *RemoteLeases) send(ctx context.Context, to uint32, msg *shardlogpb.LeaseMessage) (*shardlogpb.LeaseResponse, error) {
	client := r.Clients[to]
	if client == nil {
		return nil, errors.Errorf("no connection to candidate %d", to)
	}
	env, err := protoutil.CreateSignedEnvelope(cb.HeaderType_MESSAGE, msg.GetChannel(), r.Signer, msg, 0, 0)
	if err != nil {
		return nil, errors.WithMessage(err, "signing lease message")
	}
	envBytes, err := proto.Marshal(env)
	if err != nil {
		return nil, err
	}
	return client.Lease(ctx, &shardlogpb.LeaseRequest{Envelope: envBytes})
}
