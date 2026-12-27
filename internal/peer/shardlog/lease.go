/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"maps"
	"sync"
	"time"

	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
)

// The lease protocol elects one leader per shard among the candidates. It is
// PaxosLease (Trencseni, Gazsó and Reinhardt): Paxos whose accepted value is a
// lease that expires, so that acceptors need no disk.
//
// Safety, "at most one candidate believes it holds a shard's lease at any
// instant", rests on three rules:
//
//  1. A proposer may propose only after a majority promised its ballot and none of
//     them reported an unexpired lease of another candidate. Any two majorities
//     share an acceptor, and ballots order the proposals as in Paxos, so a second
//     lease cannot be accepted by a majority while the first is live there.
//  2. The holder starts its timer before sending its proposal and ends its lease
//     margin earlier than the acceptors, which start theirs on receipt. With clock
//     rates within ±rho of real time, the holder's lease ends first whenever
//     margin >= 2·rho/(1+rho); the default margin of 1% allows rho of about 0.5%.
//  3. An acceptor refuses everything for one lease duration after it starts, so
//     that what it forgot in a crash has expired. It also picks a random boot
//     and accepts only proposals that name it, which proposers learn from its
//     replies: a proposal recorded before a restart and replayed after the
//     wait names an older boot and is refused, instead of granting a lease that
//     nobody holds. Naming the boot of an acceptor that did not promise is safe,
//     as in Paxos an acceptor may accept any ballot at least its promise.
//
// Message delays and losses affect only liveness. The state machines below are
// driven by the caller's clock, so that tests can simulate drift and crashes.

// leaseMargin is the fraction of the lease the holder gives up to clock drift
const leaseMargin = 0.01

// ballotLess orders ballots by counter, then candidate; nil is the lowest
func ballotLess(a, b *shardlogpb.Ballot) bool {
	if a.GetCounter() != b.GetCounter() {
		return a.GetCounter() < b.GetCounter()
	}
	if a == nil || b == nil {
		return a == nil && b != nil
	}
	return a.GetCandidate() < b.GetCandidate()
}

// acceptor answers the lease protocol for every shard; one runs on each candidate
type acceptor struct {
	mu       sync.Mutex
	boot     uint64        // chosen at start; proposals must name it
	readyAt  time.Time     // refuses everything before this time
	maxLease time.Duration // refuses longer leases: rule 3 covers only these
	shards   map[shardKey]*acceptorShard
}

type acceptorShard struct {
	promised *shardlogpb.Ballot
	holder   uint32
	expires  time.Time // zero when no lease was accepted
}

// newAcceptor returns an acceptor that started at now, refuses everything for
// wait, and accepts leases of at most maxLease, which must not exceed wait
func newAcceptor(now time.Time, wait, maxLease time.Duration) *acceptor {
	boot, err := newEpoch() // a random, non-zero value
	if err != nil {
		panic(err) // the system's randomness is unavailable
	}
	return &acceptor{boot: boot, readyAt: now.Add(wait), maxLease: maxLease, shards: make(map[shardKey]*acceptorShard)}
}

// namesBoot reports whether a proposal names this acceptor's current boot
func (a *acceptor) namesBoot(msg *shardlogpb.LeaseMessage) bool {
	for _, b := range msg.GetAcceptorBoots() {
		if b == a.boot {
			return true
		}
	}
	return false
}

// handle answers one lease message received at now
func (a *acceptor) handle(now time.Time, msg *shardlogpb.LeaseMessage) *shardlogpb.LeaseResponse {
	a.mu.Lock()
	defer a.mu.Unlock()
	if now.Before(a.readyAt) {
		return &shardlogpb.LeaseResponse{Boot: a.boot}
	}
	key := shardKey{msg.GetChannel(), msg.GetShard()}
	s := a.shards[key]
	if s == nil {
		s = &acceptorShard{}
		a.shards[key] = s
	}
	b := msg.GetBallot()
	switch msg.GetPhase() {
	case shardlogpb.LeaseMessage_PREPARE:
		if !ballotLess(s.promised, b) {
			return &shardlogpb.LeaseResponse{Promised: s.promised, Boot: a.boot}
		}
		s.promised = b
		return &shardlogpb.LeaseResponse{Ok: true, Promised: b, Lease: s.leaseAt(now), Boot: a.boot}
	case shardlogpb.LeaseMessage_PROPOSE:
		d := time.Duration(msg.GetDurationMs()) * time.Millisecond
		if ballotLess(b, s.promised) || msg.GetCandidate() != b.GetCandidate() || d > a.maxLease || !a.namesBoot(msg) {
			return &shardlogpb.LeaseResponse{Promised: s.promised, Boot: a.boot}
		}
		s.promised = b
		s.holder = msg.GetCandidate()
		s.expires = now.Add(d)
		return &shardlogpb.LeaseResponse{Ok: true, Promised: b, Boot: a.boot}
	default:
		return &shardlogpb.LeaseResponse{Promised: s.promised, Boot: a.boot}
	}
}

// leaseAt returns the accepted lease if it has not expired at now, rounding the
// remaining time up so that a live lease is never reported as zero
func (s *acceptorShard) leaseAt(now time.Time) *shardlogpb.Lease {
	if !now.Before(s.expires) {
		return nil
	}
	remaining := s.expires.Sub(now)
	return &shardlogpb.Lease{Holder: s.holder, RemainingMs: uint64((remaining + time.Millisecond - 1) / time.Millisecond)}
}

// ready reports whether the acceptor answers requests at now
func (a *acceptor) ready(now time.Time) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return !now.Before(a.readyAt)
}

// lease returns the live lease of a shard, as this acceptor knows it
func (a *acceptor) lease(now time.Time, key shardKey) *shardlogpb.Lease {
	a.mu.Lock()
	defer a.mu.Unlock()
	if s := a.shards[key]; s != nil {
		return s.leaseAt(now)
	}
	return nil
}

// proposer runs one candidate's side of the lease protocol for one shard. It is
// not safe for concurrent use.
type proposer struct {
	key      shardKey
	self     uint32
	n        int           // number of candidates
	duration time.Duration // lease length requested

	counter      uint64            // the highest ballot counter seen
	boots        map[uint32]uint64 // the latest boot each acceptor replied with
	round        *round            // the round in progress, if any
	leaseUntil   time.Time         // this candidate leads until then
	blockedUntil time.Time         // another candidate's lease was reported live until about then
}

type round struct {
	ballot    *shardlogpb.Ballot
	proposing bool
	sentAt    time.Time // when the proposal was sent
	replied   map[uint32]bool
	ok        int
	refused   int
	foreign   time.Duration // the longest remaining lease of another candidate reported
}

func newProposer(key shardKey, self uint32, n int, duration time.Duration) *proposer {
	return &proposer{key: key, self: self, n: n, duration: duration, boots: make(map[uint32]uint64)}
}

func (p *proposer) majority() int {
	return p.n/2 + 1
}

// leading reports whether this candidate holds the lease at now
func (p *proposer) leading(now time.Time) bool {
	return now.Before(p.leaseUntil)
}

// begin abandons any round in progress and starts a new one: the returned
// prepare goes to every candidate, this one included
func (p *proposer) begin() *shardlogpb.LeaseMessage {
	p.counter++
	b := &shardlogpb.Ballot{Counter: p.counter, Candidate: p.self}
	p.round = &round{ballot: b, replied: make(map[uint32]bool)}
	return &shardlogpb.LeaseMessage{
		Channel:   p.key.channel,
		Shard:     p.key.shard,
		Phase:     shardlogpb.LeaseMessage_PREPARE,
		Ballot:    b,
		Candidate: p.self,
	}
}

// inProgress reports whether a round is waiting for replies
func (p *proposer) inProgress() bool {
	return p.round != nil
}

// learnBoot records the acceptor's current boot from any reply, even a stale or
// refusing one, or one that arrives after its round moved on
func (p *proposer) learnBoot(from uint32, reply *shardlogpb.LeaseResponse) {
	if boot := reply.GetBoot(); boot != 0 {
		p.boots[from] = boot
	}
}

// onReply handles from's reply, received at now, to msg. When the prepares of the
// round reach a majority, it returns the proposal to send to every candidate.
func (p *proposer) onReply(now time.Time, from uint32, msg *shardlogpb.LeaseMessage, reply *shardlogpb.LeaseResponse) *shardlogpb.LeaseMessage {
	if c := reply.GetPromised().GetCounter(); c > p.counter {
		p.counter = c
	}
	p.learnBoot(from, reply)
	r := p.round
	if r == nil || ballotLess(msg.GetBallot(), r.ballot) || ballotLess(r.ballot, msg.GetBallot()) ||
		r.proposing != (msg.GetPhase() == shardlogpb.LeaseMessage_PROPOSE) || r.replied[from] {
		return nil // a stale or repeated reply
	}
	r.replied[from] = true
	if !reply.GetOk() {
		r.refused++
		if r.refused > p.n-p.majority() {
			p.round = nil // a majority can no longer be reached
		}
		return nil
	}
	if l := reply.GetLease(); l != nil && l.GetHolder() != p.self {
		r.foreign = max(r.foreign, time.Duration(l.GetRemainingMs())*time.Millisecond)
	}

	r.ok++
	if r.ok < p.majority() {
		return nil
	}
	if !r.proposing {
		if r.foreign > 0 {
			// rule 1: another candidate's lease is live at an acceptor of this majority
			p.blockedUntil = now.Add(r.foreign)
			p.round = nil
			return nil
		}
		// rule 2: the timer starts before the proposal is sent
		r.proposing, r.sentAt, r.replied, r.ok, r.refused = true, now, make(map[uint32]bool), 0, 0
		return &shardlogpb.LeaseMessage{
			Channel:    p.key.channel,
			Shard:      p.key.shard,
			Phase:      shardlogpb.LeaseMessage_PROPOSE,
			Ballot:     r.ballot,
			Candidate:  p.self,
			DurationMs: uint64(p.duration / time.Millisecond),
			// accepted only by acceptors whose current boot it names
			AcceptorBoots: maps.Clone(p.boots),
		}
	}
	held := time.Duration(float64(p.duration.Truncate(time.Millisecond)) * (1 - leaseMargin))
	if until := r.sentAt.Add(held); until.After(p.leaseUntil) {
		p.leaseUntil = until
	}
	p.round = nil
	return nil
}
