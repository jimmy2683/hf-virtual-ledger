/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"container/heap"
	"math/rand/v2"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/stretchr/testify/require"
)

// The lease simulation runs candidates in simulated time. Each candidate has its
// own clock, with an arbitrary offset and a rate within ±rho of real time.
// Messages are delayed (sometimes for longer than a lease), lost or duplicated,
// and candidates crash and restart, losing all state. After every event the
// simulation checks that at most one live candidate believes it leads.

type simParams struct {
	n           int
	lease       time.Duration
	rho         float64       // clock rate error bound
	acceptWait  time.Duration // an acceptor's wait after starting; rule 3 needs >= lease
	duration    time.Duration // simulated time
	drop, dup   float64       // probability that a message is lost, or delivered twice
	slow        float64       // probability that a message takes up to two leases
	crashEvery  time.Duration // mean time between crashes in the whole system
	campaignP   float64       // probability that a candidate without a lease campaigns on a tick
	maxDowntime time.Duration
	hideLeases  bool // breaks rule 1: proposers never learn of another candidate's lease
}

type simEvent struct {
	at  time.Duration
	seq int
	fn  func()
}

type simQueue []*simEvent

func (q simQueue) Len() int { return len(q) }
func (q simQueue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q simQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *simQueue) Push(x any)   { *q = append(*q, x.(*simEvent)) }
func (q *simQueue) Pop() any {
	old := *q
	e := old[len(old)-1]
	*q = old[:len(old)-1]
	return e
}

type simNode struct {
	idx         uint32
	alive       bool
	incarnation int
	rate        float64
	offset      time.Duration
	acc         *acceptor
	prop        *proposer
	roundStart  time.Time
}

type simResult struct {
	violations   int
	firstAt      time.Duration
	tenures      int // times a candidate became leader after not leading
	ledFraction  float64
	crashes      int
	holderCrash  int // crashes of a candidate that was leading
	leaseRefused int
}

type simulation struct {
	p     simParams
	rng   *rand.Rand
	now   time.Duration
	seq   int
	queue simQueue
	nodes []*simNode
	key   shardKey
	res   simResult
	was   []bool // whether each node led at the last check
}

var simEpoch = time.Unix(1_000_000_000, 0)

func (s *simulation) local(nd *simNode) time.Time {
	return simEpoch.Add(nd.offset + time.Duration(float64(s.now)*nd.rate))
}

func (s *simulation) at(delay time.Duration, fn func()) {
	s.seq++
	heap.Push(&s.queue, &simEvent{at: s.now + delay, seq: s.seq, fn: fn})
}

func (s *simulation) delay() time.Duration {
	if s.rng.Float64() < s.p.slow {
		return time.Duration(s.rng.Int64N(int64(2 * s.p.lease)))
	}
	return time.Duration(s.rng.Int64N(int64(20 * time.Millisecond)))
}

func (s *simulation) start(nd *simNode) {
	nd.alive = true
	nd.incarnation++
	nd.acc = newAcceptor(s.local(nd), s.p.acceptWait, s.p.lease)
	nd.prop = newProposer(s.key, nd.idx, s.p.n, s.p.lease)
}

// broadcast sends msg from nd to every candidate, nd included
func (s *simulation) broadcast(nd *simNode, msg *shardlogpb.LeaseMessage) {
	inc := nd.incarnation
	for _, to := range s.nodes {
		copies := 1
		if s.rng.Float64() < s.p.dup {
			copies = 2
		}
		for range copies {
			if s.rng.Float64() < s.p.drop {
				continue
			}
			s.at(s.delay(), func() {
				if !to.alive {
					return
				}
				reply := to.acc.handle(s.local(to), msg)
				if !reply.GetOk() {
					s.res.leaseRefused++
				}
				if s.p.hideLeases {
					reply.Lease = nil
				}
				if s.rng.Float64() < s.p.drop {
					return
				}
				s.at(s.delay(), func() {
					if !nd.alive || nd.incarnation != inc {
						return
					}
					if next := nd.prop.onReply(s.local(nd), to.idx, msg, reply); next != nil {
						s.broadcast(nd, next)
					}
					s.check()
				})
			})
		}
	}
}

// check counts the live candidates that believe they lead
func (s *simulation) check() {
	leaders := 0
	for i, nd := range s.nodes {
		leading := nd.alive && nd.prop.leading(s.local(nd))
		if leading {
			leaders++
			if !s.was[i] {
				s.res.tenures++
			}
		}
		s.was[i] = leading
	}
	if leaders > 1 {
		if s.res.violations == 0 {
			s.res.firstAt = s.now
		}
		s.res.violations++
	}
}

func (s *simulation) tick(nd *simNode) {
	tickEvery := s.p.lease / 10
	s.at(tickEvery/2+time.Duration(s.rng.Int64N(int64(tickEvery))), func() { s.tick(nd) })
	if !nd.alive {
		return
	}
	now := s.local(nd)
	stale := nd.prop.inProgress() && now.Sub(nd.roundStart) > s.p.lease/2
	switch {
	case nd.prop.inProgress() && !stale:
	case nd.prop.leading(now):
		// renew once a third of the lease has passed
		if !now.Before(nd.prop.leaseUntil.Add(-2 * s.p.lease / 3)) {
			nd.roundStart = now
			s.broadcast(nd, nd.prop.begin())
		}
	case now.Before(nd.prop.blockedUntil):
	case s.rng.Float64() < s.p.campaignP:
		nd.roundStart = now
		s.broadcast(nd, nd.prop.begin())
	}
}

func (s *simulation) crashLoop() {
	s.at(time.Duration(s.rng.Int64N(int64(2*s.p.crashEvery))), func() {
		s.crashLoop()
		nd := s.nodes[s.rng.IntN(len(s.nodes))]
		if !nd.alive {
			return
		}
		if nd.prop.leading(s.local(nd)) {
			s.res.holderCrash++
		}
		s.res.crashes++
		nd.alive = false
		nd.incarnation++
		s.check()
		s.at(time.Duration(s.rng.Int64N(int64(s.p.maxDowntime))), func() { s.start(nd); s.check() })
	})
}

func runLeaseSimulation(p simParams, seed uint64) simResult {
	s := &simulation{p: p, rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)), key: shardKey{"ch", "cc"}}
	s.was = make([]bool, p.n)
	for i := range p.n {
		nd := &simNode{
			idx:    uint32(i),
			rate:   1 + p.rho*(2*s.rng.Float64()-1),
			offset: time.Duration(s.rng.Int64N(int64(2*time.Hour))) - time.Hour,
		}
		s.nodes = append(s.nodes, nd)
		s.start(nd)
		s.tick(nd)
	}
	if p.crashEvery > 0 {
		s.crashLoop()
	}
	// sample whether some candidate leads, for the liveness figure
	samples, led := 0, 0
	var sample func()
	sample = func() {
		s.at(p.lease/20, sample)
		samples++
		for _, nd := range s.nodes {
			if nd.alive && nd.prop.leading(s.local(nd)) {
				led++
				break
			}
		}
	}
	sample()
	for s.queue.Len() > 0 {
		e := heap.Pop(&s.queue).(*simEvent)
		if e.at > p.duration {
			break
		}
		s.now = e.at
		e.fn()
	}
	s.res.ledFraction = float64(led) / float64(samples)
	return s.res
}

func defaultSimParams(n int) simParams {
	return simParams{
		n:           n,
		lease:       time.Second,
		rho:         0.004, // within what leaseMargin covers
		acceptWait:  time.Second,
		duration:    10 * time.Minute,
		drop:        0.05,
		dup:         0.01,
		slow:        0.02,
		crashEvery:  20 * time.Second,
		campaignP:   0.5,
		maxDowntime: 3 * time.Second,
	}
}

func simSeeds(t *testing.T) int {
	if v := os.Getenv("VL_LEASE_SEEDS"); v != "" {
		n, err := strconv.Atoi(v)
		require.NoError(t, err)
		return n
	}
	if testing.Short() {
		return 8
	}
	return 40
}

func runSeeds(t *testing.T, p simParams, seeds int) (total simResult, violating int) {
	for seed := range uint64(seeds) {
		r := runLeaseSimulation(p, seed+1)
		if r.violations > 0 {
			violating++
		}
		total.violations += r.violations
		total.tenures += r.tenures
		total.crashes += r.crashes
		total.holderCrash += r.holderCrash
		total.ledFraction += r.ledFraction / float64(seeds)
	}
	t.Logf("n=%d rho=%.3f wait=%s: %d seeds, %d violating, %d violations; %d tenures, %d crashes (%d of a leader), led %.1f%% of the time",
		p.n, p.rho, p.acceptWait, seeds, violating, total.violations, total.tenures, total.crashes, total.holderCrash, 100*total.ledFraction)
	return total, violating
}

// TestLeaseNeverHasTwoLeaders is the Phase 6a gate: under crashes, restarts,
// losses, duplicates, long delays and clock drift within the margin, no two live
// candidates ever believe they hold the same shard's lease at the same instant.
// VL_LEASE_SEEDS sets the number of runs per configuration (default 40).
func TestLeaseNeverHasTwoLeaders(t *testing.T) {
	seeds := simSeeds(t)
	for _, n := range []int{3, 5} {
		p := defaultSimParams(n)
		total, violating := runSeeds(t, p, seeds)
		require.Zero(t, violating, "two leaders at once")
		// not vacuous: leadership changed hands many times, leaders crashed, and a
		// leader existed most of the time despite all the faults
		require.Greater(t, total.tenures, seeds*20)
		require.Greater(t, total.holderCrash, seeds*3)
		require.Greater(t, total.ledFraction, 0.6)
	}
}

// TestLeaseSimulationDetectsUnsafeVariants shows that the simulation can find
// violations: when proposers ignore reported leases (rule 1), without the
// acceptor's wait after a restart (rule 3), and with clock drift beyond what the
// margin covers (rule 2), it does.
func TestLeaseSimulationDetectsUnsafeVariants(t *testing.T) {
	seeds := simSeeds(t)
	blind := defaultSimParams(3)
	blind.hideLeases = true
	_, violating := runSeeds(t, blind, seeds)
	require.Positive(t, violating, "proposing over a live lease must be caught")

	noWait := defaultSimParams(3)
	noWait.acceptWait = 0
	noWait.crashEvery = 5 * time.Second
	noWait.maxDowntime = 100 * time.Millisecond
	_, violating = runSeeds(t, noWait, seeds)
	require.Positive(t, violating, "restarted acceptors that forget leases must be caught")

	drift := defaultSimParams(3)
	drift.rho = 0.1
	drift.crashEvery = 0
	drift.drop = 0.3 // failed renewals let leases run out, which is when drift matters
	_, violating = runSeeds(t, drift, seeds)
	require.Positive(t, violating, "drift beyond the margin must be caught")
}
