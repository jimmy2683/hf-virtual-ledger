/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"crypto/sha256"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// admission bounds the work and the streams that callers of the sequencer can
// hold: requests that verify signatures (CurrentIndex, Reserve, Confirm) run at
// most maxRequests at a time and are refused, before any verification, when that
// many are running; subscriptions are bounded in total and per identity.
//
// The per-creator reservation rate limit stays after verification on purpose:
// charging a creator's tokens for a request whose signature is not yet verified
// would let anyone exhaust another identity's rate.
type admission struct {
	requests chan struct{}

	mu        sync.Mutex
	maxSubs   int
	maxPerID  int
	subs      int
	subsPerID map[[sha256.Size]byte]int
}

func newAdmission(maxRequests, maxSubs, maxPerID int) *admission {
	return &admission{
		requests:  make(chan struct{}, maxRequests),
		maxSubs:   maxSubs,
		maxPerID:  maxPerID,
		subsPerID: make(map[[sha256.Size]byte]int),
	}
}

// request admits a request that will verify signatures, or refuses it at once
// when the sequencer is already verifying as many as it may; release ends it
func (a *admission) request() (release func(), err error) {
	select {
	case a.requests <- struct{}{}:
		return func() { <-a.requests }, nil
	default:
		return nil, status.Errorf(codes.ResourceExhausted, "the shard log sequencer is handling %d requests, as many as it may", cap(a.requests))
	}
}

// subscribe admits a subscription of creator, or refuses it when there are as
// many subscriptions in total, or of creator, as allowed; release ends it
func (a *admission) subscribe(creator []byte) (release func(), err error) {
	key := sha256.Sum256(creator)
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.subs >= a.maxSubs {
		return nil, status.Errorf(codes.ResourceExhausted, "the shard log sequencer serves %d subscriptions, as many as it may", a.subs)
	}
	if a.subsPerID[key] >= a.maxPerID {
		return nil, status.Errorf(codes.ResourceExhausted, "the subscriber holds %d subscriptions, as many as one identity may", a.subsPerID[key])
	}
	a.subs++
	a.subsPerID[key]++
	var once sync.Once
	return func() {
		once.Do(func() {
			a.mu.Lock()
			defer a.mu.Unlock()
			a.subs--
			if a.subsPerID[key]--; a.subsPerID[key] == 0 {
				delete(a.subsPerID, key)
			}
		})
	}, nil
}

// counts returns the subscriptions in total and of creator
func (a *admission) counts(creator []byte) (total, ofCreator int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.subs, a.subsPerID[sha256.Sum256(creator)]
}
