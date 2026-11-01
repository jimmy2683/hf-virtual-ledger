/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"crypto/sha256"
	"sync"
	"time"
)

// maxTrackedCreators bounds the limiter's memory; when exceeded, all buckets reset
const maxTrackedCreators = 100000

// rateLimiter is a token bucket per creator identity
type rateLimiter struct {
	mu      sync.Mutex
	rate    float64 // tokens per second
	burst   float64
	now     func() time.Time
	buckets map[[sha256.Size]byte]*bucket
}

type bucket struct {
	tokens float64
	last   time.Time
}

func newRateLimiter(ratePerSecond float64, burst int) *rateLimiter {
	return &rateLimiter{
		rate:    ratePerSecond,
		burst:   float64(burst),
		now:     time.Now,
		buckets: make(map[[sha256.Size]byte]*bucket),
	}
}

// allow takes a token from creator's bucket, if there is one
func (r *rateLimiter) allow(creator []byte) bool {
	if r.rate <= 0 {
		return true
	}
	key := sha256.Sum256(creator)
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	b, ok := r.buckets[key]
	if !ok {
		if len(r.buckets) >= maxTrackedCreators {
			r.buckets = make(map[[sha256.Size]byte]*bucket)
		}
		b = &bucket{tokens: r.burst, last: now}
		r.buckets[key] = b
	}
	b.tokens = min(r.burst, b.tokens+now.Sub(b.last).Seconds()*r.rate)
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}
