/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"context"
	"sync"
	"time"

	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/pkg/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// router sends each shard's requests to the candidate that leads the shard. It
// finds the leader by asking the candidates, caches it, and asks again when the
// cached leader fails with Unavailable (which includes ErrNotLeader). It serves
// the gateway (logClient) and the replica (Source).
type router struct {
	candidates []Candidate
	logs       []logClient                   // per candidate; this peer's own sequencer for itself
	sources    []Source                      // per candidate; a local source for itself
	leases     []shardlogpb.ShardLeaseClient // per candidate; nil for this peer
	election   leaseOracle                   // this peer's election or raft groups, if it is a candidate
	timeout    time.Duration                 // bounds a leader lookup
	// local, when set, is this candidate's own log: a Raft member holds the same
	// entries as the leader, so its replica reads them here whoever leads
	local Source

	mu      sync.Mutex
	leaders map[shardKey]uint32
}

// leaseOracle tells which candidate leads a shard, as far as this candidate knows
type leaseOracle interface {
	leaseOf(key shardKey) *shardlogpb.Lease
}

// errNoLeader is returned when no candidate knows of a live lease for a shard
var errNoLeader = status.Error(codes.Unavailable, "no candidate knows a leader for the shard; it may be electing one")

// leader returns the cached leader of key, or looks it up
func (r *router) leader(ctx context.Context, key shardKey) (uint32, error) {
	r.mu.Lock()
	idx, ok := r.leaders[key]
	r.mu.Unlock()
	if ok {
		return idx, nil
	}
	return r.lookup(ctx, key)
}

// lookup asks this peer's election, then every other candidate at once, which
// candidate holds key's lease, and caches the first answer
func (r *router) lookup(ctx context.Context, key shardKey) (uint32, error) {
	if r.election != nil {
		if l := r.election.leaseOf(key); l != nil {
			return r.remember(key, l.GetHolder()), nil
		}
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	answers := make(chan *shardlogpb.Lease, len(r.leases))
	asked := 0
	for _, client := range r.leases {
		if client == nil {
			continue
		}
		asked++
		go func() {
			resp, err := client.Leader(ctx, &shardlogpb.LeaderRequest{Channel: key.channel, Shard: key.shard})
			if err != nil {
				answers <- nil
				return
			}
			answers <- resp.GetLease()
		}()
	}
	for range asked {
		if l := <-answers; l != nil && int(l.GetHolder()) < len(r.candidates) {
			return r.remember(key, l.GetHolder()), nil
		}
	}
	return 0, errNoLeader
}

func (r *router) remember(key shardKey, idx uint32) uint32 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if old, ok := r.leaders[key]; !ok || old != idx {
		logger.Infow("Shard leader found", "channel", key.channel, "shard", key.shard, "leader", r.candidates[idx].Address)
	}
	r.leaders[key] = idx
	return idx
}

// forget drops the cached leader of key if it is still idx
func (r *router) forget(key shardKey, idx uint32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if old, ok := r.leaders[key]; ok && old == idx {
		delete(r.leaders, key)
	}
}

// routed runs fn against key's leader. If the leader is unavailable, it looks the
// leader up again and, if that finds another candidate, retries once there.
func routed[T any](ctx context.Context, r *router, key shardKey, fn func(logClient) (T, error)) (T, error) {
	var zero T
	idx, err := r.leader(ctx, key)
	if err != nil {
		return zero, err
	}
	resp, err := fn(r.logs[idx])
	if status.Code(err) != codes.Unavailable {
		return resp, err
	}
	r.forget(key, idx)
	next, lookupErr := r.lookup(ctx, key)
	if lookupErr != nil || next == idx {
		return resp, err
	}
	return fn(r.logs[next])
}

func (r *router) CurrentIndex(ctx context.Context, req *shardlogpb.CurrentIndexRequest) (*shardlogpb.CurrentIndexResponse, error) {
	return routed(ctx, r, shardKey{req.GetChannel(), req.GetShard()}, func(c logClient) (*shardlogpb.CurrentIndexResponse, error) {
		return c.CurrentIndex(ctx, req)
	})
}

func (r *router) Reserve(ctx context.Context, req *shardlogpb.ReserveRequest) (*shardlogpb.ReserveResponse, error) {
	return routed(ctx, r, shardKey{req.GetChannel(), req.GetShard()}, func(c logClient) (*shardlogpb.ReserveResponse, error) {
		return c.Reserve(ctx, req)
	})
}

// Confirm goes to the shard's current leader. A reservation made with an earlier
// leader is unknown to a new one, which answers NotFound: the gateway then
// submits the transaction as usual.
func (r *router) Confirm(ctx context.Context, req *shardlogpb.ConfirmRequest) (*shardlogpb.ConfirmResponse, error) {
	return routed(ctx, r, shardKey{req.GetChannel(), req.GetShard()}, func(c logClient) (*shardlogpb.ConfirmResponse, error) {
		return c.Confirm(ctx, req)
	})
}

// Subscribe implements Source: it subscribes to the shard's leader. When the
// stream fails, for example because the leader's lease ended, the leader is looked
// up again at the next subscription.
func (r *router) Subscribe(ctx context.Context, channel, shard string, epoch, from uint64) (EntryStream, error) {
	if r.local != nil {
		return r.local.Subscribe(ctx, channel, shard, epoch, from)
	}
	key := shardKey{channel, shard}
	idx, err := r.leader(ctx, key)
	if err != nil {
		return nil, err
	}
	stream, err := r.sources[idx].Subscribe(ctx, channel, shard, epoch, from)
	if err != nil {
		r.forget(key, idx)
		return nil, errors.WithMessagef(err, "subscribing to %s", r.candidates[idx].Address)
	}
	return &routedStream{EntryStream: stream, forget: func() { r.forget(key, idx) }}, nil
}

type routedStream struct {
	EntryStream
	forget func()
}

func (s *routedStream) Recv() (*shardlogpb.LogEntry, error) {
	e, err := s.EntryStream.Recv()
	if err != nil {
		s.forget()
	}
	return e, err
}
