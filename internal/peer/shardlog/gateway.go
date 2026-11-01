/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"context"
	"time"

	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/pkg/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// logClient is the part of the ShardLog service the gateway uses; both the
// in-process sequencer and a remote client provide it
type logClient interface {
	CurrentIndex(ctx context.Context, req *shardlogpb.CurrentIndexRequest) (*shardlogpb.CurrentIndexResponse, error)
	Reserve(ctx context.Context, req *shardlogpb.ReserveRequest) (*shardlogpb.ReserveResponse, error)
	Confirm(ctx context.Context, req *shardlogpb.ConfirmRequest) (*shardlogpb.ConfirmResponse, error)
}

type remoteLogClient struct {
	client shardlogpb.ShardLogClient
}

func (r remoteLogClient) CurrentIndex(ctx context.Context, req *shardlogpb.CurrentIndexRequest) (*shardlogpb.CurrentIndexResponse, error) {
	return r.client.CurrentIndex(ctx, req)
}

func (r remoteLogClient) Reserve(ctx context.Context, req *shardlogpb.ReserveRequest) (*shardlogpb.ReserveResponse, error) {
	return r.client.Reserve(ctx, req)
}

func (r remoteLogClient) Confirm(ctx context.Context, req *shardlogpb.ConfirmRequest) (*shardlogpb.ConfirmResponse, error) {
	return r.client.Confirm(ctx, req)
}

// GatewayShardLog gives the gateway access to the shard logs of the shards
// configured on this peer. It implements gateway.ShardLog.
type GatewayShardLog struct {
	client  logClient
	replica *Replica // this peer's replica, which gives the position to simulate at
	shards  map[shardKey]bool
	enabled func(channelID string) bool
}

// IsShard reports whether chaincode is a speculated shard on channel
func (g *GatewayShardLog) IsShard(channel, chaincode string) bool {
	return g.shards[shardKey{channel, chaincode}] && g.enabled(channel)
}

// CurrentPosition returns the epoch and index to simulate a proposal at: the
// last entry this peer's replica applied. That saves a round trip to the leader
// and its check of the proposal's signature, which every endorser checks anyway.
// A lagging replica gives an older position, so the transaction may conflict
// with a later reservation (Aborted at Reserve), never read a wrong view. Before
// the replica has an epoch it gives index 0, the committed state in any epoch.
// While the replica has no subscription to a leader, it fails, and the proposal
// is endorsed without speculation: the overlay may hold reservations of a failed
// leader that will never commit.
func (g *GatewayShardLog) CurrentPosition(ctx context.Context, channel, shard string, signedProposal []byte) (uint64, uint64, error) {
	if rs := g.replica.shard(channel, shard, false); rs != nil {
		if !rs.isSubscribed() {
			return 0, 0, errors.Errorf("the shard log replica of shard %s of channel %s is not subscribed to a leader", shard, channel)
		}
		epoch, index := rs.position()
		return epoch, index, nil
	}
	resp, err := g.client.CurrentIndex(ctx, &shardlogpb.CurrentIndexRequest{Channel: channel, Shard: shard, SignedProposal: signedProposal})
	if err != nil {
		return 0, 0, err
	}
	return resp.GetPosition().GetEpoch(), resp.GetPosition().GetIndex(), nil
}

// reserveVisibleTimeout bounds how long Reserve waits for this peer's replica to
// apply the new reservation
const reserveVisibleTimeout = time.Second

// Reserve reserves an endorsed transaction simulated at (epoch, index). It returns
// once this peer's replica has applied the reservation (or after a bound), so
// that the next proposal through this gateway, which is simulated at the
// replica's position, sees it.
func (g *GatewayShardLog) Reserve(ctx context.Context, channel, shard string, epoch, index uint64, signedProposal, proposalResponse []byte) error {
	resp, err := g.client.Reserve(ctx, &shardlogpb.ReserveRequest{
		Channel:          channel,
		Shard:            shard,
		Snapshot:         &shardlogpb.Position{Epoch: epoch, Index: index},
		SignedProposal:   signedProposal,
		ProposalResponse: proposalResponse,
	})
	if err == nil && g.replica != nil {
		waitCtx, cancel := context.WithTimeout(ctx, reserveVisibleTimeout)
		defer cancel()
		g.replica.waitApplied(waitCtx, channel, shard, resp.GetPosition())
	}
	return err
}

// Confirm submits a reserved transaction through the sequencer. It returns false,
// with no error, when the gateway must submit the transaction as usual: it was not
// reserved (or not with the current leader), or the leader cannot be reached. If
// the leader did broadcast it, the second copy is rejected as DUPLICATE_TXID and
// the transaction's status is that of the first.
func (g *GatewayShardLog) Confirm(ctx context.Context, channel, shard string, envelope []byte) (bool, error) {
	_, err := g.client.Confirm(ctx, &shardlogpb.ConfirmRequest{Channel: channel, Shard: shard, Envelope: envelope})
	switch status.Code(err) {
	case codes.NotFound:
		return false, nil
	case codes.Unavailable:
		logger.Warnw("Shard leader unavailable for a confirmation; submitting the transaction as usual", "channel", channel, "shard", shard, "error", err)
		return false, nil
	}
	return true, err
}
