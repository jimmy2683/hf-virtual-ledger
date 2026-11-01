/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package gateway

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/hyperledger/fabric-lib-go/common/flogging"
	"github.com/hyperledger/fabric-protos-go-apiv2/common"
	gp "github.com/hyperledger/fabric-protos-go-apiv2/gateway"
	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	coreendorser "github.com/hyperledger/fabric/core/endorser"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/pkg/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// shardLogCallTimeout bounds each call to the shard log
const shardLogCallTimeout = 5 * time.Second

// speculationMetadataKeys are the gRPC metadata keys of Virtual Ledger speculation hints
var speculationMetadataKeys = []string{
	coreendorser.SpeculationEpochMetadataKey,
	coreendorser.SpeculationIndexMetadataKey,
	coreendorser.SpeculationSubmitIntentMetadataKey,
}

// ShardLog is the gateway's access to the Virtual Ledger shard logs
type ShardLog interface {
	// IsShard reports whether chaincode is a speculated shard on channel
	IsShard(channel, chaincode string) bool
	// CurrentPosition returns the epoch and index to simulate a proposal at
	CurrentPosition(ctx context.Context, channel, shard string, signedProposal []byte) (epoch, index uint64, err error)
	// Reserve reserves an endorsed transaction simulated at (epoch, index); an
	// admission conflict is a codes.Aborted error
	Reserve(ctx context.Context, channel, shard string, epoch, index uint64, signedProposal, proposalResponse []byte) error
	// Confirm submits a reserved transaction in its shard's order; handled is false
	// when the transaction was not reserved
	Confirm(ctx context.Context, channel, shard string, envelope []byte) (handled bool, err error)
}

// SetShardLog enables Virtual Ledger speculative endorsement through this gateway
func (gs *Server) SetShardLog(shardLog ShardLog) {
	gs.shardLog = shardLog
}

// speculation records the shard log position an endorsement was made at
type speculation struct {
	channel, shard string
	epoch, index   uint64
}

// startSpeculation returns a context carrying the speculation hints for every
// endorser call, when chaincode is a speculated shard. If the shard log cannot be
// reached, the proposal is endorsed without speculation.
func (gs *Server) startSpeculation(ctx context.Context, channel, chaincode string, signedProposal *peer.SignedProposal, logger *flogging.FabricLogger) (context.Context, *speculation) {
	if gs.shardLog == nil || !gs.shardLog.IsShard(channel, chaincode) {
		return ctx, nil
	}
	spBytes, err := proto.Marshal(signedProposal)
	if err != nil {
		return ctx, nil
	}
	callCtx, cancel := context.WithTimeout(ctx, shardLogCallTimeout)
	defer cancel()
	epoch, index, err := gs.shardLog.CurrentPosition(callCtx, channel, chaincode, spBytes)
	if err != nil {
		logger.Warnw("Shard log unavailable; endorsing without speculation", "error", err)
		return ctx, nil
	}
	ctx = metadata.AppendToOutgoingContext(ctx,
		coreendorser.SpeculationEpochMetadataKey, strconv.FormatUint(epoch, 10),
		coreendorser.SpeculationIndexMetadataKey, strconv.FormatUint(index, 10),
		coreendorser.SpeculationSubmitIntentMetadataKey, "true",
	)
	return ctx, &speculation{channel: channel, shard: chaincode, epoch: epoch, index: index}
}

// speculationUnavailable reports whether an endorsement failed because an
// endorser could not serve the shard log position it was asked to simulate at
func speculationUnavailable(err error) bool {
	if err == nil {
		return false
	}
	for _, d := range status.Convert(err).Details() {
		if detail, ok := d.(*gp.ErrorDetail); ok && strings.Contains(detail.GetMessage(), coreendorser.SpeculationUnavailable) {
			return true
		}
	}
	return false
}

// reserve reserves a fully endorsed transaction. An admission conflict fails the
// endorsement; any other failure leaves the transaction unreserved, which makes it
// an ordinary transaction.
func (gs *Server) reserve(ctx context.Context, s *speculation, signedProposal *peer.SignedProposal, responsePayload []byte, endorsements []*peer.Endorsement, logger *flogging.FabricLogger) error {
	var endorsement *peer.Endorsement
	for _, e := range endorsements {
		if e != nil {
			endorsement = e
			break
		}
	}
	if endorsement == nil {
		return nil
	}
	spBytes, err := proto.Marshal(signedProposal)
	if err != nil {
		return nil
	}
	respBytes, err := proto.Marshal(&peer.ProposalResponse{
		Response:    &peer.Response{Status: 200},
		Payload:     responsePayload,
		Endorsement: endorsement,
	})
	if err != nil {
		return nil
	}
	callCtx, cancel := context.WithTimeout(ctx, shardLogCallTimeout)
	defer cancel()
	err = gs.shardLog.Reserve(callCtx, s.channel, s.shard, s.epoch, s.index, spBytes, respBytes)
	switch {
	case err == nil:
		return nil
	case status.Code(err) == codes.Aborted:
		return status.Errorf(codes.Aborted, "transaction read a key that a transaction reserved later wrote; retry: %s", status.Convert(err).Message())
	default:
		logger.Warnw("Reservation failed; returning the transaction unreserved", "error", err)
		return nil
	}
}

// submitReserved submits a transaction through its shard log, if it was reserved.
// handled is false when the transaction must be submitted as usual.
func (gs *Server) submitReserved(ctx context.Context, txn *common.Envelope) (handled bool, resp *gp.SubmitResponse, err error) {
	if gs.shardLog == nil {
		return false, nil, nil
	}
	payload, err := protoutil.UnmarshalPayload(txn.GetPayload())
	if err != nil {
		return false, nil, nil
	}
	chdr, err := protoutil.UnmarshalChannelHeader(payload.GetHeader().GetChannelHeader())
	if err != nil || chdr.GetType() != int32(common.HeaderType_ENDORSER_TRANSACTION) {
		return false, nil, nil
	}
	ext, err := protoutil.UnmarshalChaincodeHeaderExtension(chdr.GetExtension())
	if err != nil {
		return false, nil, nil
	}
	channel, chaincode := chdr.GetChannelId(), ext.GetChaincodeId().GetName()
	if !gs.shardLog.IsShard(channel, chaincode) {
		return false, nil, nil
	}
	envBytes, err := proto.Marshal(txn)
	if err != nil {
		return false, nil, nil
	}
	handled, err = gs.shardLog.Confirm(ctx, channel, chaincode, envBytes)
	if !handled {
		return false, nil, nil
	}
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return true, nil, err
		}
		return true, nil, status.Error(codes.Unavailable, err.Error())
	}
	return true, &gp.SubmitResponse{}, nil
}

// BroadcastInOrder sends env to channel's ordering service and returns when it is
// acknowledged. Every call tries the orderers in the same order, so sequential calls
// reach the same orderer node, and therefore the ordering service, in order. On a
// BFT channel the transaction goes to all orderers, as Submit does.
func (gs *Server) BroadcastInOrder(ctx context.Context, channel string, env *common.Envelope) error {
	orderers, clusterSize, err := gs.registry.orderers(channel)
	if err != nil {
		return err
	}
	if len(orderers) == 0 {
		return errors.New("no orderer nodes available")
	}
	oc, ok := gs.getChannelConfig(channel).OrdererConfig()
	if !ok {
		return errors.Errorf("missing orderer configuration for channel %s", channel)
	}
	if oc.ConsensusType() == "BFT" {
		_, err := gs.submitBFT(ctx, orderers, env, clusterSize, gs.logger)
		return err
	}
	sorted := slices.Clone(orderers)
	slices.SortFunc(sorted, func(a, b *orderer) int { return strings.Compare(a.address, b.address) })
	var lastErr error
	for _, o := range sorted {
		response, err := gs.broadcast(ctx, o, env)
		if err != nil {
			lastErr = err
			continue
		}
		if response.GetStatus() == common.Status_SUCCESS {
			return nil
		}
		if response.GetStatus() != common.Status_SERVICE_UNAVAILABLE {
			// a definite rejection: another orderer would reject it too
			return errors.Errorf("orderer %s rejected the transaction: %s (%s)", o.address, response.GetStatus(), response.GetInfo())
		}
		lastErr = errors.Errorf("orderer %s unavailable: %s", o.address, response.GetInfo())
	}
	return lastErr
}

// localEndorserContext gives the in-process endorser the gateway's own speculation
// hints and none of the client's: the gateway passes the client's request context
// to its local endorser, so hints in the client's metadata are removed
func localEndorserContext(ctx context.Context) context.Context {
	incoming, _ := metadata.FromIncomingContext(ctx)
	md := incoming.Copy()
	for _, k := range speculationMetadataKeys {
		md.Delete(k)
	}
	if outgoing, ok := metadata.FromOutgoingContext(ctx); ok {
		for _, k := range speculationMetadataKeys {
			if values := outgoing.Get(k); len(values) > 0 {
				md.Set(k, values...)
			}
		}
	}
	return metadata.NewIncomingContext(ctx, md)
}
