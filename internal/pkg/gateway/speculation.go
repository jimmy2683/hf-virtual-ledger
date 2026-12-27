/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package gateway

import (
	"context"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hyperledger/fabric-lib-go/common/flogging"
	"github.com/hyperledger/fabric-protos-go-apiv2/common"
	gp "github.com/hyperledger/fabric-protos-go-apiv2/gateway"
	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	coreendorser "github.com/hyperledger/fabric/core/endorser"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
	"github.com/hyperledger/fabric/core/ledger/speculative"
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
	coreendorser.SpeculationSignerMetadataKey,
	coreendorser.SpeculationSignatureMetadataKey,
}

// ShardLog is the gateway's access to the Virtual Ledger shard logs
type ShardLog interface {
	// IsShard reports whether chaincode is a speculated shard on channel
	IsShard(channel, chaincode string) bool
	// CurrentPosition returns the epoch and index to simulate a proposal at
	CurrentPosition(ctx context.Context, channel, shard string, signedProposal []byte) (epoch, index uint64, err error)
	// Reserve reserves an endorsed transaction simulated at (epoch, index), with
	// every endorsement (marshaled peer.Endorsement) of proposalResponse's payload;
	// an admission conflict is a codes.Aborted error
	Reserve(ctx context.Context, channel, shard string, epoch, index uint64, signedProposal, proposalResponse []byte, endorsements [][]byte) error
	// Confirm submits a reserved transaction in its shard's order; handled is false
	// when the transaction was not reserved
	Confirm(ctx context.Context, channel, shard string, envelope []byte) (handled bool, err error)
	// SignHint signs a speculation hint message (coreendorser.SpeculationHintMessage)
	// with this peer's identity, so that endorsers accept the hints
	SignHint(message []byte) (signer, signature []byte, err error)
}

// SetShardLog enables Virtual Ledger speculative endorsement through this gateway.
// It is called only when the Virtual Ledger is enabled on this peer; without it,
// the gateway runs stock Fabric's endorse and submit paths unchanged.
func (gs *Server) SetShardLog(shardLog ShardLog) {
	gs.shardLog = shardLog
	if gs.registry != nil && gs.registry.localEndorser != nil {
		if a, ok := gs.registry.localEndorser.client.(*EndorserServerAdapter); ok {
			// the in-process endorser now gets the gateway's own hints and none of the client's
			a.speculative.Store(shardLog != nil)
		}
	}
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
	if gs.speculationFallback.paused(channel, chaincode, time.Now()) {
		// a recent endorsement on this shard had to be redone without speculation
		return ctx, nil
	}
	spBytes, err := proto.Marshal(signedProposal)
	if err != nil {
		return ctx, nil
	}
	up, err := coreendorser.UnpackProposal(signedProposal)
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
	// endorsers serve the overlay only to hints signed by a peer for this proposal
	signer, signature, err := gs.shardLog.SignHint(coreendorser.SpeculationHintMessage(channel, chaincode, up.ProposalHash, epoch, index, true))
	if err != nil {
		logger.Warnw("Cannot sign speculation hints; endorsing without speculation", "error", err)
		return ctx, nil
	}
	ctx = metadata.AppendToOutgoingContext(ctx,
		coreendorser.SpeculationEpochMetadataKey, strconv.FormatUint(epoch, 10),
		coreendorser.SpeculationIndexMetadataKey, strconv.FormatUint(index, 10),
		coreendorser.SpeculationSubmitIntentMetadataKey, "true",
		coreendorser.SpeculationSignerMetadataKey, string(signer),
		coreendorser.SpeculationSignatureMetadataKey, string(signature),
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

// DefaultReserveConflictRetries is how many times the gateway endorses a
// transaction again after a reservation conflict before returning it to the
// client, unless SetReserveConflictRetries says otherwise
const DefaultReserveConflictRetries = 2

// SetReserveConflictRetries sets how many times the gateway endorses a transaction
// again after a reservation conflict before returning the conflict to the client
// (peer.shardLog.reserveConflictRetries); 0 returns every conflict at once. It
// matters only once SetShardLog has enabled the Virtual Ledger.
func (gs *Server) SetReserveConflictRetries(n int) {
	if n < 0 {
		n = 0
	}
	gs.reserveConflictRetries = n
}

// errReservedBefore is returned by reserve when the shard log already holds a
// reservation of the transaction ID
var errReservedBefore = errors.New("the transaction was reserved before")

// fallbackBreaker pauses speculation on a shard after an endorsement there had to
// be redone without it (an endorser could not serve the position, or the
// endorsers disagreed, for example because one of them does not speculate). The
// pause starts at fallbackMinPause and doubles with every further fallback up to
// fallbackMaxPause; a successful speculative endorsement ends it. Without it, every
// transaction of such a shard would pay for two endorsement rounds.
type fallbackBreaker struct {
	mu     sync.Mutex
	shards map[string]*fallbackState
}

type fallbackState struct {
	until time.Time
	pause time.Duration
}

const (
	fallbackMinPause = time.Second
	fallbackMaxPause = 30 * time.Second
)

func fallbackKey(channel, shard string) string { return channel + "\x00" + shard }

// paused reports whether speculation on the shard is paused at now
func (b *fallbackBreaker) paused(channel, shard string, now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.shards[fallbackKey(channel, shard)]
	return s != nil && now.Before(s.until)
}

// fellBack records that an endorsement on the shard was redone without speculation
func (b *fallbackBreaker) fellBack(channel, shard string, now time.Time) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.shards == nil {
		b.shards = map[string]*fallbackState{}
	}
	k := fallbackKey(channel, shard)
	s := b.shards[k]
	if s == nil {
		s = &fallbackState{}
		b.shards[k] = s
	}
	s.pause = min(max(2*s.pause, fallbackMinPause), fallbackMaxPause)
	s.until = now.Add(s.pause)
	return s.pause
}

// succeeded ends a pause after a successful speculative endorsement on the shard
func (b *fallbackBreaker) succeeded(channel, shard string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.shards, fallbackKey(channel, shard))
}

// reserveConflictError is a reservation admission conflict (codes.Aborted): the
// transaction may succeed if endorsed again at the shard log's new position
type reserveConflictError struct {
	st *status.Status
}

func (e *reserveConflictError) Error() string              { return e.st.Err().Error() }
func (e *reserveConflictError) GRPCStatus() *status.Status { return e.st }

// reserveConflict reports whether err is a reservation admission conflict
func reserveConflict(err error) bool {
	var rce *reserveConflictError
	return errors.As(err, &rce)
}

// reserveRetryJitter spreads the re-endorsements of transactions that conflicted
// at the same position, so that they do not all race for the same next one
func reserveRetryJitter() time.Duration {
	return time.Duration(rand.Int64N(int64(5 * time.Millisecond)))
}

// payloadMismatchMessage is the error detail of an endorser whose proposal response
// payload differs from the first endorser's
const payloadMismatchMessage = "ProposalResponsePayloads do not match"

// speculationDiverged reports whether an endorsement failed because endorsers
// returned different payloads
func speculationDiverged(err error) bool {
	if err == nil {
		return false
	}
	for _, d := range status.Convert(err).Details() {
		if detail, ok := d.(*gp.ErrorDetail); ok && detail.GetMessage() == payloadMismatchMessage {
			return true
		}
	}
	return false
}

// reserve reserves a fully endorsed transaction, sending every endorsement so that
// the sequencer can check the endorsement policy. An admission conflict fails the
// endorsement; any other failure leaves the transaction unreserved, which makes it
// an ordinary transaction.
func (gs *Server) reserve(ctx context.Context, s *speculation, signedProposal *peer.SignedProposal, responsePayload []byte, endorsements []*peer.Endorsement, logger *flogging.FabricLogger) error {
	if !speculatedResult(responsePayload, s.shard) {
		// the endorsers simulated on committed state (the chaincode made a range
		// scan, rich query or metadata read in the shard, or they do not speculate):
		// submit the transaction as stock Fabric would
		logger.Debugw("Endorsed result is not speculative; not reserving it", "shard", s.shard)
		return nil
	}
	var endorsementBytes [][]byte
	for _, e := range endorsements {
		if e == nil {
			continue
		}
		b, err := proto.Marshal(e)
		if err != nil {
			return nil
		}
		endorsementBytes = append(endorsementBytes, b)
	}
	if len(endorsementBytes) == 0 {
		return nil
	}
	spBytes, err := proto.Marshal(signedProposal)
	if err != nil {
		return nil
	}
	respBytes, err := proto.Marshal(&peer.ProposalResponse{
		Response: &peer.Response{Status: 200},
		Payload:  responsePayload,
	})
	if err != nil {
		return nil
	}
	callCtx, cancel := context.WithTimeout(ctx, shardLogCallTimeout)
	defer cancel()
	err = gs.shardLog.Reserve(callCtx, s.channel, s.shard, s.epoch, s.index, spBytes, respBytes, endorsementBytes)
	switch {
	case err == nil:
		return nil
	case status.Code(err) == codes.AlreadyExists:
		// the transaction was reserved before, and its reservation may have been
		// dropped: a log never reserves a transaction ID twice, so it can only be
		// endorsed again without speculation and submitted as an ordinary transaction
		return errReservedBefore
	case status.Code(err) == codes.Aborted:
		// an admission conflict, or a read from a transaction that was dropped: the
		// transaction would fail at commit, and endorsing it again at the shard
		// log's new position (which the replica has reached) may succeed
		return &reserveConflictError{status.Newf(codes.Aborted, "the shard log refused the reservation; retry: %s", status.Convert(err).Message())}
	default:
		logger.Warnw("Reservation failed; returning the transaction unreserved", "error", err)
		return nil
	}
}

// speculatedResult returns true if the endorsed proposal response payload holds a
// speculative simulation of shard (see speculative.Speculated)
func speculatedResult(responsePayload []byte, shard string) bool {
	prp, err := protoutil.UnmarshalProposalResponsePayload(responsePayload)
	if err != nil {
		return false
	}
	action, err := protoutil.UnmarshalChaincodeAction(prp.GetExtension())
	if err != nil {
		return false
	}
	txRWSet := &rwsetutil.TxRwSet{}
	if err := txRWSet.FromProtoBytes(action.GetResults()); err != nil {
		return false
	}
	return speculative.Speculated(txRWSet, shard)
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
	// bounded like a stock submission (peer.gateway.broadcastTimeout), not only by
	// the sequencer's waits for parents and for the orderer
	confirmCtx := ctx
	if gs.options.BroadcastTimeout > 0 {
		var cancel context.CancelFunc
		confirmCtx, cancel = context.WithTimeout(ctx, gs.options.BroadcastTimeout)
		defer cancel()
	}
	handled, err = gs.shardLog.Confirm(confirmCtx, channel, chaincode, envBytes)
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

// PreservesOrder reports whether channel's ordering service orders transactions
// that BroadcastInOrder sends one after another in that order: a Raft channel
// does, since they go to one orderer; a BFT channel only makes it likely
func (gs *Server) PreservesOrder(channel string) bool {
	oc, ok := gs.getChannelConfig(channel).OrdererConfig()
	return ok && oc.ConsensusType() != "BFT"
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
