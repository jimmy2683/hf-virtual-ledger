/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"bytes"
	"context"
	"crypto/sha256"
	"time"

	cb "github.com/hyperledger/fabric-protos-go-apiv2/common"
	"github.com/hyperledger/fabric/core/aclmgmt/resources"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/pkg/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Broadcaster sends a transaction to a channel's ordering service and returns when
// the orderer acknowledges it. A call made after another call returned must be
// ordered after that call's transaction; concurrent calls may be ordered either way.
type Broadcaster interface {
	BroadcastInOrder(ctx context.Context, channel string, env *cb.Envelope) error
}

// OrderPreserver is implemented by a Broadcaster that knows whether a channel's
// ordering service orders sequential broadcasts as sent. A Raft channel does (one
// orderer, one stream); a BFT channel only makes it likely, since a request
// acknowledged by a quorum may still be ordered after one sent later.
type OrderPreserver interface {
	PreservesOrder(channel string) bool
}

// Parent orderings: how long a confirmed transaction waits for each transaction it
// read from, on a channel whose ordering service does not preserve order
const (
	// ParentOrderingAcknowledged waits until the parent's broadcast was
	// acknowledged: fast, but a child may be ordered first and then fail validation
	ParentOrderingAcknowledged = "acknowledged"
	// ParentOrderingCommitted waits until the parent has committed: the child is
	// always ordered after it, at the cost of about one block per link of a chain
	ParentOrderingCommitted = "committed"
)

// confirmation is what a verified confirm request refers to
type confirmation struct {
	env     *cb.Envelope
	txID    string
	creator []byte
	prpHash []byte
}

// checkConfirmation verifies a client-signed transaction envelope for shard on
// channel: its creator may propose on the channel (which verifies the signature),
// its transaction ID is derived from its nonce and creator, and it carries one
// endorsed action of the shard's chaincode
func checkConfirmation(acl ACLProvider, channel, shard string, envBytes []byte) (*confirmation, error) {
	env := &cb.Envelope{}
	if err := proto.Unmarshal(envBytes, env); err != nil {
		return nil, errors.Wrap(err, "malformed envelope")
	}
	payload, err := protoutil.UnmarshalPayload(env.GetPayload())
	if err != nil {
		return nil, errors.WithMessage(err, "malformed payload")
	}
	chdr, err := protoutil.UnmarshalChannelHeader(payload.GetHeader().GetChannelHeader())
	if err != nil {
		return nil, errors.WithMessage(err, "malformed channel header")
	}
	if chdr.GetType() != int32(cb.HeaderType_ENDORSER_TRANSACTION) {
		return nil, errors.New("not an endorser transaction")
	}
	if chdr.GetChannelId() != channel {
		return nil, errors.Errorf("transaction is for channel %q, not %q", chdr.GetChannelId(), channel)
	}
	shdr, err := protoutil.UnmarshalSignatureHeader(payload.GetHeader().GetSignatureHeader())
	if err != nil {
		return nil, errors.WithMessage(err, "malformed signature header")
	}
	if err := protoutil.CheckTxID(chdr.GetTxId(), shdr.GetNonce(), shdr.GetCreator()); err != nil {
		return nil, err
	}
	if err := acl.CheckACL(resources.Peer_Propose, channel, env); err != nil {
		return nil, errors.WithMessage(err, "transaction creator may not propose on the channel")
	}
	tx, err := protoutil.UnmarshalTransaction(payload.GetData())
	if err != nil {
		return nil, errors.WithMessage(err, "malformed transaction")
	}
	if len(tx.GetActions()) != 1 {
		return nil, errors.Errorf("transaction has %d actions, expected 1", len(tx.GetActions()))
	}
	ccPayload, err := protoutil.UnmarshalChaincodeActionPayload(tx.GetActions()[0].GetPayload())
	if err != nil {
		return nil, errors.WithMessage(err, "malformed chaincode action payload")
	}
	prpBytes := ccPayload.GetAction().GetProposalResponsePayload()
	prp, err := protoutil.UnmarshalProposalResponsePayload(prpBytes)
	if err != nil {
		return nil, errors.WithMessage(err, "malformed proposal response payload")
	}
	action, err := protoutil.UnmarshalChaincodeAction(prp.GetExtension())
	if err != nil {
		return nil, errors.WithMessage(err, "malformed chaincode action")
	}
	if action.GetChaincodeId().GetName() != shard {
		return nil, errors.Errorf("transaction invokes chaincode %q, not shard %q", action.GetChaincodeId().GetName(), shard)
	}
	prpHash := sha256.Sum256(prpBytes)
	return &confirmation{env: env, txID: chdr.GetTxId(), creator: shdr.GetCreator(), prpHash: prpHash[:]}, nil
}

// waitsForParentCommits reports whether confirmed transactions of channel wait for
// their parents to commit: when so configured and the ordering service does not
// preserve the order of sequential broadcasts
func (s *Sequencer) waitsForParentCommits(channel string) bool {
	if s.parentOrdering != ParentOrderingCommitted {
		return false
	}
	op, ok := s.getBroadcaster().(OrderPreserver)
	return !ok || !op.PreservesOrder(channel)
}

// waitForParentCommits waits until every parent of r that this log knows has
// committed, bounded by the commit timeout. A parent that is dropped or does not
// commit in time fails r.
func (s *Sequencer) waitForParentCommits(l *shardLog, r *reservationState) error {
	timer := time.NewTimer(s.commitTimeout)
	defer timer.Stop()
	for _, producer := range r.parents {
		parent := l.lookup(producer)
		if parent == nil {
			continue // committed before this epoch, or forgotten after it resolved
		}
		select {
		case <-parent.resolved:
		case <-timer.C:
			return status.Errorf(codes.Aborted, "parent transaction %s did not commit within %s", producer, s.commitTimeout)
		}
		if l.outcomeOf(parent) != outcomeCommitted {
			return status.Errorf(codes.Aborted, "parent transaction %s will not commit", producer)
		}
	}
	return nil
}

// SetBroadcaster sets how confirmed transactions reach the ordering service
func (s *Sequencer) SetBroadcaster(b Broadcaster) {
	s.broadcaster.Store(&b)
}

func (s *Sequencer) getBroadcaster() Broadcaster {
	if b := s.broadcaster.Load(); b != nil {
		return *b
	}
	return nil
}

// Confirm submits a reserved transaction once its parents have been submitted, and
// returns when the orderer acknowledges it. A transaction that was not reserved
// returns NotFound, so that the caller can submit it as an ordinary transaction.
func (s *Sequencer) Confirm(ctx context.Context, req *shardlogpb.ConfirmRequest) (*shardlogpb.ConfirmResponse, error) {
	l, err := s.shardLog(req.GetChannel(), req.GetShard())
	if err != nil {
		return nil, err
	}
	// only the verification counts against the bound: waiting for the broadcast
	// below holds no CPU, and holding a slot would let slow orderers starve Reserve
	release, err := s.admission.request()
	if err != nil {
		return nil, err
	}
	c, err := checkConfirmation(s.acl, req.GetChannel(), req.GetShard(), req.GetEnvelope())
	release()
	if err != nil {
		return nil, status.Error(codes.PermissionDenied, err.Error())
	}
	r := l.lookup(c.txID)
	if r == nil {
		return nil, status.Errorf(codes.NotFound, "transaction %s is not reserved", c.txID)
	}
	if !l.matchesCreator(r, c.creator) {
		return nil, status.Error(codes.PermissionDenied, "transaction creator is not the creator of the reservation")
	}
	if !bytes.Equal(c.prpHash, r.prpHash) {
		return nil, status.Error(codes.PermissionDenied, "transaction does not carry the reserved proposal response")
	}
	if r.claim() {
		// not tied to the caller's context: a client that disconnects must not
		// leave its children waiting for a parent that will never be submitted
		go s.submit(req.GetChannel(), l, r, c.env)
	}
	select {
	case <-r.submitted:
		if r.err != nil {
			if _, ok := status.FromError(r.err); ok {
				return nil, r.err
			}
			return nil, status.Error(codes.Unavailable, r.err.Error())
		}
		return &shardlogpb.ConfirmResponse{}, nil
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
}

// submit waits for r's parents, then broadcasts env in this shard's order. If it
// cannot, r is dropped with its descendants, so that nothing keeps reading from a
// transaction that will not be ordered.
func (s *Sequencer) submit(channel string, l *shardLog, r *reservationState, env *cb.Envelope) {
	fail := func(err error) {
		if l.raft != nil {
			l.raft.proposeDrop(r.txID)
		} else {
			l.drop(r.txID)
		}
		r.finish(err)
	}
	deadline := time.Now().Add(s.parentWait)
	for _, producer := range r.parents {
		parent := l.lookup(producer)
		if parent == nil || l.isInherited(parent) {
			// committed before this epoch, or never reserved: nothing to order against;
			// or reserved under an earlier Raft leader, whose submission is not known here
			continue
		}
		timer := time.NewTimer(time.Until(deadline))
		select {
		case <-parent.submitted:
			timer.Stop()
			if parent.err != nil {
				fail(status.Errorf(codes.Aborted, "parent transaction %s was not submitted: %s", producer, parent.err))
				return
			}
		case <-timer.C:
			fail(status.Errorf(codes.Aborted, "parent transaction %s was not submitted within %s", producer, s.parentWait))
			return
		}
	}
	if s.waitsForParentCommits(channel) {
		// the ordering service may reorder sequential broadcasts: hold the child
		// until every parent has committed, so it is never ordered first
		if err := s.waitForParentCommits(l, r); err != nil {
			fail(err)
			return
		}
	}
	switch l.outcomeOf(r) {
	case outcomeDropped:
		// a parent failed after it was submitted
		r.finish(dropErr(r.txID))
		return
	case outcomeCommitted:
		// the client broadcast it outside the shard log while it waited
		r.finish(nil)
		return
	}

	b := s.getBroadcaster()
	if b == nil {
		fail(status.Error(codes.Unavailable, "the sequencing peer cannot reach the ordering service (is its gateway enabled?)"))
		return
	}
	// Independent transactions are broadcast concurrently. A child is ordered after
	// its parents because it is sent only once their broadcasts were acknowledged
	// (above), which is what BroadcastInOrder's contract requires.
	ctx, cancel := context.WithTimeout(context.Background(), s.broadcastTimeout)
	defer cancel()
	err := b.BroadcastInOrder(ctx, channel, env)
	if err != nil {
		logger.Warnw("Broadcast of a confirmed transaction failed", "channel", channel, "index", r.index, "error", err)
		fail(err)
		return
	}
	l.acknowledged(r, s.now())
	r.finish(nil)
}
