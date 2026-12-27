/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package endorser

import (
	"bytes"
	"context"
	"encoding/binary"
	"strconv"
	"time"

	"github.com/hyperledger/fabric/core/ledger/speculative"
	"github.com/pkg/errors"
	"google.golang.org/grpc/metadata"
)

// gRPC metadata keys carrying Virtual Ledger speculation hints. The hints select the
// overlay snapshot to simulate against; commit-time validation decides whether the
// resulting speculative reads are valid. Because an overlay holds uncommitted
// values, an endorser serves it only to a proposal whose hints a peer's gateway
// signed (SpeculationHintMessage), never to a caller that merely sets the keys.
const (
	// SpeculationEpochMetadataKey carries the epoch of the shard log the index refers to
	SpeculationEpochMetadataKey = "vl-shard-epoch"
	// SpeculationIndexMetadataKey carries the shard log index to simulate at
	SpeculationIndexMetadataKey = "vl-shard-index"
	// SpeculationSubmitIntentMetadataKey marks a proposal the client intends to submit
	SpeculationSubmitIntentMetadataKey = "vl-submit-intent"
	// SpeculationSignerMetadataKey carries the serialized identity of the peer whose
	// gateway chose the position (binary: gRPC base64-encodes "-bin" keys)
	SpeculationSignerMetadataKey = "vl-hint-signer-bin"
	// SpeculationSignatureMetadataKey carries that peer's signature of the
	// SpeculationHintMessage of the proposal
	SpeculationSignatureMetadataKey = "vl-hint-signature-bin"

	defaultSpeculationWaitTimeout = 2 * time.Second
)

// SpeculationHints are the Virtual Ledger hints attached to a proposal
type SpeculationHints struct {
	// Epoch identifies the shard log run that Index belongs to; a sequencer restart
	// starts a new epoch
	Epoch uint64
	// Index is the shard log index whose overlay view the proposal is simulated against
	Index uint64
	// SubmitIntent is true when the client intends to submit the transaction
	SubmitIntent bool
	// Signer and Signature authenticate the hints (SpeculationHintMessage)
	Signer, Signature []byte
}

// SpeculationHintMessage returns the bytes a gateway signs to let endorsers
// simulate a proposal against the overlay at (epoch, index). It binds the hints
// to the exact proposal (its hash), so that they cannot be reused for another.
func SpeculationHintMessage(channelID, shard string, proposalHash []byte, epoch, index uint64, submitIntent bool) []byte {
	var b bytes.Buffer
	b.WriteString("vl-speculation-hint/v1")
	for _, field := range [][]byte{[]byte(channelID), []byte(shard), proposalHash} {
		_ = binary.Write(&b, binary.BigEndian, uint32(len(field)))
		b.Write(field)
	}
	_ = binary.Write(&b, binary.BigEndian, epoch)
	_ = binary.Write(&b, binary.BigEndian, index)
	if submitIntent {
		b.WriteByte(1)
	} else {
		b.WriteByte(0)
	}
	return b.Bytes()
}

// singleBinary returns the one value of a binary metadata key, or nil
func singleBinary(md metadata.MD, key string) ([]byte, error) {
	values := md.Get(key)
	switch len(values) {
	case 0:
		return nil, nil
	case 1:
		return []byte(values[0]), nil
	default:
		return nil, errors.Errorf("more than one %s value", key)
	}
}

// SpeculationHintsFromContext returns the hints in the incoming gRPC metadata of ctx,
// or nil if there are none
func SpeculationHintsFromContext(ctx context.Context) (*SpeculationHints, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil, nil
	}
	values := md.Get(SpeculationIndexMetadataKey)
	if len(values) == 0 {
		return nil, nil
	}
	if len(values) > 1 {
		return nil, errors.Errorf("more than one %s value", SpeculationIndexMetadataKey)
	}
	index, err := strconv.ParseUint(values[0], 10, 64)
	if err != nil {
		return nil, errors.Wrapf(err, "invalid %s value", SpeculationIndexMetadataKey)
	}
	epochs := md.Get(SpeculationEpochMetadataKey)
	if len(epochs) != 1 {
		return nil, errors.Errorf("exactly one %s value is required with %s", SpeculationEpochMetadataKey, SpeculationIndexMetadataKey)
	}
	epoch, err := strconv.ParseUint(epochs[0], 10, 64)
	if err != nil {
		return nil, errors.Wrapf(err, "invalid %s value", SpeculationEpochMetadataKey)
	}
	hints := &SpeculationHints{Epoch: epoch, Index: index}
	if intent := md.Get(SpeculationSubmitIntentMetadataKey); len(intent) == 1 {
		if hints.SubmitIntent, err = strconv.ParseBool(intent[0]); err != nil {
			return nil, errors.Wrapf(err, "invalid %s value", SpeculationSubmitIntentMetadataKey)
		}
	}
	if hints.Signer, err = singleBinary(md, SpeculationSignerMetadataKey); err != nil {
		return nil, err
	}
	if hints.Signature, err = singleBinary(md, SpeculationSignatureMetadataKey); err != nil {
		return nil, err
	}
	return hints, nil
}

//go:generate counterfeiter -o fake/speculation_view_provider.go --fake-name SpeculationViewProvider . SpeculationViewProvider

// SpeculationViewProvider returns overlay views of a channel's shards
type SpeculationViewProvider interface {
	// ViewAt returns the overlay view of shard as of index in epoch, waiting until
	// index has been applied or ctx is done. It fails if the local replica of the
	// shard log is in a different epoch.
	ViewAt(ctx context.Context, channelID, shard string, epoch, index uint64) (speculative.View, error)
}

// Speculation enables Virtual Ledger speculative simulation on an endorser. A nil
// *Speculation disables it.
type Speculation struct {
	// Views provides the overlay views
	Views SpeculationViewProvider
	// Enabled reports whether the channel has the speculative-reads capability
	Enabled func(channelID string) bool
	// HashFunc is the ledger's hash function; committers check value hashes with it
	HashFunc func([]byte) ([]byte, error)
	// WaitTimeout bounds the wait for the requested index; zero means two seconds
	WaitTimeout time.Duration
	// VerifyHint checks that signer, a peer of an organisation of the channel,
	// signed message with signature. Without it, no proposal is speculated.
	VerifyHint func(channelID string, signer, message, signature []byte) error
}

// SpeculationUnavailable starts the message of an endorsement that failed because
// the shard log position it was asked to simulate at could not be served, for
// example because this peer's replica is in another epoch of the log. The
// gateway then endorses the proposal again without speculation.
const SpeculationUnavailable = "speculative snapshot not available"

// view returns the overlay view to simulate up against, or nil when the proposal
// is not simulated speculatively
func (s *Speculation) view(ctx context.Context, up *UnpackedProposal, hints *SpeculationHints, isSysCC func(string) bool) (speculative.View, error) {
	if s == nil || hints == nil || up.ChannelID() == "" || isSysCC(up.ChaincodeName) ||
		!acquireTxSimulator(up.ChannelID(), up.ChaincodeName) || !s.Enabled(up.ChannelID()) {
		return nil, nil
	}
	// the overlay holds uncommitted values: serve it only to proposals whose hints a
	// peer's gateway signed for this very proposal, with the intent to submit it
	if !hints.SubmitIntent {
		return nil, errors.Errorf("%s: the proposal is not marked for submission", SpeculationUnavailable)
	}
	if s.VerifyHint == nil {
		return nil, errors.Errorf("%s: speculation hints cannot be authenticated by this peer", SpeculationUnavailable)
	}
	message := SpeculationHintMessage(up.ChannelID(), up.ChaincodeName, up.ProposalHash, hints.Epoch, hints.Index, hints.SubmitIntent)
	if err := s.VerifyHint(up.ChannelID(), hints.Signer, message, hints.Signature); err != nil {
		return nil, errors.WithMessagef(err, "%s: speculation hints are not authenticated", SpeculationUnavailable)
	}
	timeout := s.WaitTimeout
	if timeout == 0 {
		timeout = defaultSpeculationWaitTimeout
	}
	// the wait ends when the client goes away, not only at the timeout
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	// waiting happens here, before a simulator (and its shared lock on the state
	// database) is acquired
	view, err := s.Views.ViewAt(ctx, up.ChannelID(), up.ChaincodeName, hints.Epoch, hints.Index)
	if err != nil {
		return nil, errors.WithMessagef(err, "%s: index %d of shard %s", SpeculationUnavailable, hints.Index, up.ChaincodeName)
	}
	return view, nil
}
