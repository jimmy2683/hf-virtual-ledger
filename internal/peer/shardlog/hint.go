/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"github.com/pkg/errors"
)

// HintVerifier returns the endorser's check of signed speculation hints: signer
// must be a valid peer of an organisation of the channel, and signature its
// signature of message. A gateway signs the hints of the proposals it endorses
// (GatewayShardLog.SignHint), so that endorsers serve the overlay, which holds
// uncommitted values, only to proposals a peer's gateway chose to speculate.
func HintVerifier(deserializers IdentityDeserializerProvider) func(channelID string, signer, message, signature []byte) error {
	return func(channelID string, signer, message, signature []byte) error {
		if len(signer) == 0 || len(signature) == 0 {
			return errors.New("the hints are not signed")
		}
		deserializer, err := deserializers.IdentityDeserializer(channelID)
		if err != nil {
			return err
		}
		id, err := deserializer.DeserializeIdentity(signer)
		if err != nil {
			return errors.WithMessage(err, "hint signer is not a member of the channel")
		}
		if err := id.Validate(); err != nil {
			return errors.WithMessage(err, "hint signer identity is not valid")
		}
		if err := requirePeerRole(id); err != nil {
			return errors.WithMessage(err, "hint signer is not a peer")
		}
		if err := id.Verify(message, signature); err != nil {
			return errors.WithMessage(err, "hint signature is not valid")
		}
		return nil
	}
}

// SignHint signs a speculation hint message with this peer's identity, for the
// endorsers this peer's gateway asks to simulate a proposal speculatively. It
// returns the serialized signer and the signature.
func (g *GatewayShardLog) SignHint(message []byte) (signer, signature []byte, err error) {
	if g.signer == nil {
		return nil, nil, errors.New("this peer has no identity to sign speculation hints with")
	}
	if signer, err = g.signer.Serialize(); err != nil {
		return nil, nil, err
	}
	if signature, err = g.signer.Sign(message); err != nil {
		return nil, nil, err
	}
	return signer, signature, nil
}
