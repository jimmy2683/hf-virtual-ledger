/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"testing"

	"github.com/hyperledger/fabric/core/endorser"
	"github.com/stretchr/testify/require"
)

// TestSignedHints checks VL-02 with a real MSP: hints a peer's gateway signs are
// accepted by endorsers, and nothing a client can produce is
func TestSignedHints(t *testing.T) {
	org := newTestOrg(t)
	verify := HintVerifier(&stubDeserializers{d: org.msp})
	message := endorser.SpeculationHintMessage(testChannel, testShard, []byte("proposal-hash"), 42, 7, true)

	gateway := &GatewayShardLog{signer: org.peers[0]}
	signer, signature, err := gateway.SignHint(message)
	require.NoError(t, err)
	require.NoError(t, verify(testChannel, signer, message, signature), "a peer's gateway signed the hints")

	t.Run("signed by a client", func(t *testing.T) {
		client := &GatewayShardLog{signer: org.client}
		signer, signature, err := client.SignHint(message)
		require.NoError(t, err)
		require.ErrorContains(t, verify(testChannel, signer, message, signature), "hint signer is not a peer")
	})
	t.Run("signature of other hints", func(t *testing.T) {
		other := endorser.SpeculationHintMessage(testChannel, testShard, []byte("proposal-hash"), 42, 8, true)
		require.ErrorContains(t, verify(testChannel, signer, other, signature), "hint signature is not valid")
	})
	t.Run("unsigned", func(t *testing.T) {
		require.ErrorContains(t, verify(testChannel, nil, message, nil), "the hints are not signed")
		require.ErrorContains(t, verify(testChannel, signer, message, nil), "the hints are not signed")
	})
	t.Run("signer not a member", func(t *testing.T) {
		require.ErrorContains(t, verify(testChannel, []byte("garbage"), message, signature), "hint signer is not a member of the channel")
	})
	t.Run("gateway without an identity", func(t *testing.T) {
		_, _, err := (&GatewayShardLog{}).SignHint(message)
		require.ErrorContains(t, err, "no identity to sign speculation hints with")
	})
}
