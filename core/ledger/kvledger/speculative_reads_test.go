/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package kvledger

import (
	"testing"

	"github.com/hyperledger/fabric-protos-go-apiv2/common"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/stretchr/testify/require"
)

// configBlockWith returns a config block whose application group has caps, or
// no application group when caps is nil
func configBlockWith(caps map[string]*common.Capability) *common.Block {
	config := &common.Config{ChannelGroup: &common.ConfigGroup{Groups: map[string]*common.ConfigGroup{}}}
	if caps != nil {
		config.ChannelGroup.Groups["Application"] = &common.ConfigGroup{Values: map[string]*common.ConfigValue{
			"Capabilities": {Value: protoutil.MarshalOrPanic(&common.Capabilities{Capabilities: caps})},
		}}
	}
	payload := &common.Payload{Data: protoutil.MarshalOrPanic(&common.ConfigEnvelope{Config: config})}
	env := &common.Envelope{Payload: protoutil.MarshalOrPanic(payload)}
	return &common.Block{Header: &common.BlockHeader{Number: 3}, Data: &common.BlockData{Data: [][]byte{protoutil.MarshalOrPanic(env)}}}
}

// Recovery recommits a lost block with the speculative-reads option the committer
// used, read from the channel configuration (it decides how the reserved Virtual
// Ledger namespace is applied)
func TestSpeculativeReadsIn(t *testing.T) {
	for name, tt := range map[string]struct {
		caps    map[string]*common.Capability
		enabled bool
	}{
		"capability and V2_5":     {map[string]*common.Capability{"V2_5": {}, "VL_SPECULATIVE_READS": {}}, true},
		"capability without V2_5": {map[string]*common.Capability{"V2_0": {}, "VL_SPECULATIVE_READS": {}}, false},
		"V2_5 only":               {map[string]*common.Capability{"V2_5": {}}, false},
		"no application group":    {nil, false},
	} {
		t.Run(name, func(t *testing.T) {
			enabled, err := speculativeReadsIn(configBlockWith(tt.caps))
			require.NoError(t, err)
			require.Equal(t, tt.enabled, enabled)
		})
	}
	_, err := speculativeReadsIn(&common.Block{Data: &common.BlockData{Data: [][]byte{{0xff}}}})
	require.Error(t, err)
}
