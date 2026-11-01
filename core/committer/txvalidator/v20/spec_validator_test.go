/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package txvalidator_test

import (
	"testing"

	"github.com/hyperledger/fabric-lib-go/bccsp/sw"
	"github.com/hyperledger/fabric-protos-go-apiv2/common"
	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"github.com/hyperledger/fabric/common/semaphore"
	tmocks "github.com/hyperledger/fabric/core/committer/txvalidator/mocks"
	txvalidatorplugin "github.com/hyperledger/fabric/core/committer/txvalidator/plugin"
	txvalidatorv20 "github.com/hyperledger/fabric/core/committer/txvalidator/v20"
	txvalidatormocks "github.com/hyperledger/fabric/core/committer/txvalidator/v20/mocks"
	plugindispatchermocks "github.com/hyperledger/fabric/core/committer/txvalidator/v20/plugindispatcher/mocks"
	ccp "github.com/hyperledger/fabric/core/common/ccprovider"
	"github.com/hyperledger/fabric/core/handlers/validation/builtin"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
	"github.com/hyperledger/fabric/core/ledger/speculative"
	mocktxvalidator "github.com/hyperledger/fabric/core/mocks/txvalidator"
	"github.com/hyperledger/fabric/core/scc/lscc"
	supportmocks "github.com/hyperledger/fabric/discovery/support/mocks"
	"github.com/hyperledger/fabric/msp"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// setupSpecValidator is setupValidator with the speculative-reads capability set as given
func setupSpecValidator(speculativeReads bool) (*txvalidatorv20.TxValidator, *txvalidatormocks.QueryExecutor) {
	mspmgr := &supportmocks.MSPManager{}
	mockID := &supportmocks.Identity{}
	mockID.SatisfiesPrincipalReturns(nil)
	mockID.GetIdentifierReturns(&msp.IdentityIdentifier{})
	mspmgr.DeserializeIdentityReturns(mockID, nil)

	pm := &plugindispatchermocks.Mapper{}
	factory := &plugindispatchermocks.PluginFactory{}
	pm.On("FactoryByName", txvalidatorplugin.Name("vscc")).Return(factory)
	factory.On("New").Return(&builtin.DefaultValidation{})

	mockQE := &txvalidatormocks.QueryExecutor{}
	mockQE.On("Done").Return(nil)
	mockQE.On("GetState", "lscc", "lscc").Return(nil, nil)
	mockQE.On("GetState", "lscc", "escc").Return(nil, nil)

	mockLedger := &txvalidatormocks.LedgerResources{}
	mockLedger.On("TxIDExists", mock.Anything).Return(false, nil)
	mockLedger.On("NewQueryExecutor").Return(mockQE, nil)

	mockCpmg := &plugindispatchermocks.ChannelPolicyManagerGetter{}
	mockCpmg.On("Manager", mock.Anything).Return(&txvalidatormocks.PolicyManager{})

	ac := &tmocks.ApplicationCapabilities{}
	ac.On("V1_2Validation").Return(true)
	ac.On("V1_3Validation").Return(true)
	ac.On("V2_0Validation").Return(true)
	ac.On("PrivateChannelData").Return(true)
	ac.On("KeyLevelEndorsement").Return(true)
	ac.On("SpeculativeReads").Return(speculativeReads)

	cryptoProvider, _ := sw.NewDefaultSecurityLevelWithKeystore(sw.NewDummyKeyStore())
	v := txvalidatorv20.NewTxValidator(
		"",
		semaphore.New(10),
		&mocktxvalidator.Support{ACVal: ac, MSPManagerVal: mspmgr},
		mockLedger,
		&lscc.SCC{BCCSP: cryptoProvider},
		&txvalidatormocks.CollectionResources{},
		pm,
		mockCpmg,
		cryptoProvider,
	)

	ccID := "mycc"
	mockQE.On("GetState", "lscc", ccID).Return(protoutil.MarshalOrPanic(&ccp.ChaincodeData{
		Name:    ccID,
		Version: ccVersion,
		Vscc:    "vscc",
		Policy:  signedByAnyMember([]string{"SampleOrg"}),
	}), nil)
	mockQE.On("GetStateMetadata", ccID, "key").Return(nil, nil)
	// no chaincode is defined for the reserved namespace
	mockQE.On("GetState", "lscc", speculative.Namespace).Return(nil, nil)
	return v, mockQE
}

func specRWSet(t *testing.T, reservedNsWrites map[string][]byte) []byte {
	b := rwsetutil.NewRWSetBuilder()
	b.AddToWriteSet("mycc", "key", []byte("value"))
	for k, v := range reservedNsWrites {
		b.AddToWriteSet(speculative.Namespace, k, v)
	}
	sim, err := b.GetTxSimulationResults()
	require.NoError(t, err)
	bytes, err := sim.GetPubSimulationBytes()
	require.NoError(t, err)
	return bytes
}

func validateSpecTx(t *testing.T, v *txvalidatorv20.TxValidator, rwset []byte) *common.Block {
	tx := getEnv("mycc", nil, rwset, t)
	b := &common.Block{Data: &common.BlockData{Data: [][]byte{protoutil.MarshalOrPanic(tx)}}, Header: &common.BlockHeader{Number: 2}}
	require.NoError(t, v.Validate(b))
	return b
}

func TestSpecMarkerAcceptedWithCapability(t *testing.T) {
	v, _ := setupSpecValidator(true)
	b := validateSpecTx(t, v, specRWSet(t, map[string][]byte{speculative.MarkerKey: speculative.MarkerValue}))
	assertValid(b, t)
}

func TestSpecReservedNamespaceRejectedWithCapability(t *testing.T) {
	tests := map[string]map[string][]byte{
		"wrong marker value": {speculative.MarkerKey: []byte("x")},
		"forged record":      {speculative.LastWriterKey("mycc", "key"): []byte("tx-forged")},
		"marker plus record": {
			speculative.MarkerKey:                    speculative.MarkerValue,
			speculative.LastWriterKey("mycc", "key"): []byte("tx-forged"),
		},
	}
	for name, writes := range tests {
		t.Run(name, func(t *testing.T) {
			v, _ := setupSpecValidator(true)
			b := validateSpecTx(t, v, specRWSet(t, writes))
			assertInvalid(b, t, peer.TxValidationCode_ILLEGAL_WRITESET)
		})
	}
}

// Without the capability, the marker is a write to an undefined namespace, exactly as
// a peer without this change sees it.
func TestSpecMarkerRejectedWithoutCapability(t *testing.T) {
	v, _ := setupSpecValidator(false)
	b := validateSpecTx(t, v, specRWSet(t, map[string][]byte{speculative.MarkerKey: speculative.MarkerValue}))
	assertInvalid(b, t, peer.TxValidationCode_INVALID_CHAINCODE)
}
