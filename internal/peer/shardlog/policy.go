/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"github.com/hyperledger/fabric/common/policies"
	"github.com/hyperledger/fabric/core/ledger"
	"github.com/hyperledger/fabric/core/policy"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/pkg/errors"
)

// EndorsementPolicyChecker checks that a set of endorsements satisfies a
// chaincode's endorsement policy
type EndorsementPolicyChecker interface {
	CheckEndorsementPolicy(channel, chaincode string, signatureSet []*protoutil.SignedData) error
}

// TxIDChecker reports whether a transaction ID is already in a channel's ledger.
// A sequencer whose resources implement it refuses to reserve such a transaction,
// which could only fail at commit (DUPLICATE_TXID) and take its readers with it.
type TxIDChecker interface {
	TxIDExists(channel, txID string) (bool, error)
}

// VerifierResources is what the sequencer needs to verify requests
type VerifierResources interface {
	IdentityDeserializerProvider
	EndorsementPolicyChecker
}

// ValidationInfoProvider returns the validation plugin and its arguments for a
// chaincode, as the committer's validator obtains them (the _lifecycle's
// ValidatorCommitter implements it)
type ValidationInfoProvider interface {
	ValidationInfo(channelID, chaincodeName string, qe ledger.SimpleQueryExecutor) (plugin string, args []byte, unexpectedErr error, validationErr error)
}

// builtinValidationPlugin is the name of Fabric's default validation plugin,
// whose argument is the chaincode's endorsement policy (peer.ApplicationPolicy)
const builtinValidationPlugin = "vscc"

// LifecyclePolicyChecker evaluates the chaincode-level endorsement policy of a
// chaincode defined with the _lifecycle, the way the default validation plugin
// does at commit time. Key-level (state-based) and collection-level policies are
// not checked: they depend on state at commit time, and a reservation that fails
// them only makes the transaction and its descendants abort.
type LifecyclePolicyChecker struct {
	ValidationInfo ValidationInfoProvider
	// QueryExecutor returns a query executor on channel's ledger
	QueryExecutor func(channel string) (ledger.QueryExecutor, error)
	Deserializers IdentityDeserializerProvider
	Policies      policies.ChannelPolicyManagerGetter
}

// CheckEndorsementPolicy implements EndorsementPolicyChecker
func (c *LifecyclePolicyChecker) CheckEndorsementPolicy(channel, chaincode string, signatureSet []*protoutil.SignedData) error {
	qe, err := c.QueryExecutor(channel)
	if err != nil {
		return errors.WithMessagef(err, "cannot read the definition of chaincode %s", chaincode)
	}
	plugin, args, unexpectedErr, validationErr := c.ValidationInfo.ValidationInfo(channel, chaincode, qe)
	qe.Done()
	if unexpectedErr != nil {
		return errors.WithMessagef(unexpectedErr, "cannot read the definition of chaincode %s", chaincode)
	}
	if validationErr != nil {
		return errors.WithMessagef(validationErr, "chaincode %s has no usable definition", chaincode)
	}
	switch plugin {
	case "":
		return errors.Errorf("chaincode %s is not defined with the _lifecycle on channel %s", chaincode, channel)
	case builtinValidationPlugin:
	default:
		// the arguments of another plugin have no known meaning
		return errors.Errorf("chaincode %s uses validation plugin %q, whose endorsement policy cannot be checked before ordering", chaincode, plugin)
	}
	deserializer, err := c.Deserializers.IdentityDeserializer(channel)
	if err != nil {
		return err
	}
	evaluator, err := policy.New(deserializer, channel, c.Policies)
	if err != nil {
		return err
	}
	if err := evaluator.Evaluate(args, signatureSet); err != nil {
		return errors.WithMessagef(err, "endorsements do not satisfy the endorsement policy of chaincode %s", chaincode)
	}
	return nil
}
