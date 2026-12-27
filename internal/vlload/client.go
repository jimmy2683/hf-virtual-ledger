/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

// Package vlload is a distributed load generator for the Virtual Ledger
// evaluation. Clients send bank transfers on shared hot accounts through Fabric
// Gateways, retry each transfer until it commits (closed loop) or at a fixed
// arrival rate (open loop), and classify every attempt by its outcome. Several
// workers on different hosts write JSON results that Merge combines; Verify then
// checks every peer's state against what the workers committed.
package vlload

import (
	"context"
	"crypto/ecdsa"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/hyperledger/fabric-lib-go/bccsp/utils"
	"github.com/hyperledger/fabric-protos-go-apiv2/common"
	"github.com/hyperledger/fabric-protos-go-apiv2/gateway"
	"github.com/hyperledger/fabric-protos-go-apiv2/msp"
	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/pkg/errors"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Identity is a client's MSP identity with an ECDSA signing key
type Identity struct {
	mspID string
	cert  []byte // PEM
	key   *ecdsa.PrivateKey
}

// LoadIdentity reads a PEM certificate and a PEM (PKCS#8 or SEC 1) ECDSA key
func LoadIdentity(mspID, certFile, keyFile string) (*Identity, error) {
	cert, err := os.ReadFile(certFile)
	if err != nil {
		return nil, err
	}
	keyPEM, err := os.ReadFile(keyFile)
	if err != nil {
		return nil, err
	}
	block, _ := pem.Decode(keyPEM)
	if block == nil {
		return nil, errors.Errorf("%s holds no PEM key", keyFile)
	}
	var key any
	if key, err = x509.ParsePKCS8PrivateKey(block.Bytes); err != nil {
		if key, err = x509.ParseECPrivateKey(block.Bytes); err != nil {
			return nil, errors.Wrapf(err, "parsing %s", keyFile)
		}
	}
	ecKey, ok := key.(*ecdsa.PrivateKey)
	if !ok {
		return nil, errors.Errorf("%s is not an ECDSA key", keyFile)
	}
	return &Identity{mspID: mspID, cert: cert, key: ecKey}, nil
}

// Serialize returns the identity as Fabric serializes it
func (id *Identity) Serialize() ([]byte, error) {
	return proto.Marshal(&msp.SerializedIdentity{Mspid: id.mspID, IdBytes: id.cert})
}

// Sign signs msg as Fabric requires: ECDSA over SHA-256, with a low S
func (id *Identity) Sign(msg []byte) ([]byte, error) {
	digest := sha256.Sum256(msg)
	sig, err := ecdsa.SignASN1(rand.Reader, id.key, digest[:])
	if err != nil {
		return nil, err
	}
	return utils.SignatureToLowS(&id.key.PublicKey, sig)
}

// Client sends transactions through one Fabric Gateway
type Client struct {
	GW gateway.GatewayClient
	// Endorser, if set, is the same peer's endorser service: Balances then
	// queries that peer itself, where the gateway may route a query elsewhere
	Endorser  peer.EndorserClient
	ID        *Identity
	Channel   string
	Chaincode string
}

// Transfer moves amount from one account to another
type Transfer struct {
	TxID   string `json:"txId"`
	From   string `json:"from"`
	To     string `json:"to"`
	Amount int64  `json:"amount"`
}

// Timings are the parts of one attempt that completed
type Timings struct {
	Endorse, Submit, Total time.Duration
}

// Outcome classes besides a validation code name (VALID, MVCC_READ_CONFLICT,
// SPECULATIVE_READ_CONFLICT, ...): the stage that failed and its gRPC code
func endorseFailed(err error) string { return "endorse:" + status.Code(err).String() }
func submitFailed(err error) string  { return "submit:" + status.Code(err).String() }
func statusFailed(err error) string  { return "status:" + status.Code(err).String() }

// ambiguous reports whether an outcome leaves it unknown whether the transfer
// committed: it was submitted, but its status was not learned
func ambiguous(outcome string) bool {
	return len(outcome) > 7 && (outcome[:7] == "submit:" || outcome[:7] == "status:")
}

// Attempt endorses, submits and waits for one transfer, and returns its outcome.
// t.TxID is set to the attempt's transaction ID.
func (c *Client) Attempt(ctx context.Context, t *Transfer) (string, Timings) {
	var tm Timings
	sp, txID, err := c.proposal("transfer", t.From, t.To, strconv.FormatInt(t.Amount, 10))
	if err != nil {
		return "client:" + err.Error(), tm
	}
	t.TxID = txID
	start := time.Now()
	resp, err := c.GW.Endorse(ctx, &gateway.EndorseRequest{TransactionId: txID, ChannelId: c.Channel, ProposedTransaction: sp})
	if err != nil {
		return endorseFailed(err), tm
	}
	tm.Endorse = time.Since(start)
	env := resp.GetPreparedTransaction()
	if env.Signature, err = c.ID.Sign(env.GetPayload()); err != nil {
		return "client:" + err.Error(), tm
	}
	submitStart := time.Now()
	if _, err := c.GW.Submit(ctx, &gateway.SubmitRequest{TransactionId: txID, ChannelId: c.Channel, PreparedTransaction: env}); err != nil {
		return submitFailed(err), tm
	}
	tm.Submit = time.Since(submitStart)
	st, err := c.commitStatus(ctx, txID)
	if err != nil {
		return statusFailed(err), tm
	}
	tm.Total = time.Since(start)
	return st.GetResult().String(), tm
}

// Balances reads accounts (a query, never submitted): from the peer's own
// endorser when Endorser is set, otherwise through the gateway, which may ask
// another peer of its organisation
func (c *Client) Balances(ctx context.Context, accounts []string) (map[string]int64, error) {
	args := append([]string{"balances"}, accounts...)
	sp, txID, err := c.proposal(args...)
	if err != nil {
		return nil, err
	}
	var payload []byte
	if c.Endorser != nil {
		resp, err := c.Endorser.ProcessProposal(ctx, sp)
		if err != nil {
			return nil, err
		}
		if st := resp.GetResponse().GetStatus(); st != 200 {
			return nil, errors.Errorf("balances query failed with status %d: %s", st, resp.GetResponse().GetMessage())
		}
		payload = resp.GetResponse().GetPayload()
	} else {
		resp, err := c.GW.Evaluate(ctx, &gateway.EvaluateRequest{TransactionId: txID, ChannelId: c.Channel, ProposedTransaction: sp})
		if err != nil {
			return nil, err
		}
		payload = resp.GetResult().GetPayload()
	}
	out := map[string]int64{}
	if err := json.Unmarshal(payload, &out); err != nil {
		return nil, errors.Wrap(err, "malformed balances")
	}
	return out, nil
}

func (c *Client) proposal(args ...string) (*peer.SignedProposal, string, error) {
	creator, err := c.ID.Serialize()
	if err != nil {
		return nil, "", err
	}
	input := make([][]byte, len(args))
	for i, a := range args {
		input[i] = []byte(a)
	}
	prop, txID, err := protoutil.CreateChaincodeProposal(common.HeaderType_ENDORSER_TRANSACTION, c.Channel, &peer.ChaincodeInvocationSpec{
		ChaincodeSpec: &peer.ChaincodeSpec{ChaincodeId: &peer.ChaincodeID{Name: c.Chaincode}, Input: &peer.ChaincodeInput{Args: input}},
	}, creator)
	if err != nil {
		return nil, "", err
	}
	sp, err := protoutil.GetSignedProposal(prop, c.ID)
	if err != nil {
		return nil, "", fmt.Errorf("signing the proposal: %w", err)
	}
	return sp, txID, nil
}

func (c *Client) commitStatus(ctx context.Context, txID string) (*gateway.CommitStatusResponse, error) {
	idBytes, err := c.ID.Serialize()
	if err != nil {
		return nil, err
	}
	req, err := proto.Marshal(&gateway.CommitStatusRequest{ChannelId: c.Channel, Identity: idBytes, TransactionId: txID})
	if err != nil {
		return nil, err
	}
	sig, err := c.ID.Sign(req)
	if err != nil {
		return nil, err
	}
	return c.GW.CommitStatus(ctx, &gateway.SignedCommitStatusRequest{Request: req, Signature: sig})
}
