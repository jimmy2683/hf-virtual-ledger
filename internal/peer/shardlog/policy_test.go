/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/hyperledger/fabric-lib-go/bccsp/sw"
	cb "github.com/hyperledger/fabric-protos-go-apiv2/common"
	pb "github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"github.com/hyperledger/fabric/common/policies"
	"github.com/hyperledger/fabric/common/policydsl"
	"github.com/hyperledger/fabric/core/endorser"
	"github.com/hyperledger/fabric/core/ledger"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
	"github.com/hyperledger/fabric/core/ledger/speculative"
	"github.com/hyperledger/fabric/internal/cryptogen/ca"
	cryptomsp "github.com/hyperledger/fabric/internal/cryptogen/msp"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/hyperledger/fabric/msp"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
)

// testOrg is a real MSP with NodeOUs, two peers and a client
type testOrg struct {
	msp    msp.MSP
	peers  []msp.SigningIdentity
	client msp.SigningIdentity
}

func newTestOrg(t *testing.T) *testOrg {
	t.Helper()
	dir := t.TempDir()
	signCA, err := ca.NewCA(filepath.Join(dir, "ca"), "org1.example.com", "ca", "", "", "", "", "", "", "ecdsa")
	require.NoError(t, err)
	tlsCA, err := ca.NewCA(filepath.Join(dir, "tlsca"), "org1.example.com", "tlsca", "", "", "", "", "", "", "ecdsa")
	require.NoError(t, err)
	load := func(name string, nodeType int) (msp.MSP, msp.SigningIdentity) {
		nodeDir := filepath.Join(dir, name)
		require.NoError(t, cryptomsp.GenerateLocalMSP(nodeDir, name, nil, signCA, tlsCA, nodeType, true, "ecdsa"))
		mspDir := filepath.Join(nodeDir, "msp")
		conf, err := msp.GetLocalMspConfig(mspDir, nil, "Org1MSP")
		require.NoError(t, err)
		ks, err := sw.NewFileBasedKeyStore(nil, filepath.Join(mspDir, "keystore"), true)
		require.NoError(t, err)
		cryptoProvider, err := sw.NewDefaultSecurityLevelWithKeystore(sw.NewDummyKeyStore())
		require.NoError(t, err)
		m, err := msp.NewBccspMspWithKeyStore(msp.MSPv1_4_3, ks, cryptoProvider)
		require.NoError(t, err)
		require.NoError(t, m.Setup(conf))
		id, err := m.GetDefaultSigningIdentity()
		require.NoError(t, err)
		return m, id
	}
	org := &testOrg{}
	var peer0, peer1 msp.SigningIdentity
	org.msp, peer0 = load("peer0.org1.example.com", cryptomsp.PEER)
	_, peer1 = load("peer1.org1.example.com", cryptomsp.PEER)
	_, org.client = load("client1@org1.example.com", cryptomsp.CLIENT)
	org.peers = []msp.SigningIdentity{peer0, peer1}
	return org
}

// endorse returns signer's endorsement of payload
func endorse(t *testing.T, signer msp.SigningIdentity, payload []byte) *pb.Endorsement {
	t.Helper()
	endorser, err := signer.Serialize()
	require.NoError(t, err)
	sig, err := signer.Sign(append(append([]byte(nil), payload...), endorser...))
	require.NoError(t, err)
	return &pb.Endorsement{Endorser: endorser, Signature: sig}
}

// clientProposal returns a proposal for the test shard signed by org's client,
// and a response payload to it that writes acctA
func clientProposal(t *testing.T, org *testOrg) (*pb.SignedProposal, []byte) {
	t.Helper()
	creator, err := org.client.Serialize()
	require.NoError(t, err)
	prop, _, err := protoutil.CreateChaincodeProposal(cb.HeaderType_ENDORSER_TRANSACTION, testChannel, &pb.ChaincodeInvocationSpec{
		ChaincodeSpec: &pb.ChaincodeSpec{ChaincodeId: &pb.ChaincodeID{Name: testShard}, Input: &pb.ChaincodeInput{Args: [][]byte{[]byte("f")}}},
	}, creator)
	require.NoError(t, err)
	propBytes := protoutil.MarshalOrPanic(prop)
	sig, err := org.client.Sign(propBytes)
	require.NoError(t, err)
	sp := &pb.SignedProposal{ProposalBytes: propBytes, Signature: sig}
	up, err := endorser.UnpackProposal(sp)
	require.NoError(t, err)

	b := rwsetutil.NewRWSetBuilder()
	b.AddToWriteSet(testShard, "acctA", []byte("1000000"))
	b.AddToWriteSet(speculative.Namespace, speculative.MarkerKey, speculative.MarkerValue)
	sim, err := b.GetTxSimulationResults()
	require.NoError(t, err)
	results, err := sim.GetPubSimulationBytes()
	require.NoError(t, err)
	prp, err := protoutil.GetBytesProposalResponsePayload(up.ProposalHash, &pb.Response{Status: 200}, results, nil, &pb.ChaincodeID{Name: testShard})
	require.NoError(t, err)
	return sp, prp
}

// reserveRequestWith returns a reserve request carrying endorsements in the
// endorsements field, or, if legacy, the first one in the proposal response
func reserveRequestWith(sp *pb.SignedProposal, prp []byte, legacy bool, endorsements ...*pb.Endorsement) *shardlogpb.ReserveRequest {
	resp := &pb.ProposalResponse{Response: &pb.Response{Status: 200}, Payload: prp}
	req := &shardlogpb.ReserveRequest{
		Channel:        testChannel,
		Shard:          testShard,
		Snapshot:       &shardlogpb.Position{},
		SignedProposal: protoutil.MarshalOrPanic(sp),
	}
	if legacy {
		resp.Endorsement = endorsements[0]
	} else {
		for _, e := range endorsements {
			req.Endorsements = append(req.Endorsements, protoutil.MarshalOrPanic(e))
		}
	}
	req.ProposalResponse = protoutil.MarshalOrPanic(resp)
	return req
}

type stubValidationInfo struct {
	plugin                       string
	args                         []byte
	unexpectedErr, validationErr error
}

func (s *stubValidationInfo) ValidationInfo(_, _ string, _ ledger.SimpleQueryExecutor) (string, []byte, error, error) {
	return s.plugin, s.args, s.unexpectedErr, s.validationErr
}

type stubQueryExecutor struct {
	ledger.QueryExecutor
	done int
}

func (s *stubQueryExecutor) Done() { s.done++ }

type stubPolicyManager struct{}

func (stubPolicyManager) GetPolicy(string) (policies.Policy, bool)  { return nil, false }
func (stubPolicyManager) Manager([]string) (policies.Manager, bool) { return nil, false }
func stubPolicyManagers() policies.ChannelPolicyManagerGetter {
	return policies.PolicyManagerGetterFunc(func(string) policies.Manager { return stubPolicyManager{} })
}
func vsccPolicy(t *testing.T, expr string) *stubValidationInfo {
	return &stubValidationInfo{plugin: "vscc", args: applicationPolicy(t, expr)}
}
func newPolicyResources(org *testOrg, vi *stubValidationInfo) *mspResources {
	return newMSPResources(org.msp, vi)
}

func applicationPolicy(t *testing.T, expr string) []byte {
	t.Helper()
	env, err := policydsl.FromString(expr)
	require.NoError(t, err)
	return protoutil.MarshalOrPanic(&pb.ApplicationPolicy{Type: &pb.ApplicationPolicy_SignaturePolicy{SignaturePolicy: env}})
}

// mspResources verifies with a real MSP and a LifecyclePolicyChecker
type mspResources struct {
	*stubDeserializers
	checker *LifecyclePolicyChecker
	qe      *stubQueryExecutor
}

func newMSPResources(d msp.IdentityDeserializer, vi ValidationInfoProvider) *mspResources {
	r := &mspResources{stubDeserializers: &stubDeserializers{d: d}, qe: &stubQueryExecutor{}}
	r.checker = &LifecyclePolicyChecker{
		ValidationInfo: vi,
		QueryExecutor:  func(string) (ledger.QueryExecutor, error) { return r.qe, nil },
		Deserializers:  r.stubDeserializers,
		Policies:       stubPolicyManagers(),
	}
	return r
}

func (r *mspResources) CheckEndorsementPolicy(channel, chaincode string, signatureSet []*protoutil.SignedData) error {
	return r.checker.CheckEndorsementPolicy(channel, chaincode, signatureSet)
}

// TestVerifyReservationEndorsements is the regression test of issue VL-01: a
// reservation must carry endorsements by peers that satisfy the chaincode's
// endorsement policy; a client can no longer endorse its own transaction.
func TestVerifyReservationEndorsements(t *testing.T) {
	org := newTestOrg(t)
	sp, prp := clientProposal(t, org)
	peer0, peer1 := endorse(t, org.peers[0], prp), endorse(t, org.peers[1], prp)
	client := endorse(t, org.client, prp)
	// a peer's identity with a signature it did not make
	forged := &pb.Endorsement{Endorser: peer0.GetEndorser(), Signature: client.GetSignature()}

	onePeer := "OR('Org1MSP.peer')"
	twoPeers := "OutOf(2, 'Org1MSP.peer', 'Org1MSP.peer')"
	anyMember := "OR('Org1MSP.member')"
	for _, tc := range []struct {
		name         string
		policy       string
		legacy       bool
		endorsements []*pb.Endorsement
		errContains  string
	}{
		{name: "one peer satisfies the policy", policy: onePeer, endorsements: []*pb.Endorsement{peer0}},
		{name: "legacy request with the endorsement in the response", policy: onePeer, legacy: true, endorsements: []*pb.Endorsement{peer0}},
		{name: "two peers satisfy a two-peer policy", policy: twoPeers, endorsements: []*pb.Endorsement{peer0, peer1}},
		{name: "a client endorsing its own transaction", policy: onePeer, endorsements: []*pb.Endorsement{client}, errContains: "endorser 0 is not a peer"},
		{name: "a client endorsing even under a member policy", policy: anyMember, endorsements: []*pb.Endorsement{client}, errContains: "endorser 0 is not a peer"},
		{name: "legacy request endorsed by the client", policy: onePeer, legacy: true, endorsements: []*pb.Endorsement{client}, errContains: "endorser 0 is not a peer"},
		{name: "a client endorsement next to a peer's", policy: onePeer, endorsements: []*pb.Endorsement{peer0, client}, errContains: "endorser 1 is not a peer"},
		{name: "one peer for a two-peer policy", policy: twoPeers, endorsements: []*pb.Endorsement{peer0}, errContains: "do not satisfy the endorsement policy"},
		{name: "the same peer twice for a two-peer policy", policy: twoPeers, endorsements: []*pb.Endorsement{peer0, peer0}, errContains: "do not satisfy the endorsement policy"},
		{name: "a peer identity with a forged signature", policy: onePeer, endorsements: []*pb.Endorsement{forged}, errContains: "do not satisfy the endorsement policy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resources := newPolicyResources(org, vsccPolicy(t, tc.policy))
			r, err := verifyReservation(&stubACL{}, resources, reserveRequestWith(sp, prp, tc.legacy, tc.endorsements...))
			if tc.errContains != "" {
				require.ErrorContains(t, err, tc.errContains)
				require.Nil(t, r)
				return
			}
			require.NoError(t, err)
			require.Len(t, r.writes, 1)
			require.Equal(t, "acctA", r.writes[0].GetKey())
			require.Equal(t, 1, resources.qe.done, "the query executor is released")
		})
	}
}

// TestSequencerRejectsClientEndorsedReservation checks VL-01 end to end through
// the Reserve RPC: the reservation is refused and nothing enters the log
func TestSequencerRejectsClientEndorsedReservation(t *testing.T) {
	org := newTestOrg(t)
	sp, prp := clientProposal(t, org)
	seq, err := NewSequencer(SequencerConfig{Shards: map[string][]string{testChannel: {testShard}}}, &stubACL{}, newPolicyResources(org, vsccPolicy(t, "OR('Org1MSP.peer')")))
	require.NoError(t, err)

	_, err = seq.Reserve(t.Context(), reserveRequestWith(sp, prp, false, endorse(t, org.client, prp)))
	requireCode(t, err, codes.PermissionDenied)
	l, err := seq.shardLog(testChannel, testShard)
	require.NoError(t, err)
	require.Zero(t, l.position().GetIndex(), "nothing was appended")

	resp, err := seq.Reserve(t.Context(), reserveRequestWith(sp, prp, false, endorse(t, org.peers[0], prp)))
	require.NoError(t, err)
	require.Equal(t, uint64(1), resp.GetPosition().GetIndex())
}

func TestLifecyclePolicyChecker(t *testing.T) {
	org := newTestOrg(t)
	_, prp := clientProposal(t, org)
	e := endorse(t, org.peers[0], prp)
	signatureSet := []*protoutil.SignedData{{Data: append(append([]byte(nil), prp...), e.GetEndorser()...), Identity: e.GetEndorser(), Signature: e.GetSignature()}}

	for _, tc := range []struct {
		name        string
		vi          *stubValidationInfo
		qeErr       error
		errContains string
	}{
		{name: "satisfied", vi: vsccPolicy(t, "OR('Org1MSP.peer')")},
		{name: "not satisfied", vi: vsccPolicy(t, "OR('Org2MSP.peer')"), errContains: "do not satisfy the endorsement policy of chaincode " + testShard},
		{name: "not defined with the _lifecycle", vi: &stubValidationInfo{}, errContains: "is not defined with the _lifecycle"},
		{name: "custom validation plugin", vi: &stubValidationInfo{plugin: "custom", args: []byte("x")}, errContains: `uses validation plugin "custom"`},
		{name: "unexpected error", vi: &stubValidationInfo{unexpectedErr: errors.New("disk")}, errContains: "cannot read the definition of chaincode " + testShard + ": disk"},
		{name: "validation error", vi: &stubValidationInfo{validationErr: errors.New("bad definition")}, errContains: "has no usable definition: bad definition"},
		{name: "no ledger", vi: vsccPolicy(t, "OR('Org1MSP.peer')"), qeErr: errors.New("no channel"), errContains: "no channel"},
		{name: "malformed policy", vi: &stubValidationInfo{plugin: "vscc", args: []byte("not a policy")}, errContains: "do not satisfy the endorsement policy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newPolicyResources(org, tc.vi)
			if tc.qeErr != nil {
				r.checker.QueryExecutor = func(string) (ledger.QueryExecutor, error) { return nil, tc.qeErr }
			}
			err := r.CheckEndorsementPolicy(testChannel, testShard, signatureSet)
			if tc.errContains == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.errContains)
			}
			if tc.qeErr == nil {
				require.Equal(t, 1, r.qe.done, "the query executor is released")
			}
		})
	}
}
