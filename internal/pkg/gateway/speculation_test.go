/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package gateway

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	cp "github.com/hyperledger/fabric-protos-go-apiv2/common"
	dp "github.com/hyperledger/fabric-protos-go-apiv2/discovery"
	pb "github.com/hyperledger/fabric-protos-go-apiv2/gateway"
	"github.com/hyperledger/fabric-protos-go-apiv2/msp"
	ab "github.com/hyperledger/fabric-protos-go-apiv2/orderer"
	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	coreendorser "github.com/hyperledger/fabric/core/endorser"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
	"github.com/hyperledger/fabric/core/ledger/speculative"
	"github.com/hyperledger/fabric/internal/pkg/gateway/mocks"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type reserveCall struct {
	channel, shard          string
	epoch, index            uint64
	signedProposal, payload []byte
	endorsements            [][]byte
}

type fakeShardLog struct {
	mu             sync.Mutex
	isShard        bool
	epoch, index   uint64
	positionErr    error
	reserveErr     error
	reserveErrs    []error // returned by successive calls before reserveErr
	confirmHandled bool
	confirmErr     error
	positions      int
	reserves       []reserveCall
	confirms       [][]byte
	signErr        error
	signed         [][]byte // hint messages signed
}

func (f *fakeShardLog) SignHint(message []byte) ([]byte, []byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.signed = append(f.signed, message)
	if f.signErr != nil {
		return nil, nil, f.signErr
	}
	return []byte("gateway-peer"), []byte("hint-signature"), nil
}

func (f *fakeShardLog) IsShard(channel, chaincode string) bool {
	return f.isShard && channel == testChannel && chaincode == testChaincode
}

func (f *fakeShardLog) CurrentPosition(context.Context, string, string, []byte) (uint64, uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.positions++
	return f.epoch, f.index, f.positionErr
}

func (f *fakeShardLog) Reserve(_ context.Context, channel, shard string, epoch, index uint64, signedProposal, proposalResponse []byte, endorsements [][]byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	resp := &peer.ProposalResponse{}
	if err := proto.Unmarshal(proposalResponse, resp); err != nil {
		return err
	}
	f.reserves = append(f.reserves, reserveCall{channel, shard, epoch, index, signedProposal, resp.GetPayload(), endorsements})
	if len(f.reserveErrs) > 0 {
		err := f.reserveErrs[0]
		f.reserveErrs = f.reserveErrs[1:]
		return err
	}
	return f.reserveErr
}

func (f *fakeShardLog) Confirm(_ context.Context, _, _ string, envelope []byte) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.confirms = append(f.confirms, envelope)
	return f.confirmHandled, f.confirmErr
}

var twoOrgPlan = endorsementPlan{
	"g1": {{endorser: localhostMock, height: 3}},
	"g2": {{endorser: peer1Mock, height: 3}},
}

func speculationHints(ctx context.Context) []string {
	md, _ := metadata.FromOutgoingContext(ctx)
	var hints []string
	for _, k := range speculationMetadataKeys {
		hints = append(hints, md.Get(k)...)
	}
	return hints
}

// endorseAndSign endorses the test proposal and signs the prepared transaction
func endorseAndSign(t *testing.T, test *preparedTest) (*pb.EndorseResponse, error) {
	resp, err := test.server.Endorse(test.ctx, &pb.EndorseRequest{ProposedTransaction: test.signedProposal})
	if err == nil {
		resp.GetPreparedTransaction().Signature = []byte("mysignature")
	}
	return resp, err
}

// speculativeEndorsements makes every endorser of the test return the result of a
// speculative simulation of the test chaincode: a write, and the marker
func speculativeEndorsements(t *testing.T, test *preparedTest) {
	b := rwsetutil.NewRWSetBuilder()
	b.AddToWriteSet(testChaincode, "k", []byte("v"))
	b.AddToWriteSet(speculative.Namespace, speculative.MarkerKey, speculative.MarkerValue)
	sim, err := b.GetTxSimulationResults()
	require.NoError(t, err)
	results, err := sim.GetPubSimulationBytes()
	require.NoError(t, err)
	respond := func(endorser string) *peer.ProposalResponse {
		response := &peer.Response{Status: 200, Payload: []byte("mock_response")}
		action := &peer.ChaincodeAction{Response: response, Results: results}
		payload := &peer.ProposalResponsePayload{ProposalHash: []byte{}, Extension: marshal(action, t)}
		return &peer.ProposalResponse{Payload: marshal(payload, t), Response: response, Endorsement: &peer.Endorsement{Endorser: []byte(endorser)}}
	}
	test.localEndorser.ProcessProposalReturns(respond(localhostMock.address), nil)
	for _, e := range endorsers {
		if c, ok := e.client.(*mocks.EndorserClient); ok && c != test.localEndorser {
			c.ProcessProposalReturns(respond(e.address), nil)
		}
	}
}

func TestSpeculativeEndorseAndSubmit(t *testing.T) {
	test := prepareTest(t, &testDef{plan: twoOrgPlan})
	speculativeEndorsements(t, test)
	sl := &fakeShardLog{isShard: true, epoch: 42, index: 7, confirmHandled: true}
	test.server.SetShardLog(sl)

	resp, err := endorseAndSign(t, test)
	require.NoError(t, err)

	// every endorser simulated at the same position
	require.Equal(t, 1, sl.positions)
	localCtx, _, _ := test.localEndorser.ProcessProposalArgsForCall(0)
	require.Equal(t, []string{"42", "7", "true", "gateway-peer", "hint-signature"}, speculationHints(localCtx))
	remoteCtx, _, _ := endorsers[peer1Mock.address].client.(*mocks.EndorserClient).ProcessProposalArgsForCall(0)
	require.Equal(t, []string{"42", "7", "true", "gateway-peer", "hint-signature"}, speculationHints(remoteCtx))
	// the gateway signed the hints for exactly this proposal (VL-02)
	up, err := coreendorser.UnpackProposal(test.signedProposal)
	require.NoError(t, err)
	require.Equal(t, [][]byte{coreendorser.SpeculationHintMessage(testChannel, testChaincode, up.ProposalHash, 42, 7, true)}, sl.signed)

	// the endorsed transaction was reserved at that position, with its payload
	require.Len(t, sl.reserves, 1)
	r := sl.reserves[0]
	require.Equal(t, testChannel, r.channel)
	require.Equal(t, testChaincode, r.shard)
	require.Equal(t, uint64(42), r.epoch)
	require.Equal(t, uint64(7), r.index)
	require.Equal(t, protoutil.MarshalOrPanic(test.signedProposal), r.signedProposal)
	payload, err := protoutil.UnmarshalPayload(resp.GetPreparedTransaction().GetPayload())
	require.NoError(t, err)
	tx, err := protoutil.UnmarshalTransaction(payload.GetData())
	require.NoError(t, err)
	ccPayload, err := protoutil.UnmarshalChaincodeActionPayload(tx.GetActions()[0].GetPayload())
	require.NoError(t, err)
	require.Equal(t, ccPayload.GetAction().GetProposalResponsePayload(), r.payload)
	// every endorsement goes to the sequencer, so that it can check the policy
	endorsements := ccPayload.GetAction().GetEndorsements()
	require.Len(t, endorsements, 2, "two organisations endorsed")
	require.Len(t, r.endorsements, len(endorsements))
	for i, e := range endorsements {
		require.Equal(t, protoutil.MarshalOrPanic(e), r.endorsements[i])
	}

	// the signed transaction is submitted through the shard log, not broadcast
	submitResp, err := test.server.Submit(test.ctx, &pb.SubmitRequest{PreparedTransaction: resp.GetPreparedTransaction(), ChannelId: testChannel})
	require.NoError(t, err)
	require.True(t, proto.Equal(&pb.SubmitResponse{}, submitResp))
	require.Len(t, sl.confirms, 1)
	require.Equal(t, protoutil.MarshalOrPanic(resp.GetPreparedTransaction()), sl.confirms[0])
	for _, o := range ordererMocks {
		require.Zero(t, o.client.(*mocks.ABClient).BroadcastCallCount())
	}
}

func TestSpeculationNotUsed(t *testing.T) {
	tests := map[string]*fakeShardLog{
		"not a shard":            {isShard: false},
		"shard log unavailable":  {isShard: true, positionErr: errors.New("connection refused")},
		"hints cannot be signed": {isShard: true, epoch: 42, index: 7, signErr: errors.New("no signing identity")},
	}
	for name, sl := range tests {
		t.Run(name, func(t *testing.T) {
			test := prepareTest(t, &testDef{plan: twoOrgPlan})
			test.server.SetShardLog(sl)
			_, err := endorseAndSign(t, test)
			require.NoError(t, err)
			localCtx, _, _ := test.localEndorser.ProcessProposalArgsForCall(0)
			require.Empty(t, speculationHints(localCtx))
			require.Empty(t, sl.reserves)
		})
	}

	t.Run("no shard log", func(t *testing.T) {
		test := prepareTest(t, &testDef{plan: twoOrgPlan})
		_, err := endorseAndSign(t, test)
		require.NoError(t, err)
		localCtx, _, _ := test.localEndorser.ProcessProposalArgsForCall(0)
		require.Empty(t, speculationHints(localCtx))
	})
}

func TestSpeculationReserveFailures(t *testing.T) {
	t.Run("admission conflict fails the endorsement", func(t *testing.T) {
		test := prepareTest(t, &testDef{plan: twoOrgPlan})
		speculativeEndorsements(t, test)
		test.server.SetShardLog(&fakeShardLog{isShard: true, reserveErr: status.Error(codes.Aborted, "conflict")})
		_, err := endorseAndSign(t, test)
		require.Equal(t, codes.Aborted, status.Code(err))
		require.ErrorContains(t, err, "retry")
	})
	t.Run("other failures return the transaction unreserved", func(t *testing.T) {
		test := prepareTest(t, &testDef{plan: twoOrgPlan})
		speculativeEndorsements(t, test)
		sl := &fakeShardLog{isShard: true, reserveErr: status.Error(codes.Unavailable, "down")}
		test.server.SetShardLog(sl)
		resp, err := endorseAndSign(t, test)
		require.NoError(t, err)
		require.NotNil(t, resp.GetPreparedTransaction())
		require.Len(t, sl.reserves, 1)
	})
}

func TestSpeculationUnavailableAtAnEndorser(t *testing.T) {
	// peer1 cannot serve the position (its replica is in another epoch) but
	// endorses without speculation
	remoteFails := func(message string) func(t *testing.T, test *preparedTest) {
		return func(t *testing.T, test *preparedTest) {
			endorsers[peer1Mock.address].client.(*mocks.EndorserClient).ProcessProposalCalls(
				func(ctx context.Context, _ *peer.SignedProposal, _ ...grpc.CallOption) (*peer.ProposalResponse, error) {
					if len(speculationHints(ctx)) > 0 {
						return createErrorResponse(t, 500, message, nil), nil
					}
					return createProposalResponseWithInterest(t, peer1Mock.address, "mock_response", 200, "", nil), nil
				})
		}
	}

	t.Run("endorsed again without speculation", func(t *testing.T) {
		test := prepareTest(t, &testDef{plan: twoOrgPlan, postSetup: remoteFails(coreendorser.SpeculationUnavailable + ": index 7 of shard " + testChaincode)})
		sl := &fakeShardLog{isShard: true, epoch: 42, index: 7}
		test.server.SetShardLog(sl)
		resp, err := endorseAndSign(t, test)
		require.NoError(t, err)
		require.NotNil(t, resp.GetPreparedTransaction())
		remote := endorsers[peer1Mock.address].client.(*mocks.EndorserClient)
		require.Equal(t, 2, remote.ProcessProposalCallCount())
		first, _, _ := remote.ProcessProposalArgsForCall(0)
		require.NotEmpty(t, speculationHints(first))
		second, _, _ := remote.ProcessProposalArgsForCall(1)
		require.Empty(t, speculationHints(second))
		localCtx, _, _ := test.localEndorser.ProcessProposalArgsForCall(test.localEndorser.ProcessProposalCallCount() - 1)
		require.Empty(t, speculationHints(localCtx))
		require.Empty(t, sl.reserves, "an unspeculated transaction is not reserved")
	})

	t.Run("other endorsement failures are not retried", func(t *testing.T) {
		test := prepareTest(t, &testDef{plan: twoOrgPlan, postSetup: remoteFails("chaincode error")})
		test.server.SetShardLog(&fakeShardLog{isShard: true, epoch: 42, index: 7})
		_, err := endorseAndSign(t, test)
		require.Equal(t, codes.Aborted, status.Code(err))
		require.Equal(t, 1, endorsers[peer1Mock.address].client.(*mocks.EndorserClient).ProcessProposalCallCount())
	})
}

func TestSpeculativeSubmitFallbacks(t *testing.T) {
	t.Run("not reserved: broadcast as usual", func(t *testing.T) {
		test := prepareTest(t, &testDef{plan: twoOrgPlan})
		sl := &fakeShardLog{isShard: true, confirmHandled: false}
		test.server.SetShardLog(sl)
		resp, err := endorseAndSign(t, test)
		require.NoError(t, err)
		_, err = test.server.Submit(test.ctx, &pb.SubmitRequest{PreparedTransaction: resp.GetPreparedTransaction(), ChannelId: testChannel})
		require.NoError(t, err)
		require.Len(t, sl.confirms, 1)
		var invoked int
		for _, o := range ordererMocks {
			invoked += o.client.(*mocks.ABClient).BroadcastCallCount()
		}
		require.Equal(t, 1, invoked)
	})
	t.Run("confirm errors reach the client", func(t *testing.T) {
		test := prepareTest(t, &testDef{plan: twoOrgPlan})
		test.server.SetShardLog(&fakeShardLog{isShard: true, confirmHandled: true, confirmErr: status.Error(codes.Aborted, "parent not submitted")})
		resp, err := endorseAndSign(t, test)
		require.NoError(t, err)
		_, err = test.server.Submit(test.ctx, &pb.SubmitRequest{PreparedTransaction: resp.GetPreparedTransaction(), ChannelId: testChannel})
		require.Equal(t, codes.Aborted, status.Code(err))
	})
}

func TestLocalEndorserContext(t *testing.T) {
	// a client that puts hints in its own request metadata
	clientMD := metadata.Pairs(
		coreendorser.SpeculationEpochMetadataKey, "666",
		coreendorser.SpeculationIndexMetadataKey, "666",
		coreendorser.SpeculationSignerMetadataKey, "forged-signer",
		coreendorser.SpeculationSignatureMetadataKey, "forged-signature",
		"other-key", "kept",
	)
	ctx := metadata.NewIncomingContext(context.Background(), clientMD)

	t.Run("client hints are removed", func(t *testing.T) {
		md, _ := metadata.FromIncomingContext(localEndorserContext(ctx))
		require.Empty(t, md.Get(coreendorser.SpeculationEpochMetadataKey))
		require.Empty(t, md.Get(coreendorser.SpeculationIndexMetadataKey))
		require.Empty(t, md.Get(coreendorser.SpeculationSignerMetadataKey))
		require.Empty(t, md.Get(coreendorser.SpeculationSignatureMetadataKey))
		require.Equal(t, []string{"kept"}, md.Get("other-key"))
	})

	t.Run("the gateway's own hints replace them", func(t *testing.T) {
		withHints := metadata.AppendToOutgoingContext(ctx,
			coreendorser.SpeculationEpochMetadataKey, "42",
			coreendorser.SpeculationIndexMetadataKey, "7",
			coreendorser.SpeculationSubmitIntentMetadataKey, "true",
		)
		md, _ := metadata.FromIncomingContext(localEndorserContext(withHints))
		require.Equal(t, []string{"42"}, md.Get(coreendorser.SpeculationEpochMetadataKey))
		require.Equal(t, []string{"7"}, md.Get(coreendorser.SpeculationIndexMetadataKey))
		require.Equal(t, []string{"true"}, md.Get(coreendorser.SpeculationSubmitIntentMetadataKey))
		// the original incoming metadata is not modified
		require.Equal(t, []string{"666"}, clientMD.Get(coreendorser.SpeculationEpochMetadataKey))
	})

	t.Run("no metadata at all", func(t *testing.T) {
		md, ok := metadata.FromIncomingContext(localEndorserContext(context.Background()))
		require.True(t, ok)
		require.Empty(t, md.Get(coreendorser.SpeculationIndexMetadataKey))
	})

	t.Run("the in-process adapter applies it when the Virtual Ledger is on", func(t *testing.T) {
		local := &mocks.EndorserServer{}
		local.ProcessProposalReturns(&peer.ProposalResponse{}, nil)
		adapter := &EndorserServerAdapter{Server: local}
		adapter.speculative.Store(true)
		_, err := adapter.ProcessProposal(ctx, &peer.SignedProposal{})
		require.NoError(t, err)
		gotCtx, _ := local.ProcessProposalArgsForCall(0)
		md, _ := metadata.FromIncomingContext(gotCtx)
		require.Empty(t, md.Get(coreendorser.SpeculationIndexMetadataKey))
	})

	t.Run("with the Virtual Ledger off the adapter passes the request through, as stock Fabric", func(t *testing.T) {
		local := &mocks.EndorserServer{}
		local.ProcessProposalReturns(&peer.ProposalResponse{}, nil)
		_, err := (&EndorserServerAdapter{Server: local}).ProcessProposal(ctx, &peer.SignedProposal{})
		require.NoError(t, err)
		gotCtx, _ := local.ProcessProposalArgsForCall(0)
		require.Equal(t, ctx, gotCtx, "the context is not rewritten")
	})
}

// SetShardLog, called only when the Virtual Ledger is enabled on the peer, is what
// switches the in-process adapter to the gateway's own hints
func TestSetShardLogSwitchesTheAdapter(t *testing.T) {
	adapter := &EndorserServerAdapter{Server: &mocks.EndorserServer{}}
	gs := &Server{registry: &registry{localEndorser: &endorser{client: adapter}}}
	require.False(t, adapter.speculative.Load(), "off until the Virtual Ledger is enabled")
	gs.SetShardLog(&fakeShardLog{})
	require.True(t, adapter.speculative.Load())
	gs.SetShardLog(nil)
	require.False(t, adapter.speculative.Load())
}

var threeOrderers = &dp.ConfigResult{
	Orderers: map[string]*dp.Endpoints{
		"msp1": {Endpoint: []*dp.Endpoint{
			{Host: "orderer3", Port: 7050},
			{Host: "orderer1", Port: 7050},
			{Host: "orderer2", Port: 7050},
		}},
	},
	Msps: map[string]*msp.FabricMSPConfig{"msp1": {TlsRootCerts: [][]byte{}}},
}

func broadcastCounts() map[string]int {
	counts := map[string]int{}
	for addr, o := range ordererMocks {
		if n := o.client.(*mocks.ABClient).BroadcastCallCount(); n > 0 {
			counts[addr] = n
		}
	}
	return counts
}

func TestBroadcastInOrder(t *testing.T) {
	env := &cp.Envelope{Payload: []byte("tx"), Signature: []byte("sig")}
	t.Run("every call goes to the same orderer", func(t *testing.T) {
		test := prepareTest(t, &testDef{plan: twoOrgPlan, config: threeOrderers})
		for range 3 {
			require.NoError(t, test.server.BroadcastInOrder(test.ctx, testChannel, env))
		}
		require.Equal(t, map[string]int{"orderer1:7050": 3}, broadcastCounts())
	})
	t.Run("an unreachable orderer is skipped", func(t *testing.T) {
		test := prepareTest(t, &testDef{plan: twoOrgPlan, config: threeOrderers})
		ordererMocks["orderer1:7050"].client.(*mocks.ABClient).BroadcastReturns(nil, errors.New("connection refused"))
		require.NoError(t, test.server.BroadcastInOrder(test.ctx, testChannel, env))
		require.Equal(t, map[string]int{"orderer1:7050": 1, "orderer2:7050": 1}, broadcastCounts())
	})
	t.Run("a rejection is final", func(t *testing.T) {
		test := prepareTest(t, &testDef{plan: twoOrgPlan, config: threeOrderers})
		rejecting := &mocks.ABBClient{}
		rejecting.RecvReturns(&ab.BroadcastResponse{Status: 400, Info: "bad"}, nil)
		ordererMocks["orderer1:7050"].client.(*mocks.ABClient).BroadcastReturns(rejecting, nil)
		err := test.server.BroadcastInOrder(test.ctx, testChannel, env)
		require.ErrorContains(t, err, "rejected the transaction")
		require.Equal(t, map[string]int{"orderer1:7050": 1}, broadcastCounts())
	})
}

// TestSpeculationDivergedReplicas is the regression test of issue VL-03: when
// endorsers that simulated at the same shard log position return different
// payloads (their replicas of the log disagree, for example because the leader
// sent them different entries), the gateway endorses again without speculation
// instead of failing every attempt while the divergence lasts.
func TestSpeculationDivergedReplicas(t *testing.T) {
	// peer1's replica holds other entries: with hints it returns another payload
	diverged := func(t *testing.T, test *preparedTest) {
		endorsers[peer1Mock.address].client.(*mocks.EndorserClient).ProcessProposalCalls(
			func(ctx context.Context, _ *peer.SignedProposal, _ ...grpc.CallOption) (*peer.ProposalResponse, error) {
				if len(speculationHints(ctx)) > 0 {
					return createProposalResponseWithInterest(t, peer1Mock.address, "value from another overlay", 200, "", nil), nil
				}
				return createProposalResponseWithInterest(t, peer1Mock.address, "mock_response", 200, "", nil), nil
			})
	}

	t.Run("endorsed again without speculation", func(t *testing.T) {
		test := prepareTest(t, &testDef{plan: twoOrgPlan, postSetup: diverged})
		sl := &fakeShardLog{isShard: true, epoch: 42, index: 7}
		test.server.SetShardLog(sl)
		resp, err := endorseAndSign(t, test)
		require.NoError(t, err)
		require.NotNil(t, resp.GetPreparedTransaction())
		remote := endorsers[peer1Mock.address].client.(*mocks.EndorserClient)
		require.Equal(t, 2, remote.ProcessProposalCallCount())
		first, _, _ := remote.ProcessProposalArgsForCall(0)
		require.NotEmpty(t, speculationHints(first))
		second, _, _ := remote.ProcessProposalArgsForCall(1)
		require.Empty(t, speculationHints(second), "the retry is not speculative")
		require.Empty(t, sl.reserves, "an unspeculated transaction is not reserved")
	})

	t.Run("a mismatch without speculation is not retried", func(t *testing.T) {
		test := prepareTest(t, &testDef{plan: twoOrgPlan, postSetup: func(t *testing.T, test *preparedTest) {
			endorsers[peer1Mock.address].client.(*mocks.EndorserClient).ProcessProposalReturns(
				createProposalResponseWithInterest(t, peer1Mock.address, "nondeterministic chaincode", 200, "", nil), nil)
		}})
		_, err := endorseAndSign(t, test)
		require.Equal(t, codes.Aborted, status.Code(err))
		require.True(t, speculationDiverged(err), "the error reports the mismatch")
		require.Equal(t, 1, endorsers[peer1Mock.address].client.(*mocks.EndorserClient).ProcessProposalCallCount())
	})

	t.Run("detection", func(t *testing.T) {
		require.False(t, speculationDiverged(nil))
		require.False(t, speculationDiverged(errors.New("plain")))
		require.False(t, speculationDiverged(newRpcError(codes.Aborted, "failed", &pb.ErrorDetail{Message: "chaincode error"})))
		require.True(t, speculationDiverged(newRpcError(codes.Aborted, "failed", &pb.ErrorDetail{Message: payloadMismatchMessage})))
	})
}

// PreservesOrder tells the shard log which channels need the committed parent
// ordering (issue VL-07): Raft preserves the order of sequential broadcasts, BFT
// does not
func TestPreservesOrder(t *testing.T) {
	raft := prepareTest(t, &testDef{plan: twoOrgPlan})
	require.True(t, raft.server.PreservesOrder(testChannel))
	bft := prepareTest(t, &testDef{plan: twoOrgPlan, isBFT: true})
	require.False(t, bft.server.PreservesOrder(testChannel))
}

// TestReserveConflictIsEndorsedAgain is a regression test of issue VL-08: a
// reservation conflict makes the gateway endorse again at the shard log's new
// position, a bounded number of times, instead of returning every conflict to the
// client to retry at a position that may still be stale
func TestReserveConflictIsEndorsedAgain(t *testing.T) {
	conflict := status.Error(codes.Aborted, "a key read by the transaction was reserved by a later transaction")

	t.Run("a conflict once, then reserved", func(t *testing.T) {
		test := prepareTest(t, &testDef{plan: twoOrgPlan})
		speculativeEndorsements(t, test)
		sl := &fakeShardLog{isShard: true, epoch: 42, index: 7, reserveErrs: []error{conflict}}
		test.server.SetShardLog(sl)
		resp, err := endorseAndSign(t, test)
		require.NoError(t, err)
		require.NotNil(t, resp.GetPreparedTransaction())
		require.Len(t, sl.reserves, 2, "endorsed and reserved again")
		require.Equal(t, 2, sl.positions, "each attempt takes the shard log's current position")
		require.Len(t, sl.signed, 2, "each attempt's hints are signed")
	})

	t.Run("persistent conflicts end after the bounded retries", func(t *testing.T) {
		test := prepareTest(t, &testDef{plan: twoOrgPlan})
		speculativeEndorsements(t, test)
		sl := &fakeShardLog{isShard: true, reserveErr: conflict}
		test.server.SetShardLog(sl)
		_, err := endorseAndSign(t, test)
		require.Equal(t, codes.Aborted, status.Code(err))
		require.ErrorContains(t, err, "retry")
		require.Len(t, sl.reserves, 1+DefaultReserveConflictRetries)
	})

	t.Run("with no retries the first conflict goes to the client", func(t *testing.T) {
		test := prepareTest(t, &testDef{plan: twoOrgPlan})
		speculativeEndorsements(t, test)
		sl := &fakeShardLog{isShard: true, epoch: 42, index: 7, reserveErrs: []error{conflict}}
		test.server.SetShardLog(sl)
		test.server.SetReserveConflictRetries(0)
		_, err := endorseAndSign(t, test)
		require.Equal(t, codes.Aborted, status.Code(err))
		require.True(t, reserveConflict(err), "the client sees the reservation conflict")
		require.Len(t, sl.reserves, 1, "endorsed and reserved once")
		require.Equal(t, 1, sl.positions)
	})

	t.Run("a negative setting means no retries", func(t *testing.T) {
		test := prepareTest(t, &testDef{plan: twoOrgPlan})
		speculativeEndorsements(t, test)
		sl := &fakeShardLog{isShard: true, reserveErr: conflict}
		test.server.SetShardLog(sl)
		test.server.SetReserveConflictRetries(-3)
		_, err := endorseAndSign(t, test)
		require.Equal(t, codes.Aborted, status.Code(err))
		require.Len(t, sl.reserves, 1)
	})

	t.Run("more retries are honoured", func(t *testing.T) {
		test := prepareTest(t, &testDef{plan: twoOrgPlan})
		speculativeEndorsements(t, test)
		sl := &fakeShardLog{isShard: true, reserveErr: conflict}
		test.server.SetShardLog(sl)
		test.server.SetReserveConflictRetries(4)
		_, err := endorseAndSign(t, test)
		require.Equal(t, codes.Aborted, status.Code(err))
		require.Len(t, sl.reserves, 5)
	})

	t.Run("other aborts are not retried", func(t *testing.T) {
		test := prepareTest(t, &testDef{plan: twoOrgPlan, postSetup: func(t *testing.T, test *preparedTest) {
			endorsers[peer1Mock.address].client.(*mocks.EndorserClient).ProcessProposalReturns(createErrorResponse(t, 500, "chaincode error", nil), nil)
		}})
		sl := &fakeShardLog{isShard: true}
		test.server.SetShardLog(sl)
		_, err := endorseAndSign(t, test)
		require.Equal(t, codes.Aborted, status.Code(err))
		require.False(t, reserveConflict(err))
		require.Equal(t, 1, sl.positions, "endorsed once")
	})
}

// A result simulated on committed state (here: no marker and no speculative read,
// as after a range scan in the shard) is endorsed and submitted as stock Fabric
// would, not reserved: committing it records no last writer, so every transaction
// that read its reserved writes would abort
func TestUnspeculatedResultIsNotReserved(t *testing.T) {
	test := prepareTest(t, &testDef{plan: twoOrgPlan})
	sl := &fakeShardLog{isShard: true, epoch: 42, index: 7}
	test.server.SetShardLog(sl)
	resp, err := endorseAndSign(t, test)
	require.NoError(t, err)
	require.NotNil(t, resp.GetPreparedTransaction())
	require.Equal(t, 1, sl.positions, "the endorsers were asked to speculate")
	require.Empty(t, sl.reserves, "a result that is not speculative is not reserved")
}

// TestReservedBeforeIsEndorsedWithoutSpeculation covers issue VL-26: a shard log
// never reserves a transaction ID twice (a dropped reservation stays known until
// the horizon passes it), so a transaction endorsed again after its reservation was
// dropped is endorsed without speculation and submitted as an ordinary transaction,
// instead of failing until the log forgets its ID
func TestReservedBeforeIsEndorsedWithoutSpeculation(t *testing.T) {
	test := prepareTest(t, &testDef{plan: twoOrgPlan})
	speculativeEndorsements(t, test)
	sl := &fakeShardLog{isShard: true, epoch: 42, index: 7, reserveErr: status.Error(codes.AlreadyExists, "transaction already reserved")}
	test.server.SetShardLog(sl)
	resp, err := endorseAndSign(t, test)
	require.NoError(t, err)
	require.NotNil(t, resp.GetPreparedTransaction())
	require.Len(t, sl.reserves, 1, "reserved once, then endorsed without speculation")
	remote := endorsers[peer1Mock.address].client.(*mocks.EndorserClient)
	require.Equal(t, 2, remote.ProcessProposalCallCount())
	second, _, _ := remote.ProcessProposalArgsForCall(1)
	require.Empty(t, speculationHints(second), "the second endorsement is not speculative")
}

// TestFallbackPausesSpeculation covers issue VL-23: after an endorsement on a
// shard had to be redone without speculation (here because an endorser does not
// speculate, so the payloads differ), speculation on that shard pauses, so the
// next transaction is endorsed once, without hints, instead of twice
func TestFallbackPausesSpeculation(t *testing.T) {
	test := prepareTest(t, &testDef{plan: twoOrgPlan, postSetup: func(t *testing.T, test *preparedTest) {
		endorsers[peer1Mock.address].client.(*mocks.EndorserClient).ProcessProposalCalls(
			func(ctx context.Context, _ *peer.SignedProposal, _ ...grpc.CallOption) (*peer.ProposalResponse, error) {
				if len(speculationHints(ctx)) > 0 {
					return createProposalResponseWithInterest(t, peer1Mock.address, "value from another overlay", 200, "", nil), nil
				}
				return createProposalResponseWithInterest(t, peer1Mock.address, "mock_response", 200, "", nil), nil
			})
	}})
	sl := &fakeShardLog{isShard: true, epoch: 42, index: 7}
	test.server.SetShardLog(sl)
	remote := endorsers[peer1Mock.address].client.(*mocks.EndorserClient)

	_, err := endorseAndSign(t, test)
	require.NoError(t, err)
	require.Equal(t, 2, remote.ProcessProposalCallCount(), "the first transaction is endorsed twice")
	_, err = endorseAndSign(t, test)
	require.NoError(t, err)
	require.Equal(t, 3, remote.ProcessProposalCallCount(), "the second is endorsed once")
	third, _, _ := remote.ProcessProposalArgsForCall(2)
	require.Empty(t, speculationHints(third), "while speculation is paused")
}

func TestFallbackBreaker(t *testing.T) {
	var b fallbackBreaker
	now := time.Unix(1000, 0)
	require.False(t, b.paused("ch", "cc", now))
	require.Equal(t, fallbackMinPause, b.fellBack("ch", "cc", now))
	require.True(t, b.paused("ch", "cc", now))
	require.False(t, b.paused("ch", "other", now), "per shard")
	require.False(t, b.paused("ch", "cc", now.Add(fallbackMinPause)))
	require.Equal(t, 2*fallbackMinPause, b.fellBack("ch", "cc", now), "doubles")
	for range 10 {
		b.fellBack("ch", "cc", now)
	}
	require.Equal(t, fallbackMaxPause, b.fellBack("ch", "cc", now), "bounded")
	b.succeeded("ch", "cc")
	require.False(t, b.paused("ch", "cc", now))
	require.Equal(t, fallbackMinPause, b.fellBack("ch", "cc", now), "starts again after a success")
}
