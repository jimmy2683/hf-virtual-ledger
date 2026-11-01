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

	cp "github.com/hyperledger/fabric-protos-go-apiv2/common"
	dp "github.com/hyperledger/fabric-protos-go-apiv2/discovery"
	pb "github.com/hyperledger/fabric-protos-go-apiv2/gateway"
	"github.com/hyperledger/fabric-protos-go-apiv2/msp"
	ab "github.com/hyperledger/fabric-protos-go-apiv2/orderer"
	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	coreendorser "github.com/hyperledger/fabric/core/endorser"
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
}

type fakeShardLog struct {
	mu             sync.Mutex
	isShard        bool
	epoch, index   uint64
	positionErr    error
	reserveErr     error
	confirmHandled bool
	confirmErr     error
	positions      int
	reserves       []reserveCall
	confirms       [][]byte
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

func (f *fakeShardLog) Reserve(_ context.Context, channel, shard string, epoch, index uint64, signedProposal, proposalResponse []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	resp := &peer.ProposalResponse{}
	if err := proto.Unmarshal(proposalResponse, resp); err != nil {
		return err
	}
	f.reserves = append(f.reserves, reserveCall{channel, shard, epoch, index, signedProposal, resp.GetPayload()})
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

func TestSpeculativeEndorseAndSubmit(t *testing.T) {
	test := prepareTest(t, &testDef{plan: twoOrgPlan})
	sl := &fakeShardLog{isShard: true, epoch: 42, index: 7, confirmHandled: true}
	test.server.SetShardLog(sl)

	resp, err := endorseAndSign(t, test)
	require.NoError(t, err)

	// every endorser simulated at the same position
	require.Equal(t, 1, sl.positions)
	localCtx, _, _ := test.localEndorser.ProcessProposalArgsForCall(0)
	require.Equal(t, []string{"42", "7", "true"}, speculationHints(localCtx))
	remoteCtx, _, _ := endorsers[peer1Mock.address].client.(*mocks.EndorserClient).ProcessProposalArgsForCall(0)
	require.Equal(t, []string{"42", "7", "true"}, speculationHints(remoteCtx))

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
		"not a shard":           {isShard: false},
		"shard log unavailable": {isShard: true, positionErr: errors.New("connection refused")},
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
		test.server.SetShardLog(&fakeShardLog{isShard: true, reserveErr: status.Error(codes.Aborted, "conflict")})
		_, err := endorseAndSign(t, test)
		require.Equal(t, codes.Aborted, status.Code(err))
		require.ErrorContains(t, err, "retry")
	})
	t.Run("other failures return the transaction unreserved", func(t *testing.T) {
		test := prepareTest(t, &testDef{plan: twoOrgPlan})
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
		"other-key", "kept",
	)
	ctx := metadata.NewIncomingContext(context.Background(), clientMD)

	t.Run("client hints are removed", func(t *testing.T) {
		md, _ := metadata.FromIncomingContext(localEndorserContext(ctx))
		require.Empty(t, md.Get(coreendorser.SpeculationEpochMetadataKey))
		require.Empty(t, md.Get(coreendorser.SpeculationIndexMetadataKey))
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

	t.Run("the in-process adapter applies it", func(t *testing.T) {
		local := &mocks.EndorserServer{}
		local.ProcessProposalReturns(&peer.ProposalResponse{}, nil)
		_, err := (&EndorserServerAdapter{Server: local}).ProcessProposal(ctx, &peer.SignedProposal{})
		require.NoError(t, err)
		gotCtx, _ := local.ProcessProposalArgsForCall(0)
		md, _ := metadata.FromIncomingContext(gotCtx)
		require.Empty(t, md.Get(coreendorser.SpeculationIndexMetadataKey))
	})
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
