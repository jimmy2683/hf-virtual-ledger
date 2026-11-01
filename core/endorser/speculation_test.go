/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package endorser_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/hyperledger/fabric-lib-go/common/metrics/metricsfakes"
	cb "github.com/hyperledger/fabric-protos-go-apiv2/common"
	"github.com/hyperledger/fabric-protos-go-apiv2/ledger/rwset/kvrwset"
	mspproto "github.com/hyperledger/fabric-protos-go-apiv2/msp"
	pb "github.com/hyperledger/fabric-protos-go-apiv2/peer"
	commonledger "github.com/hyperledger/fabric/common/ledger"
	"github.com/hyperledger/fabric/core/chaincode/lifecycle"
	"github.com/hyperledger/fabric/core/common/ccprovider"
	"github.com/hyperledger/fabric/core/endorser"
	"github.com/hyperledger/fabric/core/endorser/fake"
	"github.com/hyperledger/fabric/core/ledger"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
	"github.com/hyperledger/fabric/core/ledger/speculative"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

const (
	specChannel   = "channel-id"
	specChaincode = "bank"
)

func specHash(b []byte) ([]byte, error) {
	h := sha256.Sum256(b)
	return h[:], nil
}

// builderSim is an inner simulator that records reads and writes with the real
// read-set builder, as the ledger's simulator does
type builderSim struct {
	ledger.TxSimulator
	builder   *rwsetutil.RWSetBuilder
	doneCalls int
}

func (s *builderSim) GetState(ns, key string) ([]byte, error) {
	s.builder.AddToReadSet(ns, key, nil)
	if ns == specChaincode && key == "acctA" {
		return []byte("100"), nil
	}
	return nil, nil
}

func (s *builderSim) SetState(ns, key string, value []byte) error {
	s.builder.AddToWriteSet(ns, key, value)
	return nil
}

func (s *builderSim) GetStateRangeScanIterator(ns, start, end string) (commonledger.ResultsIterator, error) {
	return nil, nil
}

func (s *builderSim) GetTxSimulationResults() (*ledger.TxSimulationResults, error) {
	return s.builder.GetTxSimulationResults()
}

func (s *builderSim) Done() { s.doneCalls++ }

type specFixture struct {
	e        *endorser.Endorser
	support  *fake.Support
	views    *fake.SpeculationViewProvider
	sims     []*builderSim
	seen     []string // value of acctA as seen by the chaincode, per execution
	rangeRun bool     // the chaincode does a range scan on its first execution
	enabled  bool
}

func newSpecFixture(t *testing.T, view speculative.View) *specFixture {
	f := &specFixture{enabled: true}

	support := &fake.Support{}
	support.GetTransactionByIDReturns(nil, errors.New("not found"))
	support.ChaincodeEndorsementInfoReturns(&lifecycle.ChaincodeEndorsementInfo{Version: "v1", EndorsementPlugin: "escc"}, nil)
	support.GetHistoryQueryExecutorReturns(&fake.HistoryQueryExecutor{}, nil)
	support.GetTxSimulatorStub = func(string, string) (ledger.TxSimulator, error) {
		s := &builderSim{builder: rwsetutil.NewRWSetBuilder()}
		f.sims = append(f.sims, s)
		return s, nil
	}
	// the chaincode: withdraw 20 from acctA
	support.ExecuteStub = func(txParams *ccprovider.TransactionParams, _ string, _ *pb.ChaincodeInput) (*pb.Response, *pb.ChaincodeEvent, error) {
		if txParams.TXSimulator == nil {
			// system chaincodes such as qscc run without a simulator
			return &pb.Response{Status: 200}, nil, nil
		}
		v, err := txParams.TXSimulator.GetState(specChaincode, "acctA")
		require.NoError(t, err)
		f.seen = append(f.seen, string(v))
		if f.rangeRun && len(f.seen) == 1 {
			_, err := txParams.TXSimulator.GetStateRangeScanIterator(specChaincode, "a", "z")
			require.NoError(t, err)
		}
		require.NoError(t, txParams.TXSimulator.SetState(specChaincode, "acctA", []byte("70")))
		return &pb.Response{Status: 200}, nil, nil
	}
	support.EndorseWithPluginStub = func(_, _ string, prpBytes []byte, _ *pb.SignedProposal) (*pb.Endorsement, []byte, error) {
		return &pb.Endorsement{Endorser: []byte("e")}, prpBytes, nil
	}
	f.support = support

	f.views = &fake.SpeculationViewProvider{}
	f.views.ViewAtReturns(view, nil)

	deserializer := &fake.IdentityDeserializer{}
	deserializer.DeserializeIdentityReturns(&fake.Identity{}, nil)
	channelFetcher := &fake.ChannelFetcher{}
	channelFetcher.ChannelReturns(&endorser.Channel{IdentityDeserializer: deserializer})

	counter := func() *metricsfakes.Counter {
		c := &metricsfakes.Counter{}
		c.WithReturns(c)
		return c
	}
	histogram := &metricsfakes.Histogram{}
	histogram.WithReturns(histogram)

	f.e = &endorser.Endorser{
		ChannelFetcher:         channelFetcher,
		LocalMSP:               deserializer,
		PrivateDataDistributor: &fake.PrivateDataDistributor{},
		Support:                support,
		Metrics: &endorser.Metrics{
			ProposalDuration: histogram, ProposalsReceived: counter(), SuccessfulProposals: counter(),
			ProposalValidationFailed: counter(), ProposalACLCheckFailed: counter(), InitFailed: counter(),
			EndorsementsFailed: counter(), DuplicateTxsFailure: counter(), SimulationFailure: counter(),
		},
		Speculation: &endorser.Speculation{
			Views:    f.views,
			Enabled:  func(string) bool { return f.enabled },
			HashFunc: specHash,
		},
	}
	return f
}

func specProposal(chaincode string) *pb.SignedProposal {
	return &pb.SignedProposal{
		ProposalBytes: protoutil.MarshalOrPanic(&pb.Proposal{
			Header: protoutil.MarshalOrPanic(&cb.Header{
				ChannelHeader: protoutil.MarshalOrPanic(&cb.ChannelHeader{
					Type:      int32(cb.HeaderType_ENDORSER_TRANSACTION),
					ChannelId: specChannel,
					Extension: protoutil.MarshalOrPanic(&pb.ChaincodeHeaderExtension{
						ChaincodeId: &pb.ChaincodeID{Name: chaincode},
					}),
					TxId: "6f142589e4ef6a1e62c9c816e2074f70baa9f7cf67c2f0c287d4ef907d6d2015",
				}),
				SignatureHeader: protoutil.MarshalOrPanic(&cb.SignatureHeader{
					Creator: protoutil.MarshalOrPanic(&mspproto.SerializedIdentity{Mspid: "msp-id"}),
					Nonce:   []byte("nonce"),
				}),
			}),
			Payload: protoutil.MarshalOrPanic(&pb.ChaincodeProposalPayload{
				Input: protoutil.MarshalOrPanic(&pb.ChaincodeInvocationSpec{
					ChaincodeSpec: &pb.ChaincodeSpec{Input: &pb.ChaincodeInput{Args: [][]byte{[]byte("withdraw")}}},
				}),
			}),
		}),
		Signature: []byte("signature"),
	}
}

func hintsContext(index string) context.Context {
	return metadata.NewIncomingContext(context.Background(), metadata.Pairs(
		endorser.SpeculationEpochMetadataKey, "42",
		endorser.SpeculationIndexMetadataKey, index,
		endorser.SpeculationSubmitIntentMetadataKey, "true",
	))
}

func overlayView(t *testing.T) speculative.View {
	o := speculative.NewOverlay()
	require.NoError(t, o.ApplyReserve(1, "tx-a1", []speculative.Write{{Namespace: specChaincode, Key: "acctA", Value: []byte("90")}}))
	v, err := o.ViewAt(1)
	require.NoError(t, err)
	return v
}

// pubRWSet returns the endorsed public read-write set of a proposal response
func pubRWSet(t *testing.T, resp *pb.ProposalResponse) *rwsetutil.TxRwSet {
	t.Helper()
	require.Equal(t, int32(200), resp.GetResponse().GetStatus(), resp.GetResponse().GetMessage())
	prp, err := protoutil.UnmarshalProposalResponsePayload(resp.GetPayload())
	require.NoError(t, err)
	action, err := protoutil.UnmarshalChaincodeAction(prp.GetExtension())
	require.NoError(t, err)
	txRWSet := &rwsetutil.TxRwSet{}
	require.NoError(t, txRWSet.FromProtoBytes(action.GetResults()))
	return txRWSet
}

func nsRWSet(txRWSet *rwsetutil.TxRwSet, ns string) *kvrwset.KVRWSet {
	for _, n := range txRWSet.NsRwSets {
		if n.NameSpace == ns {
			return n.KvRwSet
		}
	}
	return nil
}

func TestSpeculativeEndorsement(t *testing.T) {
	f := newSpecFixture(t, overlayView(t))
	resp, err := f.e.ProcessProposal(hintsContext("1"), specProposal(specChaincode))
	require.NoError(t, err)

	require.Equal(t, []string{"90"}, f.seen, "the chaincode reads the overlay value")
	require.Equal(t, 1, f.views.ViewAtCallCount())
	_, channelID, shard, epoch, index := f.views.ViewAtArgsForCall(0)
	require.Equal(t, specChannel, channelID)
	require.Equal(t, specChaincode, shard)
	require.Equal(t, uint64(42), epoch)
	require.Equal(t, uint64(1), index)

	txRWSet := pubRWSet(t, resp)
	reads := nsRWSet(txRWSet, specChaincode).GetReads()
	require.Len(t, reads, 1)
	h90, _ := specHash([]byte("90"))
	require.True(t, proto.Equal(&kvrwset.KVRead{Key: "acctA", Spec: &kvrwset.SpecRead{ProducerTxId: "tx-a1", ValueHash: h90}}, reads[0]))
	require.True(t, speculative.IsMarkerOnly(nsRWSet(txRWSet, speculative.Namespace)))

	// the reserved namespace is not reported as a chaincode to plan endorsement for
	for _, call := range resp.GetInterest().GetChaincodes() {
		require.NotEqual(t, speculative.Namespace, call.GetName())
	}
	require.Len(t, resp.GetInterest().GetChaincodes(), 1)
}

// Endorsers of different organisations simulating at the same index must produce
// byte-identical proposal response payloads
func TestSpeculativeEndorsementIsDeterministic(t *testing.T) {
	view := overlayView(t)
	f1 := newSpecFixture(t, view)
	f2 := newSpecFixture(t, view)
	resp1, err := f1.e.ProcessProposal(hintsContext("1"), specProposal(specChaincode))
	require.NoError(t, err)
	resp2, err := f2.e.ProcessProposal(hintsContext("1"), specProposal(specChaincode))
	require.NoError(t, err)
	require.NotEmpty(t, resp1.GetPayload())
	require.Equal(t, resp1.GetPayload(), resp2.GetPayload())
}

func TestSpeculativeEndorsementRetriesWithoutOverlay(t *testing.T) {
	f := newSpecFixture(t, overlayView(t))
	f.rangeRun = true
	resp, err := f.e.ProcessProposal(hintsContext("1"), specProposal(specChaincode))
	require.NoError(t, err)

	require.Equal(t, []string{"90", "100"}, f.seen, "second execution reads committed state")
	require.Len(t, f.sims, 2)
	require.GreaterOrEqual(t, f.sims[0].doneCalls, 1, "first simulator released")

	txRWSet := pubRWSet(t, resp)
	reads := nsRWSet(txRWSet, specChaincode).GetReads()
	require.Len(t, reads, 1)
	require.Nil(t, reads[0].GetSpec(), "the retried simulation records a committed read")
	require.Nil(t, nsRWSet(txRWSet, speculative.Namespace), "no marker without speculation")
}

func TestSpeculationNotUsed(t *testing.T) {
	tests := []struct {
		name      string
		ctx       context.Context
		chaincode string
		enabled   bool
	}{
		{"no hints", context.Background(), specChaincode, true},
		{"capability off", hintsContext("1"), specChaincode, false},
		{"system chaincode", hintsContext("1"), "qscc", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newSpecFixture(t, overlayView(t))
			f.enabled = tt.enabled
			f.support.IsSysCCStub = func(name string) bool { return name == "qscc" }
			_, err := f.e.ProcessProposal(tt.ctx, specProposal(tt.chaincode))
			require.NoError(t, err)
			require.Equal(t, 0, f.views.ViewAtCallCount())
			if tt.chaincode == specChaincode {
				require.Equal(t, []string{"100"}, f.seen)
			}
		})
	}

	t.Run("nil speculation", func(t *testing.T) {
		f := newSpecFixture(t, overlayView(t))
		f.e.Speculation = nil
		_, err := f.e.ProcessProposal(hintsContext("1"), specProposal(specChaincode))
		require.NoError(t, err)
		require.Equal(t, []string{"100"}, f.seen)
	})
}

func TestSpeculationErrors(t *testing.T) {
	t.Run("snapshot unavailable", func(t *testing.T) {
		f := newSpecFixture(t, nil)
		f.views.ViewAtReturns(nil, errors.New("timed out"))
		resp, err := f.e.ProcessProposal(hintsContext("9"), specProposal(specChaincode))
		require.NoError(t, err)
		require.Equal(t, int32(500), resp.GetResponse().GetStatus())
		require.Contains(t, resp.GetResponse().GetMessage(), "speculative snapshot not available: index 9 of shard bank")
		require.Empty(t, f.sims, "no simulator acquired")
	})
	t.Run("index without epoch", func(t *testing.T) {
		f := newSpecFixture(t, overlayView(t))
		ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(endorser.SpeculationIndexMetadataKey, "1"))
		resp, err := f.e.ProcessProposal(ctx, specProposal(specChaincode))
		require.ErrorContains(t, err, "exactly one vl-shard-epoch value")
		require.Equal(t, int32(500), resp.GetResponse().GetStatus())
	})
	t.Run("malformed hint", func(t *testing.T) {
		f := newSpecFixture(t, overlayView(t))
		resp, err := f.e.ProcessProposal(hintsContext("not-a-number"), specProposal(specChaincode))
		require.Error(t, err)
		require.Equal(t, int32(500), resp.GetResponse().GetStatus())
		require.Empty(t, f.sims)
	})
}
