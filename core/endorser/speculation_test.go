/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package endorser_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"strconv"
	"testing"
	"time"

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
			Views:      f.views,
			Enabled:    func(string) bool { return f.enabled },
			HashFunc:   specHash,
			VerifyHint: verifyTestHint,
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

// testHintSigner stands for a peer whose gateway signs hints; its "signature" of a
// message is the message's hash, so tests can forge one
const testHintSigner = "gateway-peer"

func testHintSignature(message []byte) []byte {
	h, _ := specHash(message)
	return h
}

func verifyTestHint(_ string, signer, message, signature []byte) error {
	if len(signer) == 0 || len(signature) == 0 {
		return errors.New("the hints are not signed")
	}
	if string(signer) != testHintSigner || !bytes.Equal(signature, testHintSignature(message)) {
		return errors.New("bad hint signature")
	}
	return nil
}

// signedHints returns hint metadata signed as a gateway would for the proposal of
// chaincode (epoch 42, the given index)
func signedHints(chaincode, index string) metadata.MD {
	up, err := endorser.UnpackProposal(specProposal(chaincode))
	if err != nil {
		panic(err)
	}
	i, err := strconv.ParseUint(index, 10, 64)
	if err != nil {
		i = 0 // a malformed index is rejected before the signature is checked
	}
	return metadata.Pairs(
		endorser.SpeculationEpochMetadataKey, "42",
		endorser.SpeculationIndexMetadataKey, index,
		endorser.SpeculationSubmitIntentMetadataKey, "true",
		endorser.SpeculationSignerMetadataKey, testHintSigner,
		endorser.SpeculationSignatureMetadataKey, string(testHintSignature(endorser.SpeculationHintMessage(specChannel, chaincode, up.ProposalHash, 42, i, true))),
	)
}

func hintsContext(index string) context.Context {
	return metadata.NewIncomingContext(context.Background(), signedHints(specChaincode, index))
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
	require.True(t, proto.Equal(rwsetutil.NewSpecKVRead("acctA", "tx-a1", h90), reads[0]))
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
	require.Empty(t, reads[0].GetSpec(), "the retried simulation records a committed read")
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

// TestSpeculationHintsMustBeAuthenticated is the regression test of issue VL-02:
// a caller of the endorser cannot read the overlay, which holds uncommitted
// values, by setting the hint metadata itself. Only hints a peer's gateway signed
// for this proposal, with the intent to submit it, select an overlay view.
func TestSpeculationHintsMustBeAuthenticated(t *testing.T) {
	up, err := endorser.UnpackProposal(specProposal(specChaincode))
	require.NoError(t, err)
	signedFor := func(proposalHash []byte, index uint64, intent bool) string {
		return string(testHintSignature(endorser.SpeculationHintMessage(specChannel, specChaincode, proposalHash, 42, index, intent)))
	}
	tests := []struct {
		name   string
		mutate func(md metadata.MD)
		spec   func(s *endorser.Speculation)
		msg    string
	}{
		{
			name: "unsigned hints, as a direct caller would send",
			mutate: func(md metadata.MD) {
				md.Delete(endorser.SpeculationSignerMetadataKey)
				md.Delete(endorser.SpeculationSignatureMetadataKey)
			},
			msg: "the hints are not signed",
		},
		{
			name:   "a forged signature",
			mutate: func(md metadata.MD) { md.Set(endorser.SpeculationSignatureMetadataKey, "forged") },
			msg:    "bad hint signature",
		},
		{
			name:   "a signer that is not the gateway's peer",
			mutate: func(md metadata.MD) { md.Set(endorser.SpeculationSignerMetadataKey, "client") },
			msg:    "bad hint signature",
		},
		{
			name: "hints signed for another proposal",
			mutate: func(md metadata.MD) {
				md.Set(endorser.SpeculationSignatureMetadataKey, signedFor([]byte("another proposal"), 1, true))
			},
			msg: "bad hint signature",
		},
		{
			name:   "hints signed for another index",
			mutate: func(md metadata.MD) { md.Set(endorser.SpeculationIndexMetadataKey, "2") },
			msg:    "bad hint signature",
		},
		{
			name: "no intent to submit, even when signed",
			mutate: func(md metadata.MD) {
				md.Set(endorser.SpeculationSubmitIntentMetadataKey, "false")
				md.Set(endorser.SpeculationSignatureMetadataKey, signedFor(up.ProposalHash, 1, false))
			},
			msg: "not marked for submission",
		},
		{
			name:   "no submit intent at all",
			mutate: func(md metadata.MD) { md.Delete(endorser.SpeculationSubmitIntentMetadataKey) },
			msg:    "not marked for submission",
		},
		{
			name:   "a peer that cannot verify hints",
			mutate: func(metadata.MD) {},
			spec:   func(s *endorser.Speculation) { s.VerifyHint = nil },
			msg:    "cannot be authenticated by this peer",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newSpecFixture(t, overlayView(t))
			if tt.spec != nil {
				tt.spec(f.e.Speculation)
			}
			md := signedHints(specChaincode, "1")
			tt.mutate(md)
			resp, err := f.e.ProcessProposal(metadata.NewIncomingContext(context.Background(), md), specProposal(specChaincode))
			require.NoError(t, err)
			require.Equal(t, int32(500), resp.GetResponse().GetStatus())
			require.Contains(t, resp.GetResponse().GetMessage(), endorser.SpeculationUnavailable, "the gateway retries without speculation")
			require.Contains(t, resp.GetResponse().GetMessage(), tt.msg)
			require.Equal(t, 0, f.views.ViewAtCallCount(), "no overlay view was taken")
			require.Empty(t, f.sims, "nothing was simulated")
			require.Empty(t, f.seen, "the chaincode saw no value")
		})
	}
}

// Fixed hint encoding: every field is length-prefixed, so different field splits
// never sign the same bytes
func TestSpeculationHintMessage(t *testing.T) {
	a := endorser.SpeculationHintMessage("ch", "ab", []byte("c"), 1, 2, true)
	b := endorser.SpeculationHintMessage("ch", "a", []byte("bc"), 1, 2, true)
	require.NotEqual(t, a, b)
	require.NotEqual(t, a, endorser.SpeculationHintMessage("ch", "ab", []byte("c"), 1, 2, false))
	require.NotEqual(t, a, endorser.SpeculationHintMessage("ch", "ab", []byte("c"), 2, 1, true))
	require.Equal(t, a, endorser.SpeculationHintMessage("ch", "ab", []byte("c"), 1, 2, true))
}

// TestSpeculationWaitEndsWithTheRequest is the regression test of issue VL-09:
// the wait for the hinted shard log position used a background context, so a
// client that went away left the endorser waiting for the whole timeout
func TestSpeculationWaitEndsWithTheRequest(t *testing.T) {
	f := newSpecFixture(t, nil)
	f.e.Speculation.WaitTimeout = time.Minute
	f.views.ViewAtStub = func(ctx context.Context, _, _ string, _, _ uint64) (speculative.View, error) {
		<-ctx.Done() // the position never arrives
		return nil, ctx.Err()
	}
	ctx, cancel := context.WithCancel(metadata.NewIncomingContext(context.Background(), signedHints(specChaincode, "9")))
	done := make(chan *pb.ProposalResponse, 1)
	go func() {
		resp, _ := f.e.ProcessProposal(ctx, specProposal(specChaincode))
		done <- resp
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case resp := <-done:
		require.Equal(t, int32(500), resp.GetResponse().GetStatus())
		require.Contains(t, resp.GetResponse().GetMessage(), endorser.SpeculationUnavailable)
		require.Empty(t, f.sims, "no simulator acquired")
	case <-time.After(5 * time.Second):
		t.Fatal("the endorser kept waiting after the request was cancelled")
	}
}

// The endorser releases the overlay view once the simulation is over, on every
// path, so that a horizon can forget what only the view could see (VL-12)
func TestSpeculationReleasesTheView(t *testing.T) {
	for _, rangeRun := range []bool{false, true} {
		o := speculative.NewOverlay()
		require.NoError(t, o.ApplyReserve(1, "tx-a1", []speculative.Write{{Namespace: specChaincode, Key: "acctA", Value: []byte("90")}}))
		v, err := o.ViewAt(1)
		require.NoError(t, err)
		f := newSpecFixture(t, v)
		f.rangeRun = rangeRun // the retry without the overlay releases it too
		require.Equal(t, 1, o.Size().Views)
		resp, err := f.e.ProcessProposal(hintsContext("1"), specProposal(specChaincode))
		require.NoError(t, err)
		require.Equal(t, int32(200), resp.GetResponse().GetStatus())
		require.Zero(t, o.Size().Views, "rangeRun=%v: the view was released", rangeRun)
	}
}

// TestHintsIgnoredWhenSpeculationIsOff is a regression test of the feature-gating
// audit: a peer without the Virtual Ledger must behave as stock Fabric, which
// ignores unknown request metadata. It used to parse the hint keys anyway and
// fail a proposal whose (client-supplied) keys were malformed.
func TestHintsIgnoredWhenSpeculationIsOff(t *testing.T) {
	f := newSpecFixture(t, overlayView(t))
	f.e.Speculation = nil
	for _, md := range []metadata.MD{
		metadata.Pairs(endorser.SpeculationIndexMetadataKey, "not-a-number"),
		metadata.Pairs(endorser.SpeculationIndexMetadataKey, "1", endorser.SpeculationIndexMetadataKey, "2"),
		metadata.Pairs(endorser.SpeculationIndexMetadataKey, "1"), // no epoch
		signedHints(specChaincode, "1"),
	} {
		resp, err := f.e.ProcessProposal(metadata.NewIncomingContext(context.Background(), md), specProposal(specChaincode))
		require.NoError(t, err)
		require.Equal(t, int32(200), resp.GetResponse().GetStatus(), "%v", md)
	}
	require.Equal(t, 0, f.views.ViewAtCallCount(), "no overlay is consulted")
	for _, v := range f.seen {
		require.Equal(t, "100", v, "the chaincode reads committed state only")
	}
}
