/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/hyperledger/fabric-lib-go/common/metrics/metricsfakes"
	cb "github.com/hyperledger/fabric-protos-go-apiv2/common"
	mspproto "github.com/hyperledger/fabric-protos-go-apiv2/msp"
	pb "github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"github.com/hyperledger/fabric/core/aclmgmt/resources"
	"github.com/hyperledger/fabric/core/endorser"
	endorserfake "github.com/hyperledger/fabric/core/endorser/fake"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
	"github.com/hyperledger/fabric/core/ledger/speculative"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/hyperledger/fabric/msp"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	testChannel = "mychannel"
	testShard   = "bank"
)

// stubACL records ACL checks and returns err
type stubACL struct {
	mu    sync.Mutex
	err   error
	calls []aclCall
}

type aclCall struct {
	resName, channel string
	idinfo           any
}

func (a *stubACL) CheckACL(resName, channel string, idinfo any) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls = append(a.calls, aclCall{resName, channel, idinfo})
	return a.err
}

func (a *stubACL) last() aclCall {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.calls[len(a.calls)-1]
}

// stubDeserializers returns d and answers endorsement policy checks with
// policyErr, recording the signature sets it was asked about
type stubDeserializers struct {
	d         msp.IdentityDeserializer
	policyErr error

	mu       sync.Mutex
	policies [][]*protoutil.SignedData
}

func (s *stubDeserializers) IdentityDeserializer(string) (msp.IdentityDeserializer, error) {
	return s.d, nil
}

func (s *stubDeserializers) CheckEndorsementPolicy(_, _ string, signatureSet []*protoutil.SignedData) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.policies = append(s.policies, signatureSet)
	return s.policyErr
}

type sequencerFixture struct {
	seq          *Sequencer
	acl          *stubACL
	deserializer *endorserfake.IdentityDeserializer
	identity     *endorserfake.Identity
	resources    *stubDeserializers
}

func newSequencerFixture(t *testing.T, conf SequencerConfig) *sequencerFixture {
	f := &sequencerFixture{
		acl:          &stubACL{},
		deserializer: &endorserfake.IdentityDeserializer{},
		identity:     &endorserfake.Identity{},
	}
	f.deserializer.DeserializeIdentityReturns(f.identity, nil)
	deserializers := &stubDeserializers{d: f.deserializer}
	f.resources = deserializers
	if conf.Shards == nil {
		conf.Shards = map[string][]string{testChannel: {testShard}}
	}
	seq, err := NewSequencer(conf, f.acl, deserializers)
	require.NoError(t, err)
	f.seq = seq
	return f
}

// signedProposal returns a signed proposal invoking chaincode on channel, from creator
func signedProposal(t *testing.T, channel, chaincode, creator string) (*pb.SignedProposal, []byte) {
	creatorBytes := protoutil.MarshalOrPanic(&mspproto.SerializedIdentity{Mspid: "Org1MSP", IdBytes: []byte(creator)})
	prop, _, err := protoutil.CreateChaincodeProposal(cb.HeaderType_ENDORSER_TRANSACTION, channel, &pb.ChaincodeInvocationSpec{
		ChaincodeSpec: &pb.ChaincodeSpec{ChaincodeId: &pb.ChaincodeID{Name: chaincode}, Input: &pb.ChaincodeInput{Args: [][]byte{[]byte("f")}}},
	}, creatorBytes)
	require.NoError(t, err)
	sp := &pb.SignedProposal{ProposalBytes: protoutil.MarshalOrPanic(prop), Signature: []byte("client-signature")}
	spBytes, err := proto.Marshal(sp)
	require.NoError(t, err)
	return sp, spBytes
}

// endorsedResponse returns an endorsed response to sp whose read-write set is
// built by build, as a speculative simulation produces it: with the marker
func endorsedResponse(t *testing.T, sp *pb.SignedProposal, status int32, build func(b *rwsetutil.RWSetBuilder)) []byte {
	return endorsedResponseWith(t, sp, status, build, true)
}

// endorsedResponseWith is endorsedResponse, with the marker only if marker is set
func endorsedResponseWith(t *testing.T, sp *pb.SignedProposal, status int32, build func(b *rwsetutil.RWSetBuilder), marker bool) []byte {
	up, err := endorser.UnpackProposal(sp)
	require.NoError(t, err)
	b := rwsetutil.NewRWSetBuilder()
	build(b)
	if marker {
		b.AddToWriteSet(speculative.Namespace, speculative.MarkerKey, speculative.MarkerValue)
	}
	sim, err := b.GetTxSimulationResults()
	require.NoError(t, err)
	results, err := sim.GetPubSimulationBytes()
	require.NoError(t, err)
	prp, err := protoutil.GetBytesProposalResponsePayload(up.ProposalHash, &pb.Response{Status: status}, results, nil, &pb.ChaincodeID{Name: up.ChaincodeName})
	require.NoError(t, err)
	respBytes, err := proto.Marshal(&pb.ProposalResponse{
		Response:    &pb.Response{Status: status},
		Payload:     prp,
		Endorsement: &pb.Endorsement{Endorser: []byte("endorser"), Signature: []byte("endorser-signature")},
	})
	require.NoError(t, err)
	return respBytes
}

func withdraw(b *rwsetutil.RWSetBuilder) {
	b.AddToReadSet(testShard, "acctA", nil)
	b.AddToWriteSet(testShard, "acctA", []byte("90"))
	b.AddToWriteSet("othercc", "x", []byte("ignored"))
}

func (f *sequencerFixture) reserveRequest(t *testing.T, snapshot *shardlogpb.Position, creator string, build func(*rwsetutil.RWSetBuilder)) (*shardlogpb.ReserveRequest, string) {
	sp, spBytes := signedProposal(t, testChannel, testShard, creator)
	up, err := endorser.UnpackProposal(sp)
	require.NoError(t, err)
	return &shardlogpb.ReserveRequest{
		Channel:          testChannel,
		Shard:            testShard,
		Snapshot:         snapshot,
		SignedProposal:   spBytes,
		ProposalResponse: endorsedResponse(t, sp, 200, build),
	}, up.TxID()
}

func requireCode(t *testing.T, err error, code codes.Code) {
	t.Helper()
	require.Error(t, err)
	require.Equal(t, code, status.Code(err), err.Error())
}

func TestSequencerReserve(t *testing.T) {
	f := newSequencerFixture(t, SequencerConfig{})
	epoch := f.seq.epoch
	require.NotZero(t, epoch)

	_, spBytes := signedProposal(t, testChannel, testShard, "alice")
	cur, err := f.seq.CurrentIndex(context.Background(), &shardlogpb.CurrentIndexRequest{Channel: testChannel, Shard: testShard, SignedProposal: spBytes})
	require.NoError(t, err)
	require.Equal(t, pos(epoch, 0), cur.GetPosition())

	req, txID := f.reserveRequest(t, cur.GetPosition(), "alice", withdraw)
	resp, err := f.seq.Reserve(context.Background(), req)
	require.NoError(t, err)
	require.Equal(t, pos(epoch, 1), resp.GetPosition())

	// the client's proposal was checked against the Writers ACL, the endorsement verified
	require.Len(t, f.acl.calls, 2, "CurrentIndex and Reserve")
	require.Equal(t, resources.Peer_Propose, f.acl.calls[1].resName)
	require.Equal(t, testChannel, f.acl.calls[1].channel)
	require.Equal(t, 1, f.identity.SatisfiesPrincipalCallCount(), "the endorser must be a peer")
	require.Len(t, f.resources.policies, 1, "the endorsement policy was checked once")
	require.Len(t, f.resources.policies[0], 1)
	signed := f.resources.policies[0][0]
	endorsed := &pb.ProposalResponse{}
	require.NoError(t, proto.Unmarshal(req.GetProposalResponse(), endorsed))
	require.Equal(t, append(append([]byte(nil), endorsed.GetPayload()...), "endorser"...), signed.Data, "signed data is payload||endorser, as in VSCC")
	require.Equal(t, []byte("endorser"), signed.Identity)
	require.Equal(t, []byte("endorser-signature"), signed.Signature)

	// only the shard's writes enter the log, taken from the endorsed payload
	entries, _ := f.seq.slots[shardKey{testChannel, testShard}].log.entriesFrom(1)
	require.Len(t, entries, 1)
	require.Equal(t, txID, entries[0].GetReserve().GetTxId())
	require.Len(t, entries[0].GetReserve().GetWrites(), 1)
	require.Equal(t, "acctA", entries[0].GetReserve().GetWrites()[0].GetKey())
	require.Equal(t, []byte("90"), entries[0].GetReserve().GetWrites()[0].GetValue())

	// a transaction simulated at index 0 that read acctA is now stale
	stale, _ := f.reserveRequest(t, pos(epoch, 0), "bob", withdraw)
	_, err = f.seq.Reserve(context.Background(), stale)
	requireCode(t, err, codes.Aborted)

	// reserving the same transaction twice
	_, err = f.seq.Reserve(context.Background(), req)
	requireCode(t, err, codes.AlreadyExists)

	// a snapshot from another epoch
	other, _ := f.reserveRequest(t, pos(epoch+1, 1), "carol", withdraw)
	_, err = f.seq.Reserve(context.Background(), other)
	requireCode(t, err, codes.FailedPrecondition)
	// index 0 is the committed state in any epoch: admitted, but a is reserved
	other, _ = f.reserveRequest(t, pos(epoch+1, 0), "carol", withdraw)
	_, err = f.seq.Reserve(context.Background(), other)
	requireCode(t, err, codes.Aborted)
}

func TestSequencerReserveRejectsUnverifiable(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(t *testing.T, f *sequencerFixture, req *shardlogpb.ReserveRequest)
		code   codes.Code
		msg    string
	}{
		{
			name: "creator may not propose",
			mutate: func(_ *testing.T, f *sequencerFixture, _ *shardlogpb.ReserveRequest) {
				f.acl.err = errors.New("denied")
			},
			code: codes.PermissionDenied, msg: "may not propose",
		},
		{
			// signatures are verified by the policy evaluation (see policy_test.go)
			name: "endorsements do not satisfy the endorsement policy",
			mutate: func(_ *testing.T, f *sequencerFixture, _ *shardlogpb.ReserveRequest) {
				f.resources.policyErr = errors.New("signature set did not satisfy policy")
			},
			code: codes.PermissionDenied, msg: "did not satisfy policy",
		},
		{
			name: "endorser is not a peer",
			mutate: func(_ *testing.T, f *sequencerFixture, _ *shardlogpb.ReserveRequest) {
				f.identity.SatisfiesPrincipalReturns(errors.New("not a peer of Org1MSP"))
			},
			code: codes.PermissionDenied, msg: "endorser 0 is not a peer",
		},
		{
			name: "endorser identity not valid",
			mutate: func(_ *testing.T, f *sequencerFixture, _ *shardlogpb.ReserveRequest) {
				f.identity.ValidateReturns(errors.New("revoked"))
			},
			code: codes.PermissionDenied, msg: "identity is not valid",
		},
		{
			name: "endorser not a channel member",
			mutate: func(_ *testing.T, f *sequencerFixture, _ *shardlogpb.ReserveRequest) {
				f.deserializer.DeserializeIdentityReturns(nil, errors.New("unknown MSP"))
			},
			code: codes.PermissionDenied, msg: "not a member of the channel",
		},
		{
			name: "response for another proposal",
			mutate: func(t *testing.T, _ *sequencerFixture, req *shardlogpb.ReserveRequest) {
				other, _ := signedProposal(t, testChannel, testShard, "mallory")
				req.ProposalResponse = endorsedResponse(t, other, 200, withdraw)
			},
			code: codes.PermissionDenied, msg: "not for this proposal",
		},
		{
			name: "failed endorsement",
			mutate: func(t *testing.T, _ *sequencerFixture, req *shardlogpb.ReserveRequest) {
				sp := &pb.SignedProposal{}
				require.NoError(t, proto.Unmarshal(req.GetSignedProposal(), sp))
				req.ProposalResponse = endorsedResponse(t, sp, 500, withdraw)
			},
			code: codes.PermissionDenied, msg: "status 500",
		},
		{
			name: "proposal for another chaincode",
			mutate: func(t *testing.T, _ *sequencerFixture, req *shardlogpb.ReserveRequest) {
				_, req.SignedProposal = signedProposal(t, testChannel, "othercc", "alice")
			},
			code: codes.PermissionDenied, msg: "not shard",
		},
		{
			name: "proposal for another channel",
			mutate: func(t *testing.T, _ *sequencerFixture, req *shardlogpb.ReserveRequest) {
				_, req.SignedProposal = signedProposal(t, "otherchannel", testShard, "alice")
			},
			code: codes.PermissionDenied, msg: "for channel",
		},
		{
			name: "transaction ID not derived from the proposal",
			mutate: func(t *testing.T, _ *sequencerFixture, req *shardlogpb.ReserveRequest) {
				sp := &pb.SignedProposal{}
				require.NoError(t, proto.Unmarshal(req.GetSignedProposal(), sp))
				prop := &pb.Proposal{}
				require.NoError(t, proto.Unmarshal(sp.GetProposalBytes(), prop))
				hdr := &cb.Header{}
				require.NoError(t, proto.Unmarshal(prop.GetHeader(), hdr))
				chdr := &cb.ChannelHeader{}
				require.NoError(t, proto.Unmarshal(hdr.GetChannelHeader(), chdr))
				chdr.TxId = "someone-elses-tx"
				hdr.ChannelHeader = protoutil.MarshalOrPanic(chdr)
				prop.Header = protoutil.MarshalOrPanic(hdr)
				sp.ProposalBytes = protoutil.MarshalOrPanic(prop)
				req.SignedProposal = protoutil.MarshalOrPanic(sp)
			},
			code: codes.PermissionDenied, msg: "txid",
		},
		{
			name:   "unknown shard",
			mutate: func(_ *testing.T, _ *sequencerFixture, req *shardlogpb.ReserveRequest) { req.Shard = "nope" },
			code:   codes.NotFound,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newSequencerFixture(t, SequencerConfig{})
			req, _ := f.reserveRequest(t, pos(f.seq.epoch, 0), "alice", withdraw)
			tt.mutate(t, f, req)
			_, err := f.seq.Reserve(context.Background(), req)
			requireCode(t, err, tt.code)
			require.ErrorContains(t, err, tt.msg)
			require.Equal(t, pos(f.seq.epoch, 0), f.seq.slots[shardKey{testChannel, testShard}].log.position(), "nothing reserved")
		})
	}
}

func TestSequencerRateLimit(t *testing.T) {
	f := newSequencerFixture(t, SequencerConfig{ReservationsPerSecond: 0.001, ReservationBurst: 1})
	read := func(b *rwsetutil.RWSetBuilder) { b.AddToWriteSet(testShard, "k", []byte("v")) }
	req, _ := f.reserveRequest(t, pos(f.seq.epoch, 0), "alice", read)
	_, err := f.seq.Reserve(context.Background(), req)
	require.NoError(t, err)
	req, _ = f.reserveRequest(t, pos(f.seq.epoch, 1), "alice", read)
	_, err = f.seq.Reserve(context.Background(), req)
	requireCode(t, err, codes.ResourceExhausted)
	req, _ = f.reserveRequest(t, pos(f.seq.epoch, 1), "bob", read)
	_, err = f.seq.Reserve(context.Background(), req)
	require.NoError(t, err)
}

// fakeSubscribeServer collects streamed entries until its context is cancelled
type fakeSubscribeServer struct {
	grpc.ServerStream
	ctx     context.Context
	entries chan *shardlogpb.LogEntry
}

func (s *fakeSubscribeServer) Context() context.Context { return s.ctx }

// SendHeader accepts the header with which the sequencer accepts a subscription
func (s *fakeSubscribeServer) SendHeader(metadata.MD) error { return nil }

func (s *fakeSubscribeServer) Send(e *shardlogpb.LogEntry) error {
	s.entries <- e
	return nil
}

type fakeSigner struct{}

func (fakeSigner) Sign([]byte) ([]byte, error) { return []byte("peer-signature"), nil }
func (fakeSigner) Serialize() ([]byte, error) {
	return protoutil.MarshalOrPanic(&mspproto.SerializedIdentity{Mspid: "Org2MSP"}), nil
}

func subscribeRequest(t *testing.T, info *shardlogpb.SubscribeInfo, channel string, ts time.Time) *shardlogpb.SubscribeRequest {
	env, err := protoutil.CreateSignedEnvelope(cb.HeaderType_MESSAGE, channel, fakeSigner{}, info, 0, 0)
	require.NoError(t, err)
	payload, err := protoutil.UnmarshalPayload(env.GetPayload())
	require.NoError(t, err)
	chdr, err := protoutil.UnmarshalChannelHeader(payload.GetHeader().GetChannelHeader())
	require.NoError(t, err)
	chdr.Timestamp = timestamppb.New(ts)
	payload.Header.ChannelHeader = protoutil.MarshalOrPanic(chdr)
	env.Payload = protoutil.MarshalOrPanic(payload)
	return &shardlogpb.SubscribeRequest{Envelope: protoutil.MarshalOrPanic(env)}
}

func TestSequencerSubscribe(t *testing.T) {
	f := newSequencerFixture(t, SequencerConfig{})
	epoch := f.seq.epoch
	for i, creator := range []string{"alice", "bob"} {
		req, _ := f.reserveRequest(t, pos(epoch, uint64(i)), creator, func(b *rwsetutil.RWSetBuilder) {
			b.AddToWriteSet(testShard, creator, []byte("v"))
		})
		_, err := f.seq.Reserve(context.Background(), req)
		require.NoError(t, err)
	}

	subscribe := func(info *shardlogpb.SubscribeInfo) (*fakeSubscribeServer, context.CancelFunc, chan error) {
		ctx, cancel := context.WithCancel(context.Background())
		srv := &fakeSubscribeServer{ctx: ctx, entries: make(chan *shardlogpb.LogEntry, 10)}
		done := make(chan error, 1)
		req := subscribeRequest(t, info, info.GetChannel(), time.Now())
		go func() { done <- f.seq.Subscribe(req, srv) }()
		return srv, cancel, done
	}

	// from index 2 of the current epoch
	srv, cancel, done := subscribe(&shardlogpb.SubscribeInfo{Channel: testChannel, Shard: testShard, Epoch: epoch, FromIndex: 2})
	require.Equal(t, uint64(2), (<-srv.entries).GetPosition().GetIndex())
	// new entries are pushed
	req, _ := f.reserveRequest(t, pos(epoch, 2), "carol", func(b *rwsetutil.RWSetBuilder) { b.AddToWriteSet(testShard, "c", []byte("v")) })
	_, err := f.seq.Reserve(context.Background(), req)
	require.NoError(t, err)
	require.Equal(t, uint64(3), (<-srv.entries).GetPosition().GetIndex())
	cancel()
	require.NoError(t, <-done)

	// a subscriber from another epoch receives a snapshot of this epoch, then
	// the entries from index 1
	srv, cancel, done = subscribe(&shardlogpb.SubscribeInfo{Channel: testChannel, Shard: testShard, Epoch: epoch + 1, FromIndex: 3})
	first := <-srv.entries
	require.Equal(t, pos(epoch, 0), first.GetPosition())
	require.NotNil(t, first.GetSnapshot())
	require.Equal(t, uint64(1), (<-srv.entries).GetPosition().GetIndex())
	cancel()
	require.NoError(t, <-done)

	// readers only: the subscription is checked against event/Block
	last := f.acl.last()
	require.Equal(t, resources.Event_Block, last.resName)
	require.IsType(t, &cb.Envelope{}, last.idinfo)
}

func TestSequencerSubscribeRejected(t *testing.T) {
	info := &shardlogpb.SubscribeInfo{Channel: testChannel, Shard: testShard}
	denied := func(f *sequencerFixture) { f.acl.err = errors.New("denied") }
	noSetup := func(*sequencerFixture) {}
	tests := []struct {
		name  string
		setup func(f *sequencerFixture)
		req   func(t *testing.T) *shardlogpb.SubscribeRequest
		code  codes.Code
	}{
		{
			name:  "not a reader",
			setup: denied,
			req: func(t *testing.T) *shardlogpb.SubscribeRequest {
				return subscribeRequest(t, info, testChannel, time.Now())
			},
			code: codes.PermissionDenied,
		},
		{
			name:  "stale request",
			setup: noSetup,
			req: func(t *testing.T) *shardlogpb.SubscribeRequest {
				return subscribeRequest(t, info, testChannel, time.Now().Add(-time.Hour))
			},
			code: codes.InvalidArgument,
		},
		{
			name:  "envelope for another channel",
			setup: noSetup,
			req: func(t *testing.T) *shardlogpb.SubscribeRequest {
				return subscribeRequest(t, info, "other", time.Now())
			},
			code: codes.InvalidArgument,
		},
		{
			name:  "unknown shard",
			setup: noSetup,
			req: func(t *testing.T) *shardlogpb.SubscribeRequest {
				return subscribeRequest(t, &shardlogpb.SubscribeInfo{Channel: testChannel, Shard: "nope"}, testChannel, time.Now())
			},
			code: codes.NotFound,
		},
		{
			name:  "garbage",
			setup: noSetup,
			req: func(*testing.T) *shardlogpb.SubscribeRequest {
				return &shardlogpb.SubscribeRequest{Envelope: []byte("x")}
			},
			code: codes.InvalidArgument,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newSequencerFixture(t, SequencerConfig{})
			tt.setup(f)
			srv := &fakeSubscribeServer{ctx: context.Background(), entries: make(chan *shardlogpb.LogEntry, 1)}
			requireCode(t, f.seq.Subscribe(tt.req(t), srv), tt.code)
		})
	}
}

// ledgerTxIDs answers TxIDChecker from a set of committed transaction IDs
type ledgerTxIDs struct {
	*stubDeserializers
	committed map[string]bool
	err       error
}

func (l *ledgerTxIDs) TxIDExists(_, txID string) (bool, error) { return l.committed[txID], l.err }

// TestReserveRefusesCommittedTxID is the regression test of issue VL-11: once the
// log forgets a resolved transaction at its horizon, only the ledger can tell
// that its ID is taken; reserving it again would create a reservation that fails
// at commit (DUPLICATE_TXID) and drops every transaction that read from it
func TestReserveRefusesCommittedTxID(t *testing.T) {
	forgetAfterCommit := func(t *testing.T, resources VerifierResources) (*Sequencer, *shardlogpb.ReserveRequest, string) {
		f := newSequencerFixture(t, SequencerConfig{})
		seq, err := NewSequencer(SequencerConfig{Shards: map[string][]string{testChannel: {testShard}}}, f.acl, resources)
		require.NoError(t, err)
		l := seq.slots[shardKey{testChannel, testShard}].log
		now := time.Now()
		// commit txID, then advance the horizon past its resolution: the log forgets it
		forget := func(txID string) {
			l.resolveBlock(3, []txOutcome{{txID, true}})
			for i := 0; l.lookup(txID) != nil && i < 10; i++ {
				_, err := l.reserve(l.position(), res(fmt.Sprintf("filler-%s-%d", txID, i), nil, writes("z")), now)
				require.NoError(t, err)
				now = now.Add(time.Minute)
				l.advanceHorizon(now, time.Minute)
			}
			require.Nil(t, l.lookup(txID), "the log has forgotten the transaction")
		}
		req, txID := f.reserveRequest(t, pos(seq.epoch, 0), "alice", withdraw)
		_, err = seq.Reserve(context.Background(), req)
		require.NoError(t, err)
		forget(txID)
		req.Snapshot = l.position()
		return seq, req, txID
	}

	t.Run("without the ledger check the doomed duplicate is admitted (the issue)", func(t *testing.T) {
		seq, req, _ := forgetAfterCommit(t, &stubDeserializers{d: okDeserializer()})
		_, err := seq.Reserve(context.Background(), req)
		require.NoError(t, err, "the log alone cannot tell the ID was used")
	})

	t.Run("an ID in the ledger is refused", func(t *testing.T) {
		resources := &ledgerTxIDs{stubDeserializers: &stubDeserializers{d: okDeserializer()}, committed: map[string]bool{}}
		seq, req, txID := forgetAfterCommit(t, resources)
		resources.committed[txID] = true
		before := seq.slots[shardKey{testChannel, testShard}].log.position()
		_, err := seq.Reserve(context.Background(), req)
		requireCode(t, err, codes.AlreadyExists)
		require.ErrorContains(t, err, "already in the ledger")
		require.True(t, proto.Equal(before, seq.slots[shardKey{testChannel, testShard}].log.position()), "nothing reserved")
	})

	t.Run("a ledger that cannot be read refuses the reservation", func(t *testing.T) {
		resources := &ledgerTxIDs{stubDeserializers: &stubDeserializers{d: okDeserializer()}, err: errors.New("disk")}
		f := newSequencerFixture(t, SequencerConfig{})
		seq, err := NewSequencer(SequencerConfig{Shards: map[string][]string{testChannel: {testShard}}}, f.acl, resources)
		require.NoError(t, err)
		req, _ := f.reserveRequest(t, pos(seq.epoch, 0), "alice", withdraw)
		_, err = seq.Reserve(context.Background(), req)
		requireCode(t, err, codes.Unavailable)
	})
}

// okDeserializer returns a deserializer whose identities pass every check
func okDeserializer() msp.IdentityDeserializer {
	d := &endorserfake.IdentityDeserializer{}
	d.DeserializeIdentityReturns(&endorserfake.Identity{}, nil)
	return d
}

// Only a speculative simulation may be reserved. A transaction simulated on
// committed state (the endorser fell back after a range scan, or does not
// speculate) carries no marker: committing it records no last writer, so every
// transaction that read its reserved writes would abort. The sequencer refuses it,
// and the Gateway submits it unreserved.
func TestSequencerRefusesUnspeculatedReservation(t *testing.T) {
	for name, build := range map[string]func(*rwsetutil.RWSetBuilder){
		"writes without the marker": withdraw,
		"reads without a speculative read": func(b *rwsetutil.RWSetBuilder) {
			b.AddToReadSet(testShard, "acctA", nil)
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newSequencerFixture(t, SequencerConfig{})
			sp, spBytes := signedProposal(t, testChannel, testShard, "alice")
			_, err := f.seq.Reserve(context.Background(), &shardlogpb.ReserveRequest{
				Channel:          testChannel,
				Shard:            testShard,
				Snapshot:         pos(f.seq.epoch, 0),
				SignedProposal:   spBytes,
				ProposalResponse: endorsedResponseWith(t, sp, 200, build, false),
			})
			requireCode(t, err, codes.PermissionDenied)
			require.ErrorContains(t, err, "not simulated speculatively")
		})
	}
}

// TestZeroBurstMeansDefault covers issue VL-30: like the configuration's other zero
// values, a zero burst means the default, not a limiter that refuses everything
func TestZeroBurstMeansDefault(t *testing.T) {
	f := newSequencerFixture(t, SequencerConfig{ReservationsPerSecond: 1})
	e := f.seq.epoch
	for i := range DefaultReservationBurst {
		reserveTx(t, f, pos(e, uint64(i)), fmt.Sprintf("tx%d", i), writeKey(fmt.Sprintf("k%d", i)))
	}
}

// TestRetainedBytesMetric covers the metric that issue VL-04's fix list asked for:
// the sequencer reports the bytes each shard log retains
func TestRetainedBytesMetric(t *testing.T) {
	provider := &metricsfakes.Provider{}
	gauge := &metricsfakes.Gauge{}
	provider.NewGaugeReturns(gauge)
	gauge.WithReturns(gauge)
	f := newSequencerFixture(t, SequencerConfig{Metrics: NewMetrics(provider)})
	reserveTx(t, f, pos(f.seq.epoch, 0), "tx1", writeKey("a"))
	f.seq.expire()
	require.GreaterOrEqual(t, gauge.SetCallCount(), 1)
	require.Greater(t, gauge.SetArgsForCall(gauge.SetCallCount()-1), 0.0)
	require.Equal(t, []string{"channel", testChannel, "shard", testShard}, gauge.WithArgsForCall(0))
	require.Nil(t, NewMetrics(nil))
}
