/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"testing"
	"time"

	cb "github.com/hyperledger/fabric-protos-go-apiv2/common"
	mspproto "github.com/hyperledger/fabric-protos-go-apiv2/msp"
	pb "github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"github.com/hyperledger/fabric/core/endorser"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

// recordingBroadcaster records the order transactions reach the ordering service
type recordingBroadcaster struct {
	mu    sync.Mutex
	txIDs []string
	err   map[string]error
}

func (b *recordingBroadcaster) BroadcastInOrder(_ context.Context, _ string, env *cb.Envelope) error {
	payload, _ := protoutil.UnmarshalPayload(env.GetPayload())
	chdr, _ := protoutil.UnmarshalChannelHeader(payload.GetHeader().GetChannelHeader())
	b.mu.Lock()
	defer b.mu.Unlock()
	b.txIDs = append(b.txIDs, chdr.GetTxId())
	return b.err[chdr.GetTxId()]
}

func (b *recordingBroadcaster) order() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.txIDs...)
}

type creatorSigner struct{ creator string }

func (s creatorSigner) Sign([]byte) ([]byte, error) { return []byte("client-signature"), nil }
func (s creatorSigner) Serialize() ([]byte, error) {
	return protoutil.MarshalOrPanic(&mspproto.SerializedIdentity{Mspid: "Org1MSP", IdBytes: []byte(s.creator)}), nil
}

// pendingTx is a reserved transaction and its client-signed envelope
type pendingTx struct {
	txID     string
	envelope []byte
}

// reserveTx reserves a transaction of creator at snapshot and returns it with its
// signed envelope; build fills its read-write set
func reserveTx(t *testing.T, f *sequencerFixture, snapshot *shardlogpb.Position, creator string, build func(*rwsetutil.RWSetBuilder)) pendingTx {
	sp, spBytes := signedProposal(t, testChannel, testShard, creator)
	respBytes := endorsedResponse(t, sp, 200, build)
	_, err := f.seq.Reserve(context.Background(), &shardlogpb.ReserveRequest{
		Channel: testChannel, Shard: testShard, Snapshot: snapshot,
		SignedProposal: spBytes, ProposalResponse: respBytes,
	})
	require.NoError(t, err)
	return pendingTx{txID: txIDOf(t, sp), envelope: envelopeFor(t, sp, respBytes, creator)}
}

func txIDOf(t *testing.T, sp *pb.SignedProposal) string {
	up, err := endorser.UnpackProposal(sp)
	require.NoError(t, err)
	return up.TxID()
}

func envelopeFor(t *testing.T, sp *pb.SignedProposal, respBytes []byte, creator string) []byte {
	prop := &pb.Proposal{}
	require.NoError(t, proto.Unmarshal(sp.GetProposalBytes(), prop))
	resp := &pb.ProposalResponse{}
	require.NoError(t, proto.Unmarshal(respBytes, resp))
	env, err := protoutil.CreateSignedTx(prop, creatorSigner{creator}, resp)
	require.NoError(t, err)
	return protoutil.MarshalOrPanic(env)
}

func confirm(f *sequencerFixture, envelope []byte) error {
	_, err := f.seq.Confirm(context.Background(), &shardlogpb.ConfirmRequest{Channel: testChannel, Shard: testShard, Envelope: envelope})
	return err
}

func valueHash(v string) []byte {
	h := sha256.Sum256([]byte(v))
	return h[:]
}

// a producer writing acctA, and a child that read the producer's value speculatively
func producerAndChild(t *testing.T, f *sequencerFixture) (pendingTx, pendingTx) {
	epoch := f.seq.epoch
	parent := reserveTx(t, f, pos(epoch, 0), "alice", func(b *rwsetutil.RWSetBuilder) {
		b.AddToReadSet(testShard, "acctA", nil)
		b.AddToWriteSet(testShard, "acctA", []byte("90"))
	})
	child := reserveTx(t, f, pos(epoch, 1), "bob", func(b *rwsetutil.RWSetBuilder) {
		b.AddToSpecReadSet(testShard, "acctA", parent.txID, valueHash("90"))
		b.AddToWriteSet(testShard, "acctA", []byte("70"))
	})
	return parent, child
}

func TestConfirmSubmitsParentBeforeChild(t *testing.T) {
	f := newSequencerFixture(t, SequencerConfig{ParentWaitTimeout: 5 * time.Second})
	b := &recordingBroadcaster{}
	f.seq.SetBroadcaster(b)
	parent, child := producerAndChild(t, f)

	// the child is confirmed first and must wait for its parent
	childDone := make(chan error, 1)
	go func() { childDone <- confirm(f, child.envelope) }()
	select {
	case err := <-childDone:
		t.Fatalf("child confirmed before its parent was submitted: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	require.Empty(t, b.order())

	require.NoError(t, confirm(f, parent.envelope))
	require.NoError(t, <-childDone)
	require.Equal(t, []string{parent.txID, child.txID}, b.order())

	// confirming again is idempotent and broadcasts nothing more
	require.NoError(t, confirm(f, child.envelope))
	require.Len(t, b.order(), 2)

	// the client's envelope was checked against the Writers ACL
	last := f.acl.last()
	require.Equal(t, "peer/Propose", last.resName)
	require.IsType(t, &cb.Envelope{}, last.idinfo)
}

func TestConfirmIndependentTransactionsDoNotWait(t *testing.T) {
	f := newSequencerFixture(t, SequencerConfig{ParentWaitTimeout: time.Hour})
	b := &recordingBroadcaster{}
	f.seq.SetBroadcaster(b)
	epoch := f.seq.epoch
	unconfirmed := reserveTx(t, f, pos(epoch, 0), "alice", func(b *rwsetutil.RWSetBuilder) { b.AddToWriteSet(testShard, "a", []byte("1")) })
	independent := reserveTx(t, f, pos(epoch, 1), "bob", func(b *rwsetutil.RWSetBuilder) { b.AddToWriteSet(testShard, "b", []byte("1")) })
	_ = unconfirmed
	require.NoError(t, confirm(f, independent.envelope), "an unconfirmed earlier reservation does not block an independent one")
	require.Equal(t, []string{independent.txID}, b.order())
}

func TestConfirmParentFailures(t *testing.T) {
	t.Run("parent never submitted", func(t *testing.T) {
		f := newSequencerFixture(t, SequencerConfig{ParentWaitTimeout: 50 * time.Millisecond})
		b := &recordingBroadcaster{}
		f.seq.SetBroadcaster(b)
		_, child := producerAndChild(t, f)
		err := confirm(f, child.envelope)
		requireCode(t, err, codes.Aborted)
		require.ErrorContains(t, err, "was not submitted within")
		require.Empty(t, b.order())
	})
	t.Run("parent broadcast failed", func(t *testing.T) {
		f := newSequencerFixture(t, SequencerConfig{ParentWaitTimeout: 5 * time.Second})
		b := &recordingBroadcaster{err: map[string]error{}}
		f.seq.SetBroadcaster(b)
		parent, child := producerAndChild(t, f)
		b.err[parent.txID] = errors.New("orderer rejected")
		requireCode(t, confirm(f, parent.envelope), codes.Unavailable)
		requireCode(t, confirm(f, child.envelope), codes.Aborted)
		require.Equal(t, []string{parent.txID}, b.order())
	})
}

func TestConfirmRejected(t *testing.T) {
	f := newSequencerFixture(t, SequencerConfig{})
	f.seq.SetBroadcaster(&recordingBroadcaster{})
	epoch := f.seq.epoch
	build := func(b *rwsetutil.RWSetBuilder) { b.AddToWriteSet(testShard, "a", []byte("1")) }

	t.Run("not reserved", func(t *testing.T) {
		sp, _ := signedProposal(t, testChannel, testShard, "carol")
		err := confirm(f, envelopeFor(t, sp, endorsedResponse(t, sp, 200, build), "carol"))
		requireCode(t, err, codes.NotFound)
	})
	t.Run("payload swapped after reserving", func(t *testing.T) {
		sp, spBytes := signedProposal(t, testChannel, testShard, "dave")
		_, err := f.seq.Reserve(context.Background(), &shardlogpb.ReserveRequest{
			Channel: testChannel, Shard: testShard, Snapshot: pos(epoch, 0),
			SignedProposal: spBytes, ProposalResponse: endorsedResponse(t, sp, 200, build),
		})
		require.NoError(t, err)
		swapped := endorsedResponse(t, sp, 200, func(b *rwsetutil.RWSetBuilder) { b.AddToWriteSet(testShard, "a", []byte("999")) })
		err = confirm(f, envelopeFor(t, sp, swapped, "dave"))
		requireCode(t, err, codes.PermissionDenied)
		require.ErrorContains(t, err, "does not carry the reserved proposal response")
	})
	t.Run("creator may not propose", func(t *testing.T) {
		tx := reserveTx(t, f, f.seq.slots[shardKey{testChannel, testShard}].log.position(), "erin", build)
		f.acl.err = errors.New("denied")
		defer func() { f.acl.err = nil }()
		requireCode(t, confirm(f, tx.envelope), codes.PermissionDenied)
	})
	t.Run("garbage", func(t *testing.T) {
		requireCode(t, confirm(f, []byte("x")), codes.PermissionDenied)
	})
	t.Run("unknown shard", func(t *testing.T) {
		_, err := f.seq.Confirm(context.Background(), &shardlogpb.ConfirmRequest{Channel: testChannel, Shard: "nope"})
		requireCode(t, err, codes.NotFound)
	})
}

func TestConfirmWithoutBroadcaster(t *testing.T) {
	f := newSequencerFixture(t, SequencerConfig{})
	tx := reserveTx(t, f, pos(f.seq.epoch, 0), "alice", func(b *rwsetutil.RWSetBuilder) { b.AddToWriteSet(testShard, "a", []byte("1")) })
	err := confirm(f, tx.envelope)
	requireCode(t, err, codes.Unavailable)
	require.ErrorContains(t, err, "cannot reach the ordering service")
}

// gatedBroadcaster holds every broadcast until release is closed, and records how
// many were in flight at once
type gatedBroadcaster struct {
	mu          sync.Mutex
	inflight    int
	maxInflight int
	order       []string
	started     chan string
	release     chan struct{}
}

func (b *gatedBroadcaster) BroadcastInOrder(_ context.Context, _ string, env *cb.Envelope) error {
	payload, _ := protoutil.UnmarshalPayload(env.GetPayload())
	chdr, _ := protoutil.UnmarshalChannelHeader(payload.GetHeader().GetChannelHeader())
	b.mu.Lock()
	b.inflight++
	b.maxInflight = max(b.maxInflight, b.inflight)
	b.order = append(b.order, chdr.GetTxId())
	b.mu.Unlock()
	b.started <- chdr.GetTxId()
	<-b.release
	b.mu.Lock()
	b.inflight--
	b.mu.Unlock()
	return nil
}

func TestConfirmBroadcastsIndependentTransactionsConcurrently(t *testing.T) {
	f := newSequencerFixture(t, SequencerConfig{ParentWaitTimeout: 5 * time.Second})
	b := &gatedBroadcaster{started: make(chan string, 3), release: make(chan struct{})}
	f.seq.SetBroadcaster(b)
	parent, child := producerAndChild(t, f)
	independent := reserveTx(t, f, pos(f.seq.epoch, 2), "carol", writeKey("b"))

	errs := make(chan error, 3)
	for _, tx := range []pendingTx{child, parent, independent} {
		go func() { errs <- confirm(f, tx.envelope) }()
	}
	next := func() string {
		select {
		case id := <-b.started:
			return id
		case <-time.After(5 * time.Second):
			t.Fatal("no broadcast started")
			return ""
		}
	}

	// the parent and the independent transaction are in flight together
	require.ElementsMatch(t, []string{parent.txID, independent.txID}, []string{next(), next()})
	// the child waits for its parent's acknowledgement
	select {
	case id := <-b.started:
		t.Fatalf("%s was broadcast before its parent was acknowledged", id)
	case <-time.After(100 * time.Millisecond):
	}
	close(b.release)
	require.Equal(t, child.txID, next())
	for range 3 {
		require.NoError(t, <-errs)
	}
	require.Equal(t, 2, b.maxInflight)
	require.Equal(t, child.txID, b.order[2])
}
