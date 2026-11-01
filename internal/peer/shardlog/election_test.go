/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cb "github.com/hyperledger/fabric-protos-go-apiv2/common"
	mspproto "github.com/hyperledger/fabric-protos-go-apiv2/msp"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/hyperledger/fabric/msp"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Test identities: a creator is "mspID|role|secret", and a signature is the
// SHA-256 of the secret and the message.

func testSign(secret string, msg []byte) []byte {
	h := sha256.Sum256(append([]byte(secret+"|"), msg...))
	return h[:]
}

type testSigner struct{ mspID, role, secret string }

func (s testSigner) Sign(msg []byte) ([]byte, error) { return testSign(s.secret, msg), nil }
func (s testSigner) Serialize() ([]byte, error) {
	return []byte(s.mspID + "|" + s.role + "|" + s.secret), nil
}

type testIdentity struct {
	msp.Identity
	mspID, role, secret string
}

func (i testIdentity) GetMSPIdentifier() string { return i.mspID }
func (i testIdentity) Validate() error          { return nil }
func (i testIdentity) Verify(msg, sig []byte) error {
	if !bytes.Equal(sig, testSign(i.secret, msg)) {
		return errors.New("bad signature")
	}
	return nil
}

func (i testIdentity) SatisfiesPrincipal(p *mspproto.MSPPrincipal) error {
	role := &mspproto.MSPRole{}
	if err := proto.Unmarshal(p.GetPrincipal(), role); err != nil {
		return err
	}
	if role.GetRole() != mspproto.MSPRole_PEER || role.GetMspIdentifier() != i.mspID || i.role != "peer" {
		return errors.New("not a peer of the MSP")
	}
	return nil
}

type testDeserializer struct{ msp.IdentityDeserializer }

func (testDeserializer) DeserializeIdentity(b []byte) (msp.Identity, error) {
	parts := strings.Split(string(b), "|")
	if len(parts) != 3 {
		return nil, errors.New("unknown identity")
	}
	return testIdentity{mspID: parts[0], role: parts[1], secret: parts[2]}, nil
}

type testIdentities struct{}

func (testIdentities) IdentityDeserializer(string) (msp.IdentityDeserializer, error) {
	return testDeserializer{}, nil
}

func testCandidates(n int) []Candidate {
	var cs []Candidate
	for i := range n {
		cs = append(cs, Candidate{Address: fmt.Sprintf("peer%d.example.com:7051", i), MSPID: fmt.Sprintf("Org%dMSP", i)})
	}
	return cs
}

func candidateSigner(i int) testSigner {
	return testSigner{mspID: fmt.Sprintf("Org%dMSP", i), role: "peer", secret: fmt.Sprintf("peer%d-key", i)}
}

// memNet delivers lease messages between elections in one process, signed and
// verified as over gRPC; a candidate that is down neither sends nor answers
type memNet struct {
	mu    sync.Mutex
	nodes map[uint32]*Election
	down  map[uint32]bool
}

type memSender struct {
	net    *memNet
	self   uint32
	signer Signer
}

func (m *memSender) send(ctx context.Context, to uint32, msg *shardlogpb.LeaseMessage) (*shardlogpb.LeaseResponse, error) {
	m.net.mu.Lock()
	e, down := m.net.nodes[to], m.net.down[to] || m.net.down[m.self]
	m.net.mu.Unlock()
	if e == nil || down {
		return nil, status.Error(codes.Unavailable, "candidate down")
	}
	env, err := protoutil.CreateSignedEnvelope(cb.HeaderType_MESSAGE, msg.GetChannel(), m.signer, msg, 0, 0)
	if err != nil {
		return nil, err
	}
	envBytes, err := proto.Marshal(env)
	if err != nil {
		return nil, err
	}
	return e.Lease(ctx, &shardlogpb.LeaseRequest{Envelope: envBytes})
}

type testCluster struct {
	t          *testing.T
	net        *memNet
	candidates []Candidate
	shards     map[string][]string
	lease      time.Duration
	mu         sync.Mutex
	seqs       []*Sequencer
	elections  []*Election
	cancels    []context.CancelFunc
	overlaps   atomic.Int64
}

func newTestCluster(t *testing.T, n int, shards map[string][]string, lease time.Duration) *testCluster {
	c := &testCluster{
		t:          t,
		net:        &memNet{nodes: map[uint32]*Election{}, down: map[uint32]bool{}},
		candidates: testCandidates(n),
		shards:     shards,
		lease:      lease,
		seqs:       make([]*Sequencer, n),
		elections:  make([]*Election, n),
		cancels:    make([]context.CancelFunc, n),
	}
	for i := range n {
		c.start(i)
	}
	// a candidate that stops is not cancelled by the test's end otherwise
	t.Cleanup(func() {
		for i := range n {
			c.stop(i)
		}
	})
	go c.monitor(t.Context())
	return c
}

// start starts candidate i afresh, as after a restart: nothing survives
func (c *testCluster) start(i int) {
	seq, err := NewSequencer(SequencerConfig{Shards: c.shards, Leased: true}, nopACL{}, soakDeserializers{})
	require.NoError(c.t, err)
	e, err := NewElection(ElectionConfig{Candidates: c.candidates, Self: uint32(i), Shards: c.shards, LeaseDuration: c.lease},
		seq, &memSender{net: c.net, self: uint32(i), signer: candidateSigner(i)}, testIdentities{})
	require.NoError(c.t, err)
	ctx, cancel := context.WithCancel(context.Background())
	c.mu.Lock()
	c.seqs[i], c.elections[i], c.cancels[i] = seq, e, cancel
	c.mu.Unlock()
	c.net.mu.Lock()
	c.net.nodes[uint32(i)] = e
	c.net.down[uint32(i)] = false
	c.net.mu.Unlock()
	go e.Run(ctx)
}

// stop crashes candidate i: it stops campaigning and is unreachable. Its
// sequencer stays in memory, so that the test sees it stop serving at the end of
// its lease.
func (c *testCluster) stop(i int) {
	c.mu.Lock()
	cancel := c.cancels[i]
	c.mu.Unlock()
	cancel()
	c.net.mu.Lock()
	c.net.down[uint32(i)] = true
	c.net.mu.Unlock()
}

// serving returns the candidates whose sequencer serves key now
func (c *testCluster) serving(key shardKey) []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []int
	for i, seq := range c.seqs {
		if seq.serving(key) != nil {
			out = append(out, i)
		}
	}
	return out
}

// leader returns the one candidate serving key, or -1
func (c *testCluster) leader(key shardKey) int {
	if s := c.serving(key); len(s) == 1 {
		return s[0]
	}
	return -1
}

// monitor counts the instants at which two sequencers serve the same shard
func (c *testCluster) monitor(ctx context.Context) {
	for ctx.Err() == nil {
		for channel, shards := range c.shards {
			for _, shard := range shards {
				if len(c.serving(shardKey{channel, shard})) > 1 {
					c.overlaps.Add(1)
				}
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestPreferenceSpreadsShards(t *testing.T) {
	cs := testCandidates(3)
	first := map[uint32]int{}
	for i := range 300 {
		order := preference(cs, "ch", fmt.Sprintf("cc%d", i))
		require.ElementsMatch(t, []uint32{0, 1, 2}, order)
		require.Equal(t, order, preference(cs, "ch", fmt.Sprintf("cc%d", i)), "deterministic")
		first[order[0]]++
	}
	for i := range uint32(3) {
		require.InDelta(t, 100, first[i], 30, "candidate %d leads %d of 300 shards", i, first[i])
	}
	// removing a candidate keeps the relative order of the others
	order := preference(cs, "ch", "cc")
	without := preference(cs[:2], "ch", "cc")
	var kept []uint32
	for _, i := range order {
		if i < 2 {
			kept = append(kept, i)
		}
	}
	require.Equal(t, kept, without)
}

func TestElectionElectsThePreferredCandidates(t *testing.T) {
	shards := map[string][]string{"ch": {"cc0", "cc1", "cc2", "cc3", "cc4", "cc5"}}
	lease := 500 * time.Millisecond
	c := newTestCluster(t, 3, shards, lease)
	for _, shard := range shards["ch"] {
		key := shardKey{"ch", shard}
		want := int(preference(c.candidates, "ch", shard)[0])
		require.Eventually(t, func() bool { return c.leader(key) == want }, 4*lease, 5*time.Millisecond, "shard %s led by candidate %d", shard, want)
		// every candidate tells the same leader
		for i := range 3 {
			resp, err := c.elections[i].Leader(t.Context(), &shardlogpb.LeaderRequest{Channel: "ch", Shard: shard})
			require.NoError(t, err)
			require.Equal(t, uint32(want), resp.GetLease().GetHolder(), "candidate %d's answer for %s", i, shard)
		}
		// the others refuse with Unavailable
		for i := range 3 {
			if i == want {
				continue
			}
			_, err := c.seqs[i].CurrentIndex(t.Context(), &shardlogpb.CurrentIndexRequest{Channel: "ch", Shard: shard})
			require.Equal(t, codes.Unavailable, status.Code(err))
			require.ErrorContains(t, err, ErrNotLeader.Error())
		}
	}
	// renewals keep the same leaders and epochs for several leases
	epochs := map[string]uint64{}
	for _, shard := range shards["ch"] {
		key := shardKey{"ch", shard}
		epochs[shard] = c.seqs[c.leader(key)].serving(key).epoch
	}
	time.Sleep(4 * lease)
	for _, shard := range shards["ch"] {
		key := shardKey{"ch", shard}
		l := c.leader(key)
		require.Equal(t, int(preference(c.candidates, "ch", shard)[0]), l)
		require.Equal(t, epochs[shard], c.seqs[l].serving(key).epoch, "renewed, not re-elected")
	}
	_, err := c.elections[0].Leader(t.Context(), &shardlogpb.LeaderRequest{Channel: "ch", Shard: "other"})
	require.Equal(t, codes.NotFound, status.Code(err))
	require.Zero(t, c.overlaps.Load(), "two sequencers served one shard")
}

func TestElectionFailsOver(t *testing.T) {
	shards := map[string][]string{"ch": {"cc0", "cc1", "cc2"}}
	lease := 500 * time.Millisecond
	c := newTestCluster(t, 3, shards, lease)
	key := shardKey{"ch", "cc0"}
	require.Eventually(t, func() bool { return c.leader(key) >= 0 }, 4*lease, 5*time.Millisecond)
	old := c.leader(key)
	oldLog := c.seqs[old].serving(key)
	stream, err := (&LocalSource{Sequencer: c.seqs[old]}).Subscribe(t.Context(), "ch", "cc0", 0, 1)
	require.NoError(t, err)
	streamErr := make(chan error, 1)
	go func() {
		for {
			if _, err := stream.Recv(); err != nil {
				streamErr <- err
				return
			}
		}
	}()

	killed := time.Now()
	c.stop(old)
	var next int
	require.Eventually(t, func() bool {
		next = c.leader(key)
		return next >= 0 && next != old
	}, 2*lease, 5*time.Millisecond, "a new leader within two leases")
	took := time.Since(killed)
	t.Logf("new leader %d after %s (lease %s)", next, took, lease)
	require.NotEqual(t, oldLog.epoch, c.seqs[next].serving(key).epoch, "a new tenure starts a new epoch")

	// the old leader's sequencer stopped at the end of its lease and ended its subscription
	select {
	case err := <-streamErr:
		require.Equal(t, codes.Unavailable, status.Code(err))
	case <-time.After(lease):
		t.Fatal("the old leader's subscription did not end")
	}
	require.Nil(t, c.seqs[old].serving(key))

	// the restarted candidate rejoins without taking its shards back
	c.start(old)
	time.Sleep(3 * lease)
	require.Equal(t, next, c.leader(key), "no hand-back")
	require.Zero(t, c.overlaps.Load(), "two sequencers served one shard")
}

func TestElectionNeedsAMajority(t *testing.T) {
	shards := map[string][]string{"ch": {"cc0"}}
	lease := 300 * time.Millisecond
	c := newTestCluster(t, 3, shards, lease)
	key := shardKey{"ch", "cc0"}
	require.Eventually(t, func() bool { return c.leader(key) >= 0 }, 4*lease, 5*time.Millisecond)
	leader := c.leader(key)
	// isolate the leader with one other candidate down: the remaining candidate
	// alone is no majority
	other := (leader + 1) % 3
	c.stop(leader)
	c.stop(other)
	time.Sleep(3 * lease)
	require.Empty(t, c.serving(key), "no leader without a majority")
	c.start(other)
	require.Eventually(t, func() bool { return c.leader(key) >= 0 }, 4*lease, 5*time.Millisecond, "a majority again elects a leader")
	require.Zero(t, c.overlaps.Load())
}

func TestElectionChecksLeaseRequests(t *testing.T) {
	cs := testCandidates(3)
	shards := map[string][]string{"ch": {"cc"}}
	seq, err := NewSequencer(SequencerConfig{Shards: shards, Leased: true}, nopACL{}, soakDeserializers{})
	require.NoError(t, err)
	e, err := NewElection(ElectionConfig{Candidates: cs, Self: 0, Shards: shards, LeaseDuration: time.Second}, seq, nil, testIdentities{})
	require.NoError(t, err)

	request := func(signer testSigner, msg *shardlogpb.LeaseMessage, mutate func(*cb.Envelope)) *shardlogpb.LeaseRequest {
		env, err := protoutil.CreateSignedEnvelope(cb.HeaderType_MESSAGE, msg.GetChannel(), signer, msg, 0, 0)
		require.NoError(t, err)
		if mutate != nil {
			mutate(env)
		}
		b, err := proto.Marshal(env)
		require.NoError(t, err)
		return &shardlogpb.LeaseRequest{Envelope: b}
	}
	prepare := func(from uint32) *shardlogpb.LeaseMessage {
		return &shardlogpb.LeaseMessage{Channel: "ch", Shard: "cc", Ballot: &shardlogpb.Ballot{Counter: 1, Candidate: from}, Candidate: from}
	}

	resp, err := e.Lease(t.Context(), request(candidateSigner(1), prepare(1), nil))
	require.NoError(t, err)
	require.False(t, resp.GetOk(), "the acceptor waits one lease after starting")
	require.Nil(t, resp.GetPromised())

	staleTimestamp := func(env *cb.Envelope) {
		payload, _ := protoutil.UnmarshalPayload(env.GetPayload())
		chdr, _ := protoutil.UnmarshalChannelHeader(payload.GetHeader().GetChannelHeader())
		chdr.Timestamp = timestamppb.New(time.Now().Add(-time.Hour))
		payload.Header.ChannelHeader = protoutil.MarshalOrPanic(chdr)
		env.Payload = protoutil.MarshalOrPanic(payload)
		env.Signature = testSign(candidateSigner(1).secret, env.GetPayload())
	}
	otherChannel := prepare(1)
	unknownShard := prepare(1)
	unknownShard.Shard = "nope"
	foreignBallot := prepare(1)
	foreignBallot.Ballot.Candidate = 2
	cases := []struct {
		name string
		req  *shardlogpb.LeaseRequest
		code codes.Code
	}{
		{"malformed", &shardlogpb.LeaseRequest{Envelope: []byte("junk")}, codes.InvalidArgument},
		{"channel mismatch", request(candidateSigner(1), otherChannel, func(env *cb.Envelope) {
			payload, _ := protoutil.UnmarshalPayload(env.GetPayload())
			chdr, _ := protoutil.UnmarshalChannelHeader(payload.GetHeader().GetChannelHeader())
			chdr.ChannelId = "other"
			payload.Header.ChannelHeader = protoutil.MarshalOrPanic(chdr)
			env.Payload = protoutil.MarshalOrPanic(payload)
		}), codes.InvalidArgument},
		{"stale", request(candidateSigner(1), prepare(1), staleTimestamp), codes.InvalidArgument},
		{"unknown shard", request(candidateSigner(1), unknownShard, nil), codes.NotFound},
		{"claims to be the acceptor itself", request(candidateSigner(0), prepare(0), nil), codes.InvalidArgument},
		{"candidate out of range", request(candidateSigner(1), prepare(7), nil), codes.InvalidArgument},
		{"ballot of another candidate", request(candidateSigner(1), foreignBallot, nil), codes.InvalidArgument},
		{"signer from another candidate's MSP", request(candidateSigner(2), prepare(1), nil), codes.PermissionDenied},
		{"bad signature", request(candidateSigner(1), prepare(1), func(env *cb.Envelope) { env.Signature = []byte("forged") }), codes.PermissionDenied},
		{"client, not a peer", request(testSigner{mspID: "Org1MSP", role: "client", secret: "c"}, prepare(1), nil), codes.PermissionDenied},
		{"unknown identity", request(testSigner{mspID: "Org1MSP|x", role: "peer", secret: "c"}, prepare(1), nil), codes.PermissionDenied},
	}
	for _, tc := range cases {
		_, err := e.Lease(t.Context(), tc.req)
		require.Equal(t, tc.code, status.Code(err), "%s: %v", tc.name, err)
	}

	// once ready, a valid prepare is promised
	e.acceptor.readyAt = time.Now()
	resp, err = e.Lease(t.Context(), request(candidateSigner(1), prepare(1), nil))
	require.NoError(t, err)
	require.True(t, resp.GetOk())
}

func TestAcceptorRefusesLongLeases(t *testing.T) {
	now := time.Now()
	a := newAcceptor(now, 0, time.Second)
	b := &shardlogpb.Ballot{Counter: 1, Candidate: 1}
	msg := func(phase shardlogpb.LeaseMessage_Phase, ms uint64) *shardlogpb.LeaseMessage {
		return &shardlogpb.LeaseMessage{Channel: "ch", Shard: "cc", Phase: phase, Ballot: b, Candidate: 1, DurationMs: ms}
	}
	require.True(t, a.handle(now, msg(shardlogpb.LeaseMessage_PREPARE, 0)).GetOk())
	require.False(t, a.handle(now, msg(shardlogpb.LeaseMessage_PROPOSE, 1001)).GetOk(), "longer than the acceptor's wait")
	require.True(t, a.handle(now, msg(shardlogpb.LeaseMessage_PROPOSE, 1000)).GetOk())
	require.Equal(t, uint32(1), a.lease(now, shardKey{"ch", "cc"}).GetHolder())
	require.Nil(t, a.lease(now.Add(time.Second), shardKey{"ch", "cc"}), "expired")
}
