/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"context"
	"crypto/sha256"
	"net"
	"strings"
	"testing"
	"time"

	endorserfake "github.com/hyperledger/fabric/core/endorser/fake"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/hyperledger/fabric/internal/pkg/comm"
	"github.com/hyperledger/fabric/msp"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func viperFrom(t *testing.T, yaml string) *viper.Viper {
	v := viper.New()
	v.SetConfigType("yaml")
	require.NoError(t, v.ReadConfig(strings.NewReader(yaml)))
	return v
}

func TestConfigFromViper(t *testing.T) {
	c, err := ConfigFromViper(viper.New())
	require.NoError(t, err)
	require.False(t, c.Enabled, "off by default")

	c, err = ConfigFromViper(viperFrom(t, `
peer:
  shardLog:
    enabled: true
    shards:
      mychannel: [bank, token]
    sequencer:
      address: seq.example.com:7051
      tlsRootCertFile: /certs/ca.pem
    reservationsPerSecond: 5
    reservationBurst: 7
    waitTimeout: 3s
`))
	require.NoError(t, err)
	require.Equal(t, Config{
		Enabled:                  true,
		Shards:                   map[string][]string{"mychannel": {"bank", "token"}},
		SequencerAddress:         "seq.example.com:7051",
		SequencerTLSRootCertFile: "/certs/ca.pem",
		ReservationsPerSecond:    5,
		ReservationBurst:         7,
		WaitTimeout:              3 * time.Second,
		RetryDelay:               time.Second,
		DialTimeout:              10 * time.Second,
		ParentWaitTimeout:        5 * time.Second,
		BroadcastTimeout:         30 * time.Second,
		ReservationTTL:           10 * time.Second,
		CommitTimeout:            time.Minute,
		ViewRetention:            2 * time.Minute,
		MaxLiveReservations:      10000,
	}, c)

	// the sample peer configuration leaves the shard log off
	sample := viper.New()
	sample.SetConfigFile("../../../sampleconfig/core.yaml")
	require.NoError(t, sample.ReadInConfig())
	c, err = ConfigFromViper(sample)
	require.NoError(t, err)
	require.False(t, c.Enabled)

	_, err = ConfigFromViper(viperFrom(t, "peer:\n  shardLog:\n    enabled: true\n"))
	require.ErrorContains(t, err, "at least one shard")
	_, err = ConfigFromViper(viperFrom(t, "peer:\n  shardLog:\n    enabled: true\n    shards:\n      ch: [cc]\n"))
	require.ErrorContains(t, err, "sequencer.address is required")
	c, err = ConfigFromViper(viperFrom(t, "peer:\n  shardLog:\n    enabled: true\n    shards:\n      ch: [cc]\n    sequencer:\n      enabled: true\n"))
	require.NoError(t, err)
	require.True(t, c.Sequencer)
	require.InDelta(t, 50, c.ReservationsPerSecond, 0)
}

func TestConfigCandidates(t *testing.T) {
	c, err := ConfigFromViper(viperFrom(t, `
peer:
  address: peer1.example.com:7051
  shardLog:
    enabled: true
    shards:
      ch: [cc]
    candidates:
      - address: peer0.example.com:7051
        mspID: Org0MSP
        tlsRootCertFile: /certs/org0.pem
      - address: peer1.example.com:7051
        mspID: Org1MSP
      - address: peer2.example.com:7051
        mspID: Org2MSP
`))
	require.NoError(t, err)
	require.Equal(t, []CandidateConfig{
		{Address: "peer0.example.com:7051", MSPID: "Org0MSP", TLSRootCertFile: "/certs/org0.pem"},
		{Address: "peer1.example.com:7051", MSPID: "Org1MSP"},
		{Address: "peer2.example.com:7051", MSPID: "Org2MSP"},
	}, c.Candidates)
	require.Equal(t, "peer1.example.com:7051", c.SelfAddress)
	require.Equal(t, 5*time.Second, c.LeaseDuration)

	base := "peer:\n  shardLog:\n    enabled: true\n    shards:\n      ch: [cc]\n"
	_, err = ConfigFromViper(viperFrom(t, base+"    sequencer:\n      enabled: true\n    candidates:\n      - {address: a, mspID: m}\n"))
	require.ErrorContains(t, err, "configure one or the other")
	_, err = ConfigFromViper(viperFrom(t, base+"    candidates:\n      - {address: a}\n"))
	require.ErrorContains(t, err, "needs an address and an mspID")
	_, err = ConfigFromViper(viperFrom(t, base+"    candidates:\n      - {address: a, mspID: m}\n      - {address: a, mspID: n}\n"))
	require.ErrorContains(t, err, "lists a twice")
	c, err = ConfigFromViper(viperFrom(t, base+"    leaseDuration: 2s\n    candidates:\n      - {address: a, mspID: m}\n"))
	require.NoError(t, err)
	require.Equal(t, 2*time.Second, c.LeaseDuration)
}

type stubPeerResources struct {
	deserializers stubDeserializers
	ledgers       stubLedgers
	enabled       bool
}

func (s *stubPeerResources) IdentityDeserializer(channelID string) (msp.IdentityDeserializer, error) {
	return s.deserializers.IdentityDeserializer(channelID)
}

func (s *stubPeerResources) SpeculativeReadsEnabled(string) bool { return s.enabled }

func (s *stubPeerResources) Ledger(channel string) (BlockLedger, error) {
	return s.ledgers.Ledger(channel)
}

func TestStartSequencerAndReplica(t *testing.T) {
	sha := func(b []byte) ([]byte, error) { h := sha256.Sum256(b); return h[:], nil }
	deserializer := &endorserfake.IdentityDeserializer{}
	deserializer.DeserializeIdentityReturns(&endorserfake.Identity{}, nil)
	resources := &stubPeerResources{deserializers: stubDeserializers{d: deserializer}, enabled: true}
	acl := &stubACL{}
	shards := map[string][]string{testChannel: {testShard}}
	ctx := t.Context()

	// the sequencing peer
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server, err := comm.NewGRPCServerFromListener(lis, comm.ServerConfig{})
	require.NoError(t, err)
	seqNode, err := Start(ctx, Config{Enabled: true, Sequencer: true, Shards: shards, RetryDelay: 10 * time.Millisecond}, server.Server(), acl, resources, fakeSigner{}, comm.SecureOptions{}, sha)
	require.NoError(t, err)
	go func() { _ = server.Start() }()
	defer server.Stop()

	// another peer
	replicaNode, err := Start(ctx, Config{
		Enabled: true, Shards: shards, SequencerAddress: lis.Addr().String(),
		RetryDelay: 10 * time.Millisecond, DialTimeout: time.Second,
	}, grpc.NewServer(), acl, resources, fakeSigner{}, comm.SecureOptions{}, sha)
	require.NoError(t, err)
	seqSpeculation, replicaSpeculation := seqNode.Speculation, replicaNode.Speculation
	require.True(t, replicaSpeculation.Enabled(testChannel))
	require.NotNil(t, replicaSpeculation.HashFunc)
	require.True(t, replicaNode.Gateway.IsShard(testChannel, testShard))
	require.False(t, replicaNode.Gateway.IsShard(testChannel, "other"))

	// reserve through the registered service
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	client := shardlogpb.NewShardLogClient(conn)
	_, spBytes := signedProposal(t, testChannel, testShard, "alice")
	cur, err := client.CurrentIndex(ctx, &shardlogpb.CurrentIndexRequest{Channel: testChannel, Shard: testShard, SignedProposal: spBytes})
	require.NoError(t, err)
	f := &sequencerFixture{}
	req, txID := f.reserveRequest(t, cur.GetPosition(), "alice", withdraw)
	r, err := client.Reserve(ctx, req)
	require.NoError(t, err)

	for name, views := range map[string]func() error{
		"sequencer": func() error {
			v, err := seqSpeculation.Views.ViewAt(ctx, testChannel, testShard, r.GetPosition().GetEpoch(), 1)
			if err == nil {
				requireView(t, v, "acctA", "90", txID)
			}
			return err
		},
		"replica": func() error {
			waitCtx, waitCancel := context.WithTimeout(ctx, 5*time.Second)
			defer waitCancel()
			v, err := replicaSpeculation.Views.ViewAt(waitCtx, testChannel, testShard, r.GetPosition().GetEpoch(), 1)
			if err == nil {
				requireView(t, v, "acctA", "90", txID)
			}
			return err
		},
	} {
		require.NoError(t, views(), name)
	}
}

func TestStartRequiresSequencerRootCertWithTLS(t *testing.T) {
	_, err := Start(context.Background(), Config{
		Enabled: true, Shards: map[string][]string{testChannel: {testShard}}, SequencerAddress: "127.0.0.1:1",
	}, grpc.NewServer(), &stubACL{}, &stubPeerResources{}, fakeSigner{}, comm.SecureOptions{UseTLS: true}, nil)
	require.ErrorContains(t, err, "tlsRootCertFile is required")
}

// TestStartWithCandidates runs the shard log of three candidate peers over gRPC:
// they elect a leader, a non-leader's gateway reserves through it at the position
// of its own replica, every replica serves the reservation, and when the leader
// stops another candidate takes over in a new epoch that the replicas learn at once.
func TestStartWithCandidates(t *testing.T) {
	sha := func(b []byte) ([]byte, error) { h := sha256.Sum256(b); return h[:], nil }
	identity := &endorserfake.Identity{}
	identity.GetMSPIdentifierReturns("Org1MSP")
	deserializer := &endorserfake.IdentityDeserializer{}
	deserializer.DeserializeIdentityReturns(identity, nil)
	resources := &stubPeerResources{deserializers: stubDeserializers{d: deserializer}, enabled: true}
	shards := map[string][]string{testChannel: {testShard}}
	lease := 500 * time.Millisecond

	const n = 3
	var listeners [n]net.Listener
	var candidates []CandidateConfig
	for i := range n {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		listeners[i] = lis
		candidates = append(candidates, CandidateConfig{Address: lis.Addr().String(), MSPID: "Org1MSP"})
	}
	var nodes [n]*Node
	var servers [n]*comm.GRPCServer
	var cancels [n]context.CancelFunc
	for i := range n {
		server, err := comm.NewGRPCServerFromListener(listeners[i], comm.ServerConfig{})
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		node, err := Start(ctx, Config{
			Enabled: true, Shards: shards, Candidates: candidates, SelfAddress: candidates[i].Address,
			LeaseDuration: lease, RetryDelay: 20 * time.Millisecond, DialTimeout: time.Second,
		}, server.Server(), &stubACL{}, resources, fakeSigner{}, comm.SecureOptions{}, sha)
		require.NoError(t, err)
		go func() { _ = server.Start() }()
		nodes[i], servers[i], cancels[i] = node, server, cancel
		t.Cleanup(server.Stop)
	}
	key := shardKey{testChannel, testShard}
	leader := func() int {
		found := -1
		for i, node := range nodes {
			if node.sequencer.serving(key) != nil {
				if found >= 0 {
					return -2 // two at once: never expected
				}
				found = i
			}
		}
		return found
	}
	require.Eventually(t, func() bool { return leader() >= 0 }, 5*lease, 10*time.Millisecond, "a leader is elected")
	first := leader()
	follower := (first + 1) % n

	// a follower's gateway reserves through the leader, at its own replica's position
	reserve := func(via int, creator string) (uint64, uint64, string) {
		var epoch, index uint64
		var txID string
		require.Eventually(t, func() bool {
			e, i, err := nodes[via].Gateway.CurrentPosition(t.Context(), testChannel, testShard, nil)
			if err != nil {
				return false
			}
			f := &sequencerFixture{}
			req, id := f.reserveRequest(t, pos(e, i), creator, withdraw)
			if err := nodes[via].Gateway.Reserve(t.Context(), testChannel, testShard, e, i, req.GetSignedProposal(), req.GetProposalResponse()); err != nil {
				t.Logf("reserve through candidate %d at (%d, %d): %v", via, e, i, err)
				return false
			}
			epoch, txID = e, id
			index = i + 1
			return true
		}, 5*lease, 50*time.Millisecond)
		return epoch, index, txID
	}
	// the follower's replica may still be in epoch 0, before any entry: index 0 is
	// the committed state of every epoch, so the reservation is admitted
	_, index, txID := reserve(follower, "alice")
	epoch := nodes[first].sequencer.serving(key).epoch
	for i, node := range nodes {
		waitCtx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		v, err := node.Speculation.Views.ViewAt(waitCtx, testChannel, testShard, epoch, index)
		cancel()
		require.NoError(t, err, "candidate %d", i)
		requireView(t, v, "acctA", "90", txID)
	}

	// the leader stops: another candidate takes over in a new epoch
	cancels[first]()
	servers[first].Stop()
	servers[first] = nil
	stopped := time.Now()
	require.Eventually(t, func() bool { l := leader(); require.NotEqual(t, -2, l, "two leaders"); return l >= 0 && l != first }, 3*lease, 10*time.Millisecond, "a new leader")
	t.Logf("new leader after %s (lease %s)", time.Since(stopped), lease)
	second := leader()
	newEpoch := nodes[second].sequencer.serving(key).epoch
	require.NotEqual(t, epoch, newEpoch)

	// the surviving replicas learn the new epoch from its empty log, so a gateway
	// can reserve at its replica's position again
	for i := range n {
		if i == first {
			continue
		}
		require.Eventually(t, func() bool {
			rs := nodes[i].Gateway.replica.shard(testChannel, testShard, false)
			e, _ := rs.position()
			return e == newEpoch
		}, 3*lease, 10*time.Millisecond, "candidate %d's replica learns the new epoch", i)
	}
	survivor := second
	for i := range n {
		if i != first && i != second {
			survivor = i
		}
	}
	e2, index2, txID2 := reserve(survivor, "bob")
	require.Equal(t, newEpoch, e2)
	waitCtx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	v, err := nodes[second].Speculation.Views.ViewAt(waitCtx, testChannel, testShard, newEpoch, index2)
	require.NoError(t, err)
	requireView(t, v, "acctA", "90", txID2)
}
