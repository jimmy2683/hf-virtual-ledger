/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"context"
	"crypto/sha256"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	endorserfake "github.com/hyperledger/fabric/core/endorser/fake"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/hyperledger/fabric/internal/pkg/comm"
	"github.com/hyperledger/fabric/msp"
	"github.com/hyperledger/fabric/protoutil"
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
		Keepalive:                comm.DefaultKeepaliveOptions,
		ParentWaitTimeout:        5 * time.Second,
		BroadcastTimeout:         30 * time.Second,
		ReservationTTL:           10 * time.Second,
		CommitTimeout:            time.Minute,
		ViewRetention:            2 * time.Minute,
		MaxLiveReservations:      10000,
		MaxReservationBytes:      1 << 20,
		MaxReservationKeys:       10000,
		MaxRetainedBytes:         256 << 20,
		BFTParentOrdering:        ParentOrderingAcknowledged,

		MaxConcurrentRequests:       512,
		MaxSubscriptions:            1024,
		MaxSubscriptionsPerIdentity: 64,
		ReserveConflictRetries:      DefaultReserveConflictRetries,
	}, c)

	// the gateway's re-endorsements after a reservation conflict: 0 is a setting
	// (every conflict goes back to the client), not a request for the default
	c, err = ConfigFromViper(viperFrom(t, "peer:\n  shardLog:\n    enabled: true\n    shards:\n      ch: [cc]\n    sequencer:\n      enabled: true\n    reserveConflictRetries: 0\n"))
	require.NoError(t, err)
	require.Equal(t, 0, c.ReserveConflictRetries)
	c, err = ConfigFromViper(viperFrom(t, "peer:\n  shardLog:\n    enabled: true\n    shards:\n      ch: [cc]\n    sequencer:\n      enabled: true\n    reserveConflictRetries: 5\n"))
	require.NoError(t, err)
	require.Equal(t, 5, c.ReserveConflictRetries)

	// connections to other peers' shard log services use the peer's client
	// keepalive: unset, gRPC would ping every 10 s and peer servers, which by
	// default refuse pings more often than once a minute, would close the stream
	c, err = ConfigFromViper(viperFrom(t, "peer:\n  keepalive:\n    client:\n      interval: 90s\n      timeout: 15s\n  shardLog:\n    enabled: true\n    shards:\n      ch: [cc]\n    sequencer:\n      enabled: true\n"))
	require.NoError(t, err)
	require.Equal(t, 90*time.Second, c.Keepalive.ClientInterval)
	require.Equal(t, 15*time.Second, c.Keepalive.ClientTimeout)
	require.GreaterOrEqual(t, comm.DefaultKeepaliveOptions.ClientInterval, comm.DefaultKeepaliveOptions.ServerMinInterval,
		"the default client interval respects the default server minimum")

	// the bounds on reservations (VL-04) are read from the configuration
	c, err = ConfigFromViper(viperFrom(t, "peer:\n  shardLog:\n    enabled: true\n    shards:\n      ch: [cc]\n    sequencer:\n      enabled: true\n    maxReservationBytes: 4096\n    maxReservationKeys: 64\n    maxRetainedBytes: 1073741824\n"))
	require.NoError(t, err)
	require.Equal(t, 4096, c.MaxReservationBytes)
	require.Equal(t, 64, c.MaxReservationKeys)
	require.Equal(t, int64(1<<30), c.MaxRetainedBytes)

	// the sample peer configuration leaves the shard log off
	sample := viper.New()
	sample.SetConfigFile("../../../sampleconfig/core.yaml")
	require.NoError(t, sample.ReadInConfig())
	c, err = ConfigFromViper(sample)
	require.NoError(t, err)
	require.False(t, c.Enabled)
	require.Equal(t, DefaultReserveConflictRetries, c.ReserveConflictRetries)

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
	deserializers *stubDeserializers
	ledgers       stubLedgers
	enabled       bool
}

func (s *stubPeerResources) IdentityDeserializer(channelID string) (msp.IdentityDeserializer, error) {
	return s.deserializers.IdentityDeserializer(channelID)
}

func (s *stubPeerResources) CheckEndorsementPolicy(channel, chaincode string, signatureSet []*protoutil.SignedData) error {
	return s.deserializers.CheckEndorsementPolicy(channel, chaincode, signatureSet)
}

func (s *stubPeerResources) SpeculativeReadsEnabled(string) bool { return s.enabled }

func (s *stubPeerResources) Ledger(channel string) (BlockLedger, error) {
	return s.ledgers.Ledger(channel)
}

func TestStartSequencerAndReplica(t *testing.T) {
	sha := func(b []byte) ([]byte, error) { h := sha256.Sum256(b); return h[:], nil }
	deserializer := &endorserfake.IdentityDeserializer{}
	deserializer.DeserializeIdentityReturns(&endorserfake.Identity{}, nil)
	resources := &stubPeerResources{deserializers: &stubDeserializers{d: deserializer}, enabled: true}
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
	resources := &stubPeerResources{deserializers: &stubDeserializers{d: deserializer}, enabled: true}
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
			if err := nodes[via].Gateway.Reserve(t.Context(), testChannel, testShard, e, i, req.GetSignedProposal(), req.GetProposalResponse(), req.GetEndorsements()); err != nil {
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

// TestConfigRejectsInvalidValues is the regression test of issue VL-06: values
// were defaulted only when zero, so a negative one passed through and silently
// disabled a bound or made a loop spin
func TestConfigRejectsInvalidValues(t *testing.T) {
	base := "peer:\n  shardLog:\n    enabled: true\n    shards:\n      ch: [cc]\n    sequencer:\n      enabled: true\n"
	for _, tc := range []struct{ setting, errContains string }{
		{"waitTimeout: -1s", "peer.shardLog.waitTimeout must be positive, not -1s"},
		{"retryDelay: -1ms", "peer.shardLog.retryDelay must be positive"},
		{"dialTimeout: -5s", "peer.shardLog.dialTimeout must be positive"},
		{"parentWaitTimeout: -5s", "peer.shardLog.parentWaitTimeout must be positive"},
		{"broadcastTimeout: -1s", "peer.shardLog.broadcastTimeout must be positive"},
		{"reservationTTL: -10s", "peer.shardLog.reservationTTL must be positive"},
		{"commitTimeout: -1m", "peer.shardLog.commitTimeout must be positive"},
		{"viewRetention: -2m", "peer.shardLog.viewRetention must be positive"},
		{"reservationBurst: -1", "peer.shardLog.reservationBurst must be positive, not -1"},
		{"maxLiveReservations: -1", "peer.shardLog.maxLiveReservations must be positive"},
		{"maxReservationBytes: -1", "peer.shardLog.maxReservationBytes must be positive"},
		{"maxReservationKeys: -1", "peer.shardLog.maxReservationKeys must be positive"},
		{"maxRetainedBytes: -1", "peer.shardLog.maxRetainedBytes must be positive"},
		{"reserveConflictRetries: -1", "peer.shardLog.reserveConflictRetries must not be negative, not -1"},
		{"reservationsPerSecond: -50", "peer.shardLog.reservationsPerSecond must be a positive number, not -50"},
		{"reservationsPerSecond: .inf", "peer.shardLog.reservationsPerSecond must be a positive number"},
		{"maxReservationBytes: 4096\n    maxRetainedBytes: 1024", "maxRetainedBytes (1024) is below maxReservationBytes (4096)"},
	} {
		t.Run(tc.setting, func(t *testing.T) {
			_, err := ConfigFromViper(viperFrom(t, base+"    "+tc.setting+"\n"))
			require.ErrorContains(t, err, tc.errContains)
		})
	}

	t.Run("lease duration of candidates", func(t *testing.T) {
		_, err := ConfigFromViper(viperFrom(t, "peer:\n  shardLog:\n    enabled: true\n    shards:\n      ch: [cc]\n    leaseDuration: -5s\n    candidates:\n    - address: a:1\n      mspID: Org1MSP\n"))
		require.ErrorContains(t, err, "peer.shardLog.leaseDuration must be positive")
	})

	t.Run("a disabled shard log is not validated", func(t *testing.T) {
		_, err := ConfigFromViper(viperFrom(t, "peer:\n  shardLog:\n    enabled: false\n    waitTimeout: -1s\n"))
		require.NoError(t, err)
	})

	t.Run("the sequencer refuses negative values", func(t *testing.T) {
		for _, conf := range []SequencerConfig{
			{ReservationTTL: -time.Second},
			{MaxLiveReservations: -1},
			{MaxRetainedBytes: -1},
			{ReservationsPerSecond: -1},
			{ViewRetention: -time.Minute},
		} {
			_, err := NewSequencer(conf, nopACL{}, soakDeserializers{})
			require.ErrorContains(t, err, "must not be negative", "%+v", conf)
		}
	})

	t.Run("the election refuses a negative clock skew", func(t *testing.T) {
		seq, err := NewSequencer(SequencerConfig{Leased: true}, nopACL{}, soakDeserializers{})
		require.NoError(t, err)
		_, err = NewElection(ElectionConfig{Candidates: testCandidates(3), MaxClockSkew: -time.Second}, seq, nil, testIdentities{})
		require.ErrorContains(t, err, "negative")
	})
}

// TestStartServesViewsAtOnce is the regression test of issue VL-14: Start launched
// each shard's replication in a goroutine that registered the shard itself, so an
// endorsement arriving before that goroutine ran was refused as "not replicated
// by this peer" (seen under load in TestReplicateFromLocalSource)
func TestStartServesViewsAtOnce(t *testing.T) {
	sha := func(b []byte) ([]byte, error) { h := sha256.Sum256(b); return h[:], nil }
	deserializer := &endorserfake.IdentityDeserializer{}
	deserializer.DeserializeIdentityReturns(&endorserfake.Identity{}, nil)
	resources := &stubPeerResources{deserializers: &stubDeserializers{d: deserializer}, enabled: true}
	for range 50 {
		ctx, cancel := context.WithCancel(t.Context())
		node, err := Start(ctx, Config{Enabled: true, Sequencer: true, Shards: map[string][]string{testChannel: {testShard}}, RetryDelay: time.Hour},
			grpc.NewServer(), &stubACL{}, resources, fakeSigner{}, comm.SecureOptions{}, sha)
		require.NoError(t, err)
		// at once, before any replication goroutine may have run: index 0 is the
		// committed state of every epoch, served without waiting
		v, err := node.Speculation.Views.ViewAt(ctx, testChannel, testShard, 0, 0)
		require.NoError(t, err)
		v.Release()
		cancel()
	}
}

// peerViper returns a viper set up as the peer binary sets up its own
// (cmd/peer/main.go): CORE_-prefixed environment variables override the file
func peerViper(t *testing.T) *viper.Viper {
	v := viper.New()
	v.SetEnvPrefix("core")
	v.AllowEmptyEnv(true)
	v.AutomaticEnv()
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.SetConfigFile("../../../sampleconfig/core.yaml")
	require.NoError(t, v.ReadInConfig())
	return v
}

// TestEnvironmentSwitchesTheFeature checks the node-level switch: the Virtual
// Ledger runs on a peer only when CORE_PEER_SHARDLOG_ENABLED (or core.yaml) turns
// it on; otherwise the peer starts none of it and runs stock Fabric
func TestEnvironmentSwitchesTheFeature(t *testing.T) {
	t.Run("off by default", func(t *testing.T) {
		c, err := ConfigFromViper(peerViper(t))
		require.NoError(t, err)
		require.False(t, c.Enabled)
	})
	t.Run("on from the environment alone", func(t *testing.T) {
		t.Setenv("CORE_PEER_SHARDLOG_ENABLED", "true")
		t.Setenv("CORE_PEER_SHARDLOG_SHARDS", "mychannel=bank, token; other=cc")
		t.Setenv("CORE_PEER_SHARDLOG_SEQUENCER_ENABLED", "true")
		t.Setenv("CORE_PEER_SHARDLOG_MAXRETAINEDBYTES", "1073741824")
		c, err := ConfigFromViper(peerViper(t))
		require.NoError(t, err)
		require.True(t, c.Enabled)
		require.True(t, c.Sequencer)
		require.Equal(t, map[string][]string{"mychannel": {"bank", "token"}, "other": {"cc"}}, c.Shards)
		require.Equal(t, int64(1<<30), c.MaxRetainedBytes)
	})
	t.Run("the environment turns off what the file turns on", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "core.yaml")
		require.NoError(t, os.WriteFile(file, []byte("peer:\n  shardLog:\n    enabled: true\n    shards:\n      mychannel: [bank]\n    sequencer:\n      enabled: true\n"), 0o600))
		load := func() Config {
			v := viper.New()
			v.SetEnvPrefix("core")
			v.AllowEmptyEnv(true)
			v.AutomaticEnv()
			v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
			v.SetConfigFile(file)
			require.NoError(t, v.ReadInConfig())
			c, err := ConfigFromViper(v)
			require.NoError(t, err)
			return c
		}
		require.True(t, load().Enabled, "the file turns it on")
		t.Setenv("CORE_PEER_SHARDLOG_ENABLED", "false")
		require.False(t, load().Enabled, "the environment turns it off")
	})
	t.Run("a malformed shard list is refused", func(t *testing.T) {
		t.Setenv("CORE_PEER_SHARDLOG_ENABLED", "true")
		t.Setenv("CORE_PEER_SHARDLOG_SEQUENCER_ENABLED", "true")
		for _, spec := range []string{"mychannel", "=bank", "mychannel="} {
			t.Setenv("CORE_PEER_SHARDLOG_SHARDS", spec)
			_, err := ConfigFromViper(peerViper(t))
			require.Error(t, err, spec)
		}
	})
}

func TestConfigRaft(t *testing.T) {
	yaml := `
peer:
  address: p1:7051
  fileSystemPath: /var/hyperledger/production
  shardLog:
    enabled: true
    shards:
      ch: [cc]
    candidates:
      - {address: p0:7051, mspID: Org1MSP}
      - {address: p1:7051, mspID: Org1MSP}
      - {address: p2:7051, mspID: Org2MSP}
    raft:
      enabled: true
      tickInterval: 50ms
      electionTicks: 20
`
	c, err := ConfigFromViper(viperFrom(t, yaml))
	require.NoError(t, err)
	require.True(t, c.Raft.Enabled)
	require.Equal(t, "/var/hyperledger/production/shardlog-raft", c.Raft.DataDir)

	// a relative path is relative to the configuration file, as the peer's other paths are
	dir := t.TempDir()
	cfg := filepath.Join(dir, "core.yaml")
	require.NoError(t, os.WriteFile(cfg, []byte(strings.Replace(yaml, "/var/hyperledger/production", "filesystem", 1)), 0o600))
	fromFile := viper.New()
	fromFile.SetConfigFile(cfg)
	require.NoError(t, fromFile.ReadInConfig())
	c2, err := ConfigFromViper(fromFile)
	require.NoError(t, err)
	require.Equal(t, filepath.Join(dir, "filesystem", "shardlog-raft"), c2.Raft.DataDir)
	require.Equal(t, 50*time.Millisecond, c.Raft.TickInterval)
	require.Equal(t, 20, c.Raft.ElectionTicks)
	d := c.Raft.withDefaults()
	require.Equal(t, 1, d.HeartbeatTicks)
	require.Equal(t, uint64(10000), d.SnapshotEntries)

	_, err = ConfigFromViper(viperFrom(t, yaml+"      heartbeatTicks: 20\n"))
	require.ErrorContains(t, err, "electionTicks (20) must exceed heartbeatTicks (20)")

	// without candidates, raft has nothing to replicate among
	_, err = ConfigFromViper(viperFrom(t, "peer:\n  shardLog:\n    enabled: true\n    shards:\n      ch: [cc]\n    sequencer:\n      enabled: true\n    raft:\n      enabled: true\n"))
	require.ErrorContains(t, err, "needs peer.shardLog.candidates")
}
