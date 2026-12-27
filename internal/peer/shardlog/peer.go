/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/hyperledger/fabric-lib-go/common/metrics"
	"github.com/hyperledger/fabric/core/endorser"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/hyperledger/fabric/internal/pkg/comm"
	"github.com/pkg/errors"
	"github.com/spf13/viper"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
)

// Config is the peer.shardLog section of the peer configuration
type Config struct {
	// Enabled turns the shard log, and speculative endorsement, on
	Enabled bool
	// MetricsProvider, if set, receives the shard log's metrics (set by the peer,
	// not read from core.yaml)
	MetricsProvider metrics.Provider
	// Shards lists, per channel, the shards (chaincode names) to sequence or replicate
	Shards map[string][]string
	// Sequencer is true on the one peer that sequences the shards
	Sequencer bool
	// SequencerAddress and SequencerTLSRootCertFile locate the sequencer, for the
	// other peers
	SequencerAddress         string
	SequencerTLSRootCertFile string
	// Candidates lists the peers that elect a leader for each shard among
	// themselves, in the same order on every peer. It replaces Sequencer and
	// SequencerAddress: a candidate sequences the shards whose lease it holds.
	Candidates []CandidateConfig
	// SelfAddress is this peer's address (peer.address); the candidate with this
	// address is this peer
	SelfAddress string
	// LeaseDuration is the length of a shard lease; a failed leader is replaced
	// after about this long
	LeaseDuration time.Duration
	// ReservationsPerSecond and ReservationBurst limit each creator identity
	ReservationsPerSecond float64
	ReservationBurst      int
	// WaitTimeout bounds how long an endorser waits for a requested log index
	WaitTimeout time.Duration
	// RetryDelay is the pause before a replica resubscribes after an error
	RetryDelay time.Duration
	// DialTimeout bounds the connection to the sequencer
	DialTimeout time.Duration
	// Keepalive is the client keepalive of connections to other peers' shard log
	// services: the peer's own (peer.keepalive.client.*), so that idle log streams
	// ping no more often than peer servers allow (peer.keepalive.minInterval)
	Keepalive comm.KeepaliveOptions
	// ParentWaitTimeout bounds how long the sequencer holds a confirmed transaction
	// for its parents to be submitted
	ParentWaitTimeout time.Duration
	// BroadcastTimeout bounds one broadcast of a confirmed transaction
	BroadcastTimeout time.Duration
	// ReservationTTL is how long a reservation may stay unconfirmed
	ReservationTTL time.Duration
	// CommitTimeout is how long a submitted transaction may stay without an outcome
	CommitTimeout time.Duration
	// ViewRetention is how long a log position stays usable
	ViewRetention time.Duration
	// MaxLiveReservations bounds the unresolved reservations of a shard
	MaxLiveReservations int
	// MaxReservationBytes and MaxReservationKeys bound one reservation;
	// MaxRetainedBytes bounds what a shard log retains
	MaxReservationBytes int
	MaxReservationKeys  int
	MaxRetainedBytes    int64
	// BFTParentOrdering is how long a confirmed transaction waits for its parents
	// on a BFT channel: ParentOrderingAcknowledged or ParentOrderingCommitted
	BFTParentOrdering string
	// MaxConcurrentRequests bounds the requests the sequencer verifies at once;
	// MaxSubscriptions and MaxSubscriptionsPerIdentity bound its log streams
	MaxConcurrentRequests       int
	MaxSubscriptions            int
	MaxSubscriptionsPerIdentity int
	// ReserveConflictRetries is how many times the gateway endorses a transaction
	// again after a reservation conflict before it returns the conflict to the
	// client; 0 returns every conflict at once
	ReserveConflictRetries int
	// Raft, when enabled, makes the candidates replicate each shard's log with Raft
	// instead of electing a leader with leases (peer.shardLog.raft)
	Raft RaftPeerConfig
}

// RaftPeerConfig is the peer.shardLog.raft section
type RaftPeerConfig struct {
	Enabled bool
	RaftConfig
}

// DefaultReserveConflictRetries is peer.shardLog.reserveConflictRetries when it is
// not set; it equals the gateway's own default (gateway.DefaultReserveConflictRetries)
const DefaultReserveConflictRetries = 2

// CandidateConfig is one entry of peer.shardLog.candidates
type CandidateConfig struct {
	Address         string `mapstructure:"address"`
	MSPID           string `mapstructure:"mspID"`
	TLSRootCertFile string `mapstructure:"tlsRootCertFile"`
	// SignCertFile is the candidate's signing (enrollment) certificate, PEM. When
	// set, only that peer may speak as this candidate in the lease protocol.
	SignCertFile string `mapstructure:"signCertFile"`
}

// loadSignCert returns the DER of the first certificate in a PEM file
func loadSignCert(file, key string) ([]byte, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, errors.Wrapf(err, "reading %s", key)
	}
	block, _ := pem.Decode(data)
	if block == nil || block.Type != "CERTIFICATE" {
		return nil, errors.Errorf("%s holds no PEM certificate", key)
	}
	if _, err := x509.ParseCertificate(block.Bytes); err != nil {
		return nil, errors.Wrapf(err, "%s", key)
	}
	return block.Bytes, nil
}

// ConfigFromViper reads the peer.shardLog section
func ConfigFromViper(v *viper.Viper) (Config, error) {
	c := Config{
		Enabled:                  v.GetBool("peer.shardLog.enabled"),
		Shards:                   v.GetStringMapStringSlice("peer.shardLog.shards"),
		Sequencer:                v.GetBool("peer.shardLog.sequencer.enabled"),
		SequencerAddress:         v.GetString("peer.shardLog.sequencer.address"),
		SequencerTLSRootCertFile: v.GetString("peer.shardLog.sequencer.tlsRootCertFile"),
		ReservationsPerSecond:    v.GetFloat64("peer.shardLog.reservationsPerSecond"),
		ReservationBurst:         v.GetInt("peer.shardLog.reservationBurst"),
		WaitTimeout:              v.GetDuration("peer.shardLog.waitTimeout"),
		RetryDelay:               v.GetDuration("peer.shardLog.retryDelay"),
		DialTimeout:              v.GetDuration("peer.shardLog.dialTimeout"),
		Keepalive:                comm.DefaultKeepaliveOptions,
		ParentWaitTimeout:        v.GetDuration("peer.shardLog.parentWaitTimeout"),
		BroadcastTimeout:         v.GetDuration("peer.shardLog.broadcastTimeout"),
		ReservationTTL:           v.GetDuration("peer.shardLog.reservationTTL"),
		CommitTimeout:            v.GetDuration("peer.shardLog.commitTimeout"),
		ViewRetention:            v.GetDuration("peer.shardLog.viewRetention"),
		MaxLiveReservations:      v.GetInt("peer.shardLog.maxLiveReservations"),
		MaxReservationBytes:      v.GetInt("peer.shardLog.maxReservationBytes"),
		MaxReservationKeys:       v.GetInt("peer.shardLog.maxReservationKeys"),
		MaxRetainedBytes:         v.GetInt64("peer.shardLog.maxRetainedBytes"),
		BFTParentOrdering:        v.GetString("peer.shardLog.bftParentOrdering"),

		MaxConcurrentRequests:       v.GetInt("peer.shardLog.maxConcurrentRequests"),
		MaxSubscriptions:            v.GetInt("peer.shardLog.maxSubscriptions"),
		MaxSubscriptionsPerIdentity: v.GetInt("peer.shardLog.maxSubscriptionsPerIdentity"),
	}
	if v.IsSet("peer.keepalive.client.interval") {
		c.Keepalive.ClientInterval = v.GetDuration("peer.keepalive.client.interval")
	}
	if v.IsSet("peer.keepalive.client.timeout") {
		c.Keepalive.ClientTimeout = v.GetDuration("peer.keepalive.client.timeout")
	}
	// 0 is a setting here (no re-endorsement), so an unset key, not a zero, takes
	// the default
	c.ReserveConflictRetries = DefaultReserveConflictRetries
	if v.IsSet("peer.shardLog.reserveConflictRetries") {
		c.ReserveConflictRetries = v.GetInt("peer.shardLog.reserveConflictRetries")
	}
	if !c.Enabled {
		return c, nil
	}
	if len(c.Shards) == 0 {
		// from the environment (CORE_PEER_SHARDLOG_SHARDS) a map arrives as a
		// string: "channel=cc1,cc2;channel2=cc3"
		shards, err := parseShards(v.GetString("peer.shardLog.shards"))
		if err != nil {
			return c, err
		}
		c.Shards = shards
	}
	if len(c.Shards) == 0 {
		return c, errors.New("peer.shardLog.shards must list at least one shard")
	}
	if err := v.UnmarshalKey("peer.shardLog.candidates", &c.Candidates); err != nil {
		return c, errors.Wrap(err, "malformed peer.shardLog.candidates")
	}
	if len(c.Candidates) > 0 {
		if c.Sequencer || c.SequencerAddress != "" {
			return c, errors.New("peer.shardLog.candidates replaces peer.shardLog.sequencer; configure one or the other")
		}
		seen := map[string]bool{}
		for i, cand := range c.Candidates {
			if cand.Address == "" || cand.MSPID == "" {
				return c, errors.Errorf("peer.shardLog.candidates[%d] needs an address and an mspID", i)
			}
			if seen[cand.Address] {
				return c, errors.Errorf("peer.shardLog.candidates lists %s twice", cand.Address)
			}
			seen[cand.Address] = true
		}
		c.SelfAddress = v.GetString("peer.address")
		c.Raft = RaftPeerConfig{
			Enabled: v.GetBool("peer.shardLog.raft.enabled"),
			RaftConfig: RaftConfig{
				DataDir:         configPath(v, "peer.shardLog.raft.dataDir"),
				TickInterval:    v.GetDuration("peer.shardLog.raft.tickInterval"),
				ElectionTicks:   v.GetInt("peer.shardLog.raft.electionTicks"),
				HeartbeatTicks:  v.GetInt("peer.shardLog.raft.heartbeatTicks"),
				SnapshotEntries: uint64(v.GetInt64("peer.shardLog.raft.snapshotEntries")),
			},
		}
		if c.Raft.Enabled && c.Raft.DataDir == "" {
			c.Raft.DataDir = filepath.Join(configPath(v, "peer.fileSystemPath"), "shardlog-raft")
		}
		if c.Raft.Enabled {
			if err := c.Raft.validate(); err != nil {
				return c, err
			}
		}
		c.LeaseDuration = v.GetDuration("peer.shardLog.leaseDuration")
		if c.LeaseDuration == 0 {
			c.LeaseDuration = 5 * time.Second
		}
	} else if v.GetBool("peer.shardLog.raft.enabled") {
		return c, errors.New("peer.shardLog.raft needs peer.shardLog.candidates: they are the members of each shard's raft group")
	} else if !c.Sequencer && c.SequencerAddress == "" {
		return c, errors.New("peer.shardLog.sequencer.address is required on peers that do not sequence")
	}
	if c.ReservationBurst == 0 {
		c.ReservationBurst = DefaultReservationBurst
	}
	if c.ReservationsPerSecond == 0 {
		c.ReservationsPerSecond = 50
	}
	if c.WaitTimeout == 0 {
		c.WaitTimeout = 2 * time.Second
	}
	if c.RetryDelay == 0 {
		c.RetryDelay = time.Second
	}
	if c.DialTimeout == 0 {
		c.DialTimeout = 10 * time.Second
	}
	if c.Keepalive.ClientInterval == 0 {
		c.Keepalive.ClientInterval = comm.DefaultKeepaliveOptions.ClientInterval
	}
	if c.Keepalive.ClientTimeout == 0 {
		c.Keepalive.ClientTimeout = comm.DefaultKeepaliveOptions.ClientTimeout
	}
	if c.ParentWaitTimeout == 0 {
		c.ParentWaitTimeout = 5 * time.Second
	}
	if c.BroadcastTimeout == 0 {
		c.BroadcastTimeout = 30 * time.Second
	}
	if c.ReservationTTL == 0 {
		c.ReservationTTL = 10 * time.Second
	}
	if c.CommitTimeout == 0 {
		c.CommitTimeout = 60 * time.Second
	}
	if c.ViewRetention == 0 {
		c.ViewRetention = 2 * time.Minute
	}
	if c.MaxLiveReservations == 0 {
		c.MaxLiveReservations = 10000
	}
	if c.MaxReservationBytes == 0 {
		c.MaxReservationBytes = 1 << 20
	}
	if c.MaxReservationKeys == 0 {
		c.MaxReservationKeys = 10000
	}
	if c.MaxRetainedBytes == 0 {
		c.MaxRetainedBytes = 256 << 20
	}
	if c.BFTParentOrdering == "" {
		c.BFTParentOrdering = ParentOrderingAcknowledged
	}
	if c.MaxConcurrentRequests == 0 {
		c.MaxConcurrentRequests = 512
	}
	if c.MaxSubscriptions == 0 {
		c.MaxSubscriptions = 1024
	}
	if c.MaxSubscriptionsPerIdentity == 0 {
		c.MaxSubscriptionsPerIdentity = 64
	}
	if err := c.validate(); err != nil {
		return c, err
	}
	return c, nil
}

// configPath reads a path the way the peer reads its others (core/config.GetPath):
// a relative path is relative to the directory of the configuration file, so that
// peers sharing a working directory do not share their data
func configPath(v *viper.Viper, key string) string {
	p := v.GetString(key)
	if p == "" || filepath.IsAbs(p) {
		return p
	}
	return filepath.Join(filepath.Dir(v.ConfigFileUsed()), p)
}

// parseShards reads the string form of peer.shardLog.shards:
// "channel=chaincode,chaincode;channel2=chaincode"
func parseShards(spec string) (map[string][]string, error) {
	shards := map[string][]string{}
	for _, entry := range strings.Split(spec, ";") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		channel, list, ok := strings.Cut(entry, "=")
		channel = strings.TrimSpace(channel)
		if !ok || channel == "" {
			return nil, errors.Errorf("peer.shardLog.shards: %q is not channel=chaincode,chaincode", entry)
		}
		for _, cc := range strings.Split(list, ",") {
			if cc = strings.TrimSpace(cc); cc != "" {
				shards[channel] = append(shards[channel], cc)
			}
		}
		if len(shards[channel]) == 0 {
			return nil, errors.Errorf("peer.shardLog.shards: channel %s lists no chaincode", channel)
		}
	}
	return shards, nil
}

// validate checks the values of an enabled configuration once defaults are
// applied: every duration, rate and bound must be positive, since a negative one
// would silently disable a limit or make a loop spin
func (c Config) validate() error {
	durations := []struct {
		key string
		d   time.Duration
	}{
		{"waitTimeout", c.WaitTimeout},
		{"retryDelay", c.RetryDelay},
		{"dialTimeout", c.DialTimeout},
		{"parentWaitTimeout", c.ParentWaitTimeout},
		{"broadcastTimeout", c.BroadcastTimeout},
		{"reservationTTL", c.ReservationTTL},
		{"commitTimeout", c.CommitTimeout},
		{"viewRetention", c.ViewRetention},
	}
	if len(c.Candidates) > 0 {
		durations = append(durations, struct {
			key string
			d   time.Duration
		}{"leaseDuration", c.LeaseDuration})
	}
	for _, d := range durations {
		if d.d <= 0 {
			return errors.Errorf("peer.shardLog.%s must be positive, not %s", d.key, d.d)
		}
	}
	counts := []struct {
		key string
		n   int64
	}{
		{"reservationBurst", int64(c.ReservationBurst)},
		{"maxLiveReservations", int64(c.MaxLiveReservations)},
		{"maxReservationBytes", int64(c.MaxReservationBytes)},
		{"maxReservationKeys", int64(c.MaxReservationKeys)},
		{"maxRetainedBytes", c.MaxRetainedBytes},
		{"maxConcurrentRequests", int64(c.MaxConcurrentRequests)},
		{"maxSubscriptions", int64(c.MaxSubscriptions)},
		{"maxSubscriptionsPerIdentity", int64(c.MaxSubscriptionsPerIdentity)},
	}
	for _, n := range counts {
		if n.n <= 0 {
			return errors.Errorf("peer.shardLog.%s must be positive, not %d", n.key, n.n)
		}
	}
	if !(c.ReservationsPerSecond > 0) || math.IsInf(c.ReservationsPerSecond, 0) {
		return errors.Errorf("peer.shardLog.reservationsPerSecond must be a positive number, not %v", c.ReservationsPerSecond)
	}
	if c.BFTParentOrdering != ParentOrderingAcknowledged && c.BFTParentOrdering != ParentOrderingCommitted {
		return errors.Errorf("peer.shardLog.bftParentOrdering must be %q or %q, not %q", ParentOrderingAcknowledged, ParentOrderingCommitted, c.BFTParentOrdering)
	}
	if c.ReserveConflictRetries < 0 {
		return errors.Errorf("peer.shardLog.reserveConflictRetries must not be negative, not %d", c.ReserveConflictRetries)
	}
	if c.MaxRetainedBytes < int64(c.MaxReservationBytes) {
		return errors.Errorf("peer.shardLog.maxRetainedBytes (%d) is below maxReservationBytes (%d): no reservation could be retained", c.MaxRetainedBytes, c.MaxReservationBytes)
	}
	return nil
}

// PeerResources is what the shard log needs from the peer
type PeerResources interface {
	VerifierResources
	Ledgers
	// SpeculativeReadsEnabled reports whether the channel has the capability
	SpeculativeReadsEnabled(channelID string) bool
}

// Node is a peer's part of the shard log
type Node struct {
	// Speculation is the endorser's speculation support, backed by the replicas
	Speculation *endorser.Speculation
	// Gateway gives the gateway access to the shard logs
	Gateway   *GatewayShardLog
	sequencer *Sequencer
}

// SetBroadcaster sets how the sequencer, if this peer runs it, submits confirmed
// transactions to the ordering service
func (n *Node) SetBroadcaster(b Broadcaster) {
	if n.sequencer != nil {
		n.sequencer.SetBroadcaster(b)
	}
}

// Start starts the shard log as configured: on the sequencing peer it registers the
// ShardLog service on server, and on every peer it replicates the configured shards.
func Start(
	ctx context.Context,
	conf Config,
	server *grpc.Server,
	acl ACLProvider,
	resources PeerResources,
	signer Signer,
	clientSecOpts comm.SecureOptions,
	hashFunc func([]byte) ([]byte, error),
) (*Node, error) {
	node := &Node{}
	var source Source
	var client logClient
	startSequencer := func(leased, raftMode bool) (*Sequencer, error) {
		seq, err := NewSequencer(SequencerConfig{
			Shards:                conf.Shards,
			ReservationsPerSecond: conf.ReservationsPerSecond,
			ReservationBurst:      conf.ReservationBurst,
			ParentWaitTimeout:     conf.ParentWaitTimeout,
			BroadcastTimeout:      conf.BroadcastTimeout,
			ReservationTTL:        conf.ReservationTTL,
			CommitTimeout:         conf.CommitTimeout,
			ViewRetention:         conf.ViewRetention,
			MaxLiveReservations:   conf.MaxLiveReservations,
			MaxReservationBytes:   conf.MaxReservationBytes,
			MaxReservationKeys:    conf.MaxReservationKeys,
			MaxRetainedBytes:      conf.MaxRetainedBytes,
			ParentOrdering:        conf.BFTParentOrdering,

			MaxConcurrentRequests:       conf.MaxConcurrentRequests,
			MaxSubscriptions:            conf.MaxSubscriptions,
			MaxSubscriptionsPerIdentity: conf.MaxSubscriptionsPerIdentity,
			Leased:                      leased,
			Raft:                        raftMode,
			Metrics:                     NewMetrics(conf.MetricsProvider),
		}, acl, resources)
		if err != nil {
			return nil, err
		}
		shardlogpb.RegisterShardLogServer(server, seq)
		go seq.Run(ctx, resources, conf.RetryDelay)
		node.sequencer = seq
		return seq, nil
	}
	switch {
	case len(conf.Candidates) > 0 && conf.Raft.Enabled:
		r, err := startRaft(ctx, conf, server, resources, signer, clientSecOpts, startSequencer)
		if err != nil {
			return nil, err
		}
		source, client = r, r
	case len(conf.Candidates) > 0:
		r, err := startElection(ctx, conf, server, resources, signer, clientSecOpts, startSequencer)
		if err != nil {
			return nil, err
		}
		source, client = r, r
	case conf.Sequencer:
		seq, err := startSequencer(false, false)
		if err != nil {
			return nil, err
		}
		source = &LocalSource{Sequencer: seq}
		client = seq
	default:
		conn, err := dialPeer(conf.SequencerAddress, conf.SequencerTLSRootCertFile, "peer.shardLog.sequencer.tlsRootCertFile", conf.DialTimeout, conf.Keepalive, clientSecOpts)
		if err != nil {
			return nil, err
		}
		remote := shardlogpb.NewShardLogClient(conn)
		source = &RemoteSource{Client: remote, Signer: signer}
		client = remoteLogClient{client: remote}
	}

	replica := NewReplica(resources)
	shardSet := map[shardKey]bool{}
	for channel, shards := range conf.Shards {
		for _, shard := range shards {
			shardSet[shardKey{channel, shard}] = true
			replica.Track(channel, shard) // before an endorser can ask for its views
			go replica.Replicate(ctx, source, channel, shard, conf.RetryDelay)
		}
	}
	node.Speculation = &endorser.Speculation{
		Views:       replica,
		Enabled:     resources.SpeculativeReadsEnabled,
		HashFunc:    hashFunc,
		WaitTimeout: conf.WaitTimeout,
		VerifyHint:  HintVerifier(resources),
	}
	node.Gateway = &GatewayShardLog{client: client, replica: replica, shards: shardSet, enabled: resources.SpeculativeReadsEnabled, signer: signer}
	return node, nil
}

// leaderLookupTimeout bounds one search for a shard's leader
const leaderLookupTimeout = 2 * time.Second

// startElection connects to the other candidates and, if this peer is one,
// starts its leased sequencer and its election. It returns the router through
// which the gateway and the replica reach each shard's leader.
func startElection(
	ctx context.Context,
	conf Config,
	server *grpc.Server,
	resources PeerResources,
	signer Signer,
	clientSecOpts comm.SecureOptions,
	startSequencer func(leased, raftMode bool) (*Sequencer, error),
) (*router, error) {
	n := len(conf.Candidates)
	candidates, self, err := loadCandidates(conf, signer)
	if err != nil {
		return nil, err
	}
	r := &router{
		candidates: candidates,
		logs:       make([]logClient, n),
		sources:    make([]Source, n),
		leases:     make([]shardlogpb.ShardLeaseClient, n),
		timeout:    leaderLookupTimeout,
		leaders:    make(map[shardKey]uint32),
	}
	remote := &RemoteLeases{Clients: make(map[uint32]shardlogpb.ShardLeaseClient), Signer: signer}
	for i, c := range conf.Candidates {
		if i == self {
			continue
		}
		conn, err := dialPeer(c.Address, c.TLSRootCertFile, fmt.Sprintf("peer.shardLog.candidates[%d].tlsRootCertFile", i), conf.DialTimeout, conf.Keepalive, clientSecOpts)
		if err != nil {
			return nil, err
		}
		logs := shardlogpb.NewShardLogClient(conn)
		r.logs[i] = remoteLogClient{client: logs}
		r.sources[i] = &RemoteSource{Client: logs, Signer: signer}
		r.leases[i] = shardlogpb.NewShardLeaseClient(conn)
		remote.Clients[uint32(i)] = r.leases[i]
	}
	if self < 0 {
		logger.Infow("This peer is not a shard leader candidate; it follows the elected leaders", "candidates", n)
		return r, nil
	}
	seq, err := startSequencer(true, false)
	if err != nil {
		return nil, err
	}
	election, err := NewElection(ElectionConfig{
		Candidates:    candidates,
		Self:          uint32(self),
		Shards:        conf.Shards,
		LeaseDuration: conf.LeaseDuration,
	}, seq, remote, resources)
	if err != nil {
		return nil, err
	}
	shardlogpb.RegisterShardLeaseServer(server, election)
	go election.Run(ctx)
	r.logs[self] = seq
	r.sources[self] = &LocalSource{Sequencer: seq}
	r.election = election
	logger.Infow("This peer is a shard leader candidate", "index", self, "candidates", n, "leaseDuration", conf.LeaseDuration)
	return r, nil
}

// loadCandidates returns the configured candidates, with their pinned signing
// certificates, and this peer's index among them (-1 if it is not one)
func loadCandidates(conf Config, signer Signer) ([]Candidate, int, error) {
	n := len(conf.Candidates)
	candidates := make([]Candidate, n)
	self := -1
	for i, c := range conf.Candidates {
		candidates[i] = Candidate{Address: c.Address, MSPID: c.MSPID}
		if c.Address == conf.SelfAddress {
			self = i
		}
		if c.SignCertFile == "" {
			logger.Warnw("Shard leader candidate is not pinned to a certificate: any peer of its organisation can speak as it in elections; set signCertFile",
				"candidate", c.Address, "mspID", c.MSPID)
			continue
		}
		cert, err := loadSignCert(c.SignCertFile, fmt.Sprintf("peer.shardLog.candidates[%d].signCertFile", i))
		if err != nil {
			return nil, 0, err
		}
		candidates[i].SignCert = cert
	}
	if self >= 0 && len(candidates[self].SignCert) > 0 {
		// lease and raft messages this peer sends must pass the other candidates' check
		id, err := signer.Serialize()
		if err != nil {
			return nil, 0, err
		}
		own, err := signerCert(id)
		if err != nil || !bytes.Equal(own, candidates[self].SignCert) {
			return nil, 0, errors.Errorf("peer.shardLog.candidates[%d].signCertFile is not this peer's signing certificate", self)
		}
	}
	return candidates, self, nil
}

// dialPeer connects to another peer's shard log services, with this peer's TLS
// certificate as the client certificate
func dialPeer(address, rootCertFile, rootCertKey string, dialTimeout time.Duration, keepalive comm.KeepaliveOptions, clientSecOpts comm.SecureOptions) (*grpc.ClientConn, error) {
	secOpts := comm.SecureOptions{
		Certificate:       clientSecOpts.Certificate,
		Key:               clientSecOpts.Key,
		RequireClientCert: clientSecOpts.UseTLS,
	}
	if rootCertFile != "" {
		rootCert, err := os.ReadFile(rootCertFile)
		if err != nil {
			return nil, errors.Wrapf(err, "reading %s", rootCertKey)
		}
		secOpts.UseTLS = true
		secOpts.ServerRootCAs = [][]byte{rootCert}
	} else if clientSecOpts.UseTLS {
		return nil, errors.Errorf("%s is required when TLS is enabled", rootCertKey)
	}
	dialOpts, err := comm.ClientConfig{SecOpts: secOpts, DialTimeout: dialTimeout, KaOpts: keepalive, AsyncConnect: true}.DialOptions()
	if err != nil {
		return nil, err
	}
	return grpc.NewClient(address, append(dialOpts, connectParams(dialTimeout))...)
}

// connectParams applies peer.shardLog.dialTimeout to a client that connects
// lazily (grpc.NewClient never blocks, so the timeout cannot bound a blocking
// dial): each connection attempt may take up to dialTimeout, and reconnecting
// backs off to at most dialTimeout between attempts, instead of gRPC's default of
// two minutes, so that a candidate that comes back is reached soon after
func connectParams(dialTimeout time.Duration) grpc.DialOption {
	return grpc.WithConnectParams(grpc.ConnectParams{
		Backoff: backoff.Config{
			BaseDelay:  min(time.Second, dialTimeout),
			Multiplier: backoff.DefaultConfig.Multiplier,
			Jitter:     backoff.DefaultConfig.Jitter,
			MaxDelay:   dialTimeout,
		},
		MinConnectTimeout: dialTimeout,
	})
}

// the replica serves the endorser's views
var _ endorser.SpeculationViewProvider = (*Replica)(nil)
