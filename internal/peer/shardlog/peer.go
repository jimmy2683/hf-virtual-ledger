/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/hyperledger/fabric/core/endorser"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/hyperledger/fabric/internal/pkg/comm"
	"github.com/pkg/errors"
	"github.com/spf13/viper"
	"google.golang.org/grpc"
)

// Config is the peer.shardLog section of the peer configuration
type Config struct {
	// Enabled turns the shard log, and speculative endorsement, on
	Enabled bool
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
}

// CandidateConfig is one entry of peer.shardLog.candidates
type CandidateConfig struct {
	Address         string `mapstructure:"address"`
	MSPID           string `mapstructure:"mspID"`
	TLSRootCertFile string `mapstructure:"tlsRootCertFile"`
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
		ParentWaitTimeout:        v.GetDuration("peer.shardLog.parentWaitTimeout"),
		BroadcastTimeout:         v.GetDuration("peer.shardLog.broadcastTimeout"),
		ReservationTTL:           v.GetDuration("peer.shardLog.reservationTTL"),
		CommitTimeout:            v.GetDuration("peer.shardLog.commitTimeout"),
		ViewRetention:            v.GetDuration("peer.shardLog.viewRetention"),
		MaxLiveReservations:      v.GetInt("peer.shardLog.maxLiveReservations"),
	}
	if !c.Enabled {
		return c, nil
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
		c.LeaseDuration = v.GetDuration("peer.shardLog.leaseDuration")
		if c.LeaseDuration == 0 {
			c.LeaseDuration = 5 * time.Second
		}
	} else if !c.Sequencer && c.SequencerAddress == "" {
		return c, errors.New("peer.shardLog.sequencer.address is required on peers that do not sequence")
	}
	if c.ReservationBurst == 0 {
		c.ReservationBurst = 100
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
	return c, nil
}

// PeerResources is what the shard log needs from the peer
type PeerResources interface {
	IdentityDeserializerProvider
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
	startSequencer := func(leased bool) (*Sequencer, error) {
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
			Leased:                leased,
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
	case len(conf.Candidates) > 0:
		r, err := startElection(ctx, conf, server, resources, signer, clientSecOpts, startSequencer)
		if err != nil {
			return nil, err
		}
		source, client = r, r
	case conf.Sequencer:
		seq, err := startSequencer(false)
		if err != nil {
			return nil, err
		}
		source = &LocalSource{Sequencer: seq}
		client = seq
	default:
		conn, err := dialPeer(conf.SequencerAddress, conf.SequencerTLSRootCertFile, "peer.shardLog.sequencer.tlsRootCertFile", conf.DialTimeout, clientSecOpts)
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
			go replica.Replicate(ctx, source, channel, shard, conf.RetryDelay)
		}
	}
	node.Speculation = &endorser.Speculation{
		Views:       replica,
		Enabled:     resources.SpeculativeReadsEnabled,
		HashFunc:    hashFunc,
		WaitTimeout: conf.WaitTimeout,
	}
	node.Gateway = &GatewayShardLog{client: client, replica: replica, shards: shardSet, enabled: resources.SpeculativeReadsEnabled}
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
	startSequencer func(leased bool) (*Sequencer, error),
) (*router, error) {
	n := len(conf.Candidates)
	candidates := make([]Candidate, n)
	self := -1
	for i, c := range conf.Candidates {
		candidates[i] = Candidate{Address: c.Address, MSPID: c.MSPID}
		if c.Address == conf.SelfAddress {
			self = i
		}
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
		conn, err := dialPeer(c.Address, c.TLSRootCertFile, fmt.Sprintf("peer.shardLog.candidates[%d].tlsRootCertFile", i), conf.DialTimeout, clientSecOpts)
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
	seq, err := startSequencer(true)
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

// dialPeer connects to another peer's shard log services, with this peer's TLS
// certificate as the client certificate
func dialPeer(address, rootCertFile, rootCertKey string, dialTimeout time.Duration, clientSecOpts comm.SecureOptions) (*grpc.ClientConn, error) {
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
	dialOpts, err := comm.ClientConfig{SecOpts: secOpts, DialTimeout: dialTimeout}.DialOptions()
	if err != nil {
		return nil, err
	}
	return grpc.NewClient(address, dialOpts...)
}

// the replica serves the endorser's views
var _ endorser.SpeculationViewProvider = (*Replica)(nil)
