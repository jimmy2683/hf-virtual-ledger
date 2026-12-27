/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"context"
	"encoding/hex"
	"fmt"
	"path/filepath"

	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/hyperledger/fabric/internal/pkg/comm"
	"github.com/pkg/errors"
	"google.golang.org/grpc"
)

// startRaft connects to the other candidates and, if this peer is one, starts its
// sequencer with one Raft group per shard. It returns the router through which the
// gateway reaches each shard's leader and the replica reads the log: its own
// applied log on a member, the leader's on any other peer.
func startRaft(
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
	raftClients := map[uint32]shardlogpb.ShardRaftClient{}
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
		raftClients[uint32(i)] = shardlogpb.NewShardRaftClient(conn)
	}
	if self < 0 {
		logger.Infow("This peer is not a shard raft member; it follows the raft leaders", "candidates", n)
		return r, nil
	}
	if n < 3 {
		logger.Warnw("A shard raft group of fewer than three members cannot lose one and keep a leader", "members", n)
	}
	seq, err := startSequencer(false, true)
	if err != nil {
		return nil, err
	}
	var certHash []byte
	if clientSecOpts.UseTLS {
		certHash = tlsCertHash(clientSecOpts.Certificate)
	}
	transport := newRaftTransport(ctx, uint32(self), candidates, signer, certHash, resources, raftClients)
	leaders := &raftLeaders{groups: make(map[shardKey]*raftShard)}
	members := make([]uint64, n)
	for i := range members {
		members[i] = uint64(i) + 1
	}
	raftConf := conf.Raft.RaftConfig.withDefaults()
	for channel, shards := range conf.Shards {
		for _, shard := range shards {
			key := shardKey{channel, shard}
			clusterID := raftClusterID(key, candidates, seq.maxLive, seq.maxRetained)
			// a group configured differently is another group: its data lives apart
			dir := filepath.Join(raftConf.DataDir, channel, shard, hex.EncodeToString(clusterID[:8]))
			store, snapshot, restart, err := openRaftStorage(dir, 512)
			if err != nil {
				return nil, errors.WithMessagef(err, "shard %s of channel %s", shard, channel)
			}
			g, err := seq.attachRaft(key, func(l *shardLog) (*raftShard, error) {
				return newRaftShard(key, uint64(self)+1, members, l, store, snapshot, restart, transport, raftConf, resources)
			})
			if err != nil {
				return nil, err
			}
			transport.register(g, clusterID)
			leaders.add(g)
			go g.run(ctx)
			logger.Infow("Shard raft member started", "channel", channel, "shard", shard, "member", self+1, "members", n,
				"restarted", restart, "dataDir", dir, "tick", raftConf.TickInterval, "electionTicks", raftConf.ElectionTicks)
		}
	}
	shardlogpb.RegisterShardRaftServer(server, transport)
	shardlogpb.RegisterShardLeaseServer(server, leaders)
	r.logs[self] = seq
	r.sources[self] = &LocalSource{Sequencer: seq}
	r.local = r.sources[self]
	r.election = leaders
	return r, nil
}
