/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	cb "github.com/hyperledger/fabric-protos-go-apiv2/common"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/hyperledger/fabric/msp"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// handshakeEnv returns a raft handshake signed by signer, with the channel
// header's timestamp at ts
func handshakeEnv(t *testing.T, signer msp.SigningIdentity, hs *shardlogpb.RaftHandshake, ts time.Time) []byte {
	t.Helper()
	env, err := protoutil.CreateSignedEnvelope(cb.HeaderType_MESSAGE, hs.GetChannel(), signer, hs, 0, 0)
	require.NoError(t, err)
	if !ts.IsZero() {
		payload, err := protoutil.UnmarshalPayload(env.GetPayload())
		require.NoError(t, err)
		chdr, err := protoutil.UnmarshalChannelHeader(payload.GetHeader().GetChannelHeader())
		require.NoError(t, err)
		chdr.Timestamp = timestamppb.New(ts)
		payload.Header.ChannelHeader = protoutil.MarshalOrPanic(chdr)
		env.Payload = protoutil.MarshalOrPanic(payload)
		env.Signature, err = signer.Sign(env.GetPayload())
		require.NoError(t, err)
	}
	b, err := proto.Marshal(env)
	require.NoError(t, err)
	return b
}

func TestRaftHandshakeIsChecked(t *testing.T) {
	org := newTestOrg(t)
	peer0, err := org.peers[0].Serialize()
	require.NoError(t, err)
	cert0, err := signerCert(peer0)
	require.NoError(t, err)
	candidates := []Candidate{
		{Address: "p0:7051", MSPID: "Org1MSP", SignCert: cert0},
		{Address: "p1:7051", MSPID: "Org1MSP"},
		{Address: "p2:7051", MSPID: "Org2MSP"},
	}
	tr := newRaftTransport(context.Background(), 0, candidates, org.peers[0], nil, &stubDeserializers{d: org.msp}, nil)
	g := &raftShard{key: shardKey{"ch", "cc"}}
	clusterID := raftClusterID(g.key, candidates, 10, 100)
	tr.register(g, clusterID)
	good := func() *shardlogpb.RaftHandshake {
		return &shardlogpb.RaftHandshake{Channel: "ch", Shard: "cc", ClusterId: clusterID, From: 2, To: 1}
	}
	_, got, err := tr.checkHandshake(context.Background(), handshakeEnv(t, org.peers[1], good(), time.Time{}))
	require.NoError(t, err)
	require.Same(t, g, got)

	for name, tc := range map[string]struct {
		signer msp.SigningIdentity
		edit   func(*shardlogpb.RaftHandshake)
		ts     time.Time
		code   codes.Code
	}{
		"another cluster":    {org.peers[1], func(h *shardlogpb.RaftHandshake) { h.ClusterId = raftClusterID(g.key, candidates, 11, 100) }, time.Time{}, codes.FailedPrecondition},
		"unknown shard":      {org.peers[1], func(h *shardlogpb.RaftHandshake) { h.Shard = "other" }, time.Time{}, codes.NotFound},
		"not to this member": {org.peers[1], func(h *shardlogpb.RaftHandshake) { h.To = 2 }, time.Time{}, codes.InvalidArgument},
		"from itself":        {org.peers[1], func(h *shardlogpb.RaftHandshake) { h.From = 1 }, time.Time{}, codes.InvalidArgument},
		"from no member":     {org.peers[1], func(h *shardlogpb.RaftHandshake) { h.From = 9 }, time.Time{}, codes.InvalidArgument},
		"wrong organisation": {org.peers[1], func(h *shardlogpb.RaftHandshake) { h.From = 3 }, time.Time{}, codes.PermissionDenied},
		"signed by a client": {org.client, func(*shardlogpb.RaftHandshake) {}, time.Time{}, codes.PermissionDenied},
		"stale":              {org.peers[1], func(*shardlogpb.RaftHandshake) {}, time.Now().Add(-time.Hour), codes.InvalidArgument},
		"names a TLS cert":   {org.peers[1], func(h *shardlogpb.RaftHandshake) { h.TlsCertHash = []byte("x") }, time.Time{}, codes.PermissionDenied},
	} {
		t.Run(name, func(t *testing.T) {
			hs := good()
			tc.edit(hs)
			_, _, err := tr.checkHandshake(context.Background(), handshakeEnv(t, tc.signer, hs, tc.ts))
			require.Equal(t, tc.code, status.Code(err), "%v", err)
		})
	}

	// candidate 0 is pinned to peer0: peer1 cannot speak as it
	tr1 := newRaftTransport(context.Background(), 1, candidates, org.peers[1], nil, &stubDeserializers{d: org.msp}, nil)
	tr1.register(g, clusterID)
	hs := &shardlogpb.RaftHandshake{Channel: "ch", Shard: "cc", ClusterId: clusterID, From: 1, To: 2}
	_, _, err = tr1.checkHandshake(context.Background(), handshakeEnv(t, org.peers[1], hs, time.Time{}))
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, _, err = tr1.checkHandshake(context.Background(), handshakeEnv(t, org.peers[0], hs, time.Time{}))
	require.NoError(t, err)

	// a tampered handshake fails its signature
	env := &cb.Envelope{}
	require.NoError(t, proto.Unmarshal(handshakeEnv(t, org.peers[1], good(), time.Time{}), env))
	env.Signature[len(env.Signature)-1] ^= 1
	b, _ := proto.Marshal(env)
	_, _, err = tr.checkHandshake(context.Background(), b)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}

// A group whose members talk over real gRPC streams elects a leader and
// replicates reservations; a stream that does not start with a handshake is refused
func TestRaftGroupOverGRPC(t *testing.T) {
	org := newTestOrg(t)
	signers := []msp.SigningIdentity{org.peers[0], org.peers[1], org.peers[0]}
	const n = 3
	var lis [n]net.Listener
	candidates := make([]Candidate, n)
	for i := range n {
		var err error
		lis[i], err = net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		candidates[i] = Candidate{Address: lis[i].Addr().String(), MSPID: "Org1MSP"}
	}
	ledgers := &stubLedgers{}
	ledgers.join("ch", newStubBlockLedger(1))
	key := shardKey{"ch", "cc"}
	clusterID := raftClusterID(key, candidates, 0, 0)
	conf := RaftConfig{TickInterval: 10 * time.Millisecond, ElectionTicks: 10, HeartbeatTicks: 1}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	groups := make([]*raftShard, n)
	for i := range n {
		clients := map[uint32]shardlogpb.ShardRaftClient{}
		for j := range n {
			if j == i {
				continue
			}
			conn, err := grpc.NewClient(candidates[j].Address, grpc.WithTransportCredentials(insecure.NewCredentials()))
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })
			clients[uint32(j)] = shardlogpb.NewShardRaftClient(conn)
		}
		tr := newRaftTransport(ctx, uint32(i), candidates, signers[i], nil, &stubDeserializers{d: org.msp}, clients)
		g, err := newRaftShard(key, uint64(i)+1, []uint64{1, 2, 3}, newShardLog(0, 0), newMemoryRaftStorage(), nil, false, tr, conf, ledgers)
		require.NoError(t, err)
		tr.register(g, clusterID)
		server := grpc.NewServer()
		shardlogpb.RegisterShardRaftServer(server, tr)
		go server.Serve(lis[i])
		t.Cleanup(server.Stop)
		groups[i] = g
		go g.run(ctx)
	}
	var leader *raftShard
	require.Eventually(t, func() bool {
		for _, g := range groups {
			if g.writable() && g.log.currentEpoch() != 0 {
				leader = g
				return true
			}
		}
		return false
	}, 10*time.Second, 10*time.Millisecond)
	for i := range 10 {
		res := leader.propose(ctx, reserveCommand(&shardlogpb.Position{Epoch: leader.log.currentEpoch()}, &reservation{
			txID: fmt.Sprintf("t%d", i), creator: []byte("c"), writes: []*shardlogpb.Write{{Namespace: "cc", Key: "k"}}, prpHash: []byte{1},
		}))
		require.NoError(t, res.err)
	}
	require.Eventually(t, func() bool {
		want := leader.log.state()
		for _, g := range groups {
			if !proto.Equal(want, g.log.state()) {
				return false
			}
		}
		return true
	}, 10*time.Second, 10*time.Millisecond)

	// a stream must open with a valid handshake
	conn, err := grpc.NewClient(candidates[0].Address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	stream, err := shardlogpb.NewShardRaftClient(conn).Step(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&shardlogpb.RaftStepRequest{Message: []byte{1}}))
	_, err = stream.CloseAndRecv()
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}
