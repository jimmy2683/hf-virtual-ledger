/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/pem"
	"io"
	"sync"
	"time"

	cb "github.com/hyperledger/fabric-protos-go-apiv2/common"
	"github.com/hyperledger/fabric/common/util"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/pkg/errors"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// raftClusterID identifies a shard's Raft group: its shard, its candidates (with
// their pinned certificates) and the log bounds every member's admission check
// depends on. Members configured differently refuse each other (issue R-11).
func raftClusterID(key shardKey, candidates []Candidate, maxLive int, maxRetained int64) []byte {
	h := sha256.New()
	w := func(b []byte) {
		var n [8]byte
		binary.BigEndian.PutUint64(n[:], uint64(len(b)))
		h.Write(n[:])
		h.Write(b)
	}
	w([]byte("shardlog-raft-v1"))
	w([]byte(key.channel))
	w([]byte(key.shard))
	for _, c := range candidates {
		w([]byte(c.Address))
		w([]byte(c.MSPID))
		w(c.SignCert)
	}
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], uint64(maxLive))
	binary.BigEndian.PutUint64(b[8:], uint64(maxRetained))
	w(b[:])
	return h.Sum(nil)
}

// tlsCertHash returns the SHA-256 of the DER of the first certificate in a PEM
// block, as util.ExtractCertificateHashFromContext computes it on the other end;
// nil without a certificate
func tlsCertHash(certPEM []byte) []byte {
	block, _ := pem.Decode(certPEM)
	if block == nil {
		return nil
	}
	h := sha256.Sum256(block.Bytes)
	return h[:]
}

// raftTransport carries the Raft messages of this member's groups to the other
// members over ShardRaft.Step streams, one per group and member, and receives
// theirs. It implements raftMessenger and shardlogpb.ShardRaftServer.
type raftTransport struct {
	shardlogpb.UnimplementedShardRaftServer

	self          uint32 // candidate index
	candidates    []Candidate
	signer        Signer
	tlsCertHash   []byte // of this peer's TLS client certificate
	deserializers IdentityDeserializerProvider
	clients       map[uint32]shardlogpb.ShardRaftClient
	maxSkew       time.Duration
	now           func() time.Time
	queueSize     int

	ctx     context.Context
	mu      sync.Mutex
	groups  map[shardKey]*raftShard
	ids     map[shardKey][]byte // cluster IDs
	senders map[raftSenderKey]*raftSender
}

type raftSenderKey struct {
	key shardKey
	to  uint64
}

func newRaftTransport(ctx context.Context, self uint32, candidates []Candidate, signer Signer, tlsCertHash []byte,
	deserializers IdentityDeserializerProvider, clients map[uint32]shardlogpb.ShardRaftClient,
) *raftTransport {
	return &raftTransport{
		self: self, candidates: candidates, signer: signer, tlsCertHash: tlsCertHash, deserializers: deserializers,
		clients: clients, maxSkew: 15 * time.Minute, now: time.Now, queueSize: 4096, ctx: ctx,
		groups: make(map[shardKey]*raftShard), ids: make(map[shardKey][]byte), senders: make(map[raftSenderKey]*raftSender),
	}
}

// register makes a group reachable by the other members
func (t *raftTransport) register(g *raftShard, clusterID []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.groups[g.key] = g
	t.ids[g.key] = clusterID
}

// send implements raftMessenger: it queues each message for its member's stream,
// dropping it if the queue is full (Raft sends it again)
func (t *raftTransport) send(g *raftShard, msgs []*raftpb.Message) {
	for _, m := range msgs {
		s := t.sender(g, m.GetTo())
		if s == nil {
			continue
		}
		select {
		case s.queue <- m:
		default:
			g.node.ReportUnreachable(m.GetTo())
			if m.GetType() == raftpb.MsgSnap {
				g.node.ReportSnapshot(m.GetTo(), raft.SnapshotFailure)
			}
		}
	}
}

func (t *raftTransport) sender(g *raftShard, to uint64) *raftSender {
	t.mu.Lock()
	defer t.mu.Unlock()
	k := raftSenderKey{g.key, to}
	if s := t.senders[k]; s != nil {
		return s
	}
	client := t.clients[uint32(to-1)]
	if client == nil {
		return nil
	}
	s := &raftSender{t: t, g: g, to: to, client: client, clusterID: t.ids[g.key], queue: make(chan *raftpb.Message, t.queueSize)}
	t.senders[k] = s
	go s.run(t.ctx)
	return s
}

// raftSender owns the stream of one group to one member
type raftSender struct {
	t         *raftTransport
	g         *raftShard
	to        uint64
	client    shardlogpb.ShardRaftClient
	clusterID []byte
	queue     chan *raftpb.Message
}

func (s *raftSender) run(ctx context.Context) {
	backoff := 50 * time.Millisecond
	for ctx.Err() == nil {
		err := s.stream(ctx)
		if ctx.Err() != nil {
			return
		}
		s.g.node.ReportUnreachable(s.to)
		logger.Debugw("Shard log raft stream ended; reconnecting", "channel", s.g.key.channel, "shard", s.g.key.shard, "to", s.to, "error", err)
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return
		}
		backoff = min(2*backoff, time.Second)
	}
}

// stream opens a stream with a fresh signed handshake and sends queued messages
// on it until it fails
func (s *raftSender) stream(ctx context.Context) error {
	hs, err := s.handshake()
	if err != nil {
		return err
	}
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := s.client.Step(sctx)
	if err != nil {
		return err
	}
	if err := stream.Send(&shardlogpb.RaftStepRequest{Handshake: hs}); err != nil {
		return err
	}
	for {
		select {
		case m := <-s.queue:
			data, err := proto.Marshal(m)
			if err != nil {
				continue
			}
			err = stream.Send(&shardlogpb.RaftStepRequest{Message: data})
			if m.GetType() == raftpb.MsgSnap {
				st := raft.SnapshotFinish
				if err != nil {
					st = raft.SnapshotFailure
				}
				s.g.node.ReportSnapshot(s.to, st)
			}
			if err != nil {
				return err
			}
		case <-ctx.Done():
			_, _ = stream.CloseAndRecv()
			return ctx.Err()
		}
	}
}

func (s *raftSender) handshake() ([]byte, error) {
	env, err := protoutil.CreateSignedEnvelope(cb.HeaderType_MESSAGE, s.g.key.channel, s.t.signer, &shardlogpb.RaftHandshake{
		Channel:     s.g.key.channel,
		Shard:       s.g.key.shard,
		ClusterId:   s.clusterID,
		From:        uint64(s.t.self) + 1,
		To:          s.to,
		TlsCertHash: s.t.tlsCertHash,
	}, 0, 0)
	if err != nil {
		return nil, errors.WithMessage(err, "signing the raft handshake")
	}
	return proto.Marshal(env)
}

// Step implements shardlogpb.ShardRaftServer: after a valid handshake it hands
// every message of the stream to the group it names
func (t *raftTransport) Step(stream shardlogpb.ShardRaft_StepServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	hs, g, err := t.checkHandshake(stream.Context(), first.GetHandshake())
	if err != nil {
		logger.Warnw("Refused a shard log raft stream", "error", err)
		return err
	}
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return stream.SendAndClose(&shardlogpb.RaftStepResponse{})
		}
		if err != nil {
			return err
		}
		m := &raftpb.Message{}
		if err := proto.Unmarshal(req.GetMessage(), m); err != nil {
			return status.Errorf(codes.InvalidArgument, "malformed raft message: %s", err)
		}
		if m.GetFrom() != hs.GetFrom() || m.GetTo() != hs.GetTo() {
			return status.Errorf(codes.PermissionDenied, "raft message from %d to %d on a stream from %d to %d", m.GetFrom(), m.GetTo(), hs.GetFrom(), hs.GetTo())
		}
		if err := g.step(stream.Context(), m); err != nil && !errors.Is(err, raft.ErrStopped) {
			logger.Debugw("Raft message not taken", "error", err)
		}
	}
}

// checkHandshake verifies that a stream comes from the member it names: signed
// recently by that candidate's peer (its pinned certificate, if any), for a group
// of this member with the same cluster ID, over a connection whose TLS client
// certificate is the one the handshake names
func (t *raftTransport) checkHandshake(ctx context.Context, envBytes []byte) (*shardlogpb.RaftHandshake, *raftShard, error) {
	env := &cb.Envelope{}
	if err := proto.Unmarshal(envBytes, env); err != nil || len(envBytes) == 0 {
		return nil, nil, status.Error(codes.InvalidArgument, "the first message of a raft stream must be a handshake")
	}
	payload, err := protoutil.UnmarshalPayload(env.GetPayload())
	if err != nil {
		return nil, nil, status.Errorf(codes.InvalidArgument, "malformed payload: %s", err)
	}
	chdr, err := protoutil.UnmarshalChannelHeader(payload.GetHeader().GetChannelHeader())
	if err != nil {
		return nil, nil, status.Errorf(codes.InvalidArgument, "malformed channel header: %s", err)
	}
	shdr, err := protoutil.UnmarshalSignatureHeader(payload.GetHeader().GetSignatureHeader())
	if err != nil {
		return nil, nil, status.Errorf(codes.InvalidArgument, "malformed signature header: %s", err)
	}
	hs := &shardlogpb.RaftHandshake{}
	if err := proto.Unmarshal(payload.GetData(), hs); err != nil {
		return nil, nil, status.Errorf(codes.InvalidArgument, "malformed raft handshake: %s", err)
	}
	if chdr.GetChannelId() != hs.GetChannel() {
		return nil, nil, status.Error(codes.InvalidArgument, "envelope channel does not match the handshake")
	}
	if ts := chdr.GetTimestamp(); ts == nil || t.now().Sub(ts.AsTime()).Abs() > t.maxSkew {
		return nil, nil, status.Error(codes.InvalidArgument, "raft handshake timestamp missing or outside the allowed clock skew")
	}
	key := shardKey{hs.GetChannel(), hs.GetShard()}
	t.mu.Lock()
	g, clusterID := t.groups[key], t.ids[key]
	t.mu.Unlock()
	if g == nil {
		return nil, nil, status.Errorf(codes.NotFound, "shard %s of channel %s has no raft group here", key.shard, key.channel)
	}
	if !bytes.Equal(hs.GetClusterId(), clusterID) {
		return nil, nil, status.Error(codes.FailedPrecondition, "the raft group is configured differently here (candidates, certificates or log bounds)")
	}
	from := hs.GetFrom()
	if hs.GetTo() != uint64(t.self)+1 || from == 0 || from > uint64(len(t.candidates)) || from == uint64(t.self)+1 {
		return nil, nil, status.Errorf(codes.InvalidArgument, "raft handshake from %d to %d", from, hs.GetTo())
	}
	if got := util.ExtractCertificateHashFromContext(ctx); (len(got) > 0 || len(hs.GetTlsCertHash()) > 0) && !bytes.Equal(got, hs.GetTlsCertHash()) {
		return nil, nil, status.Error(codes.PermissionDenied, "the raft handshake names another TLS client certificate than the connection's")
	}
	cand := t.candidates[from-1]
	deserializer, err := t.deserializers.IdentityDeserializer(hs.GetChannel())
	if err != nil {
		return nil, nil, status.Error(codes.NotFound, err.Error())
	}
	id, err := deserializer.DeserializeIdentity(shdr.GetCreator())
	if err != nil {
		return nil, nil, status.Errorf(codes.PermissionDenied, "raft handshake signer is not a member of the channel: %s", err)
	}
	if id.GetMSPIdentifier() != cand.MSPID {
		return nil, nil, status.Errorf(codes.PermissionDenied, "raft handshake signer is from %s, not candidate %d's %s", id.GetMSPIdentifier(), from-1, cand.MSPID)
	}
	if err := id.Validate(); err != nil {
		return nil, nil, status.Errorf(codes.PermissionDenied, "raft handshake signer is not valid: %s", err)
	}
	if err := id.Verify(env.GetPayload(), env.GetSignature()); err != nil {
		return nil, nil, status.Errorf(codes.PermissionDenied, "raft handshake signature is not valid: %s", err)
	}
	if err := requirePeerRole(id); err != nil {
		return nil, nil, status.Errorf(codes.PermissionDenied, "raft handshake signer is not a peer: %s", err)
	}
	if len(cand.SignCert) > 0 {
		cert, err := signerCert(shdr.GetCreator())
		if err != nil || !bytes.Equal(cert, cand.SignCert) {
			return nil, nil, status.Errorf(codes.PermissionDenied, "raft handshake signer is not candidate %d's peer", from-1)
		}
	}
	return hs, g, nil
}

// raftLeaders answers, for this member's groups, which candidate leads each
// shard. It implements leaseOracle for the router, and the Leader call of
// shardlogpb.ShardLeaseServer for the other peers' routers.
type raftLeaders struct {
	shardlogpb.UnimplementedShardLeaseServer
	mu     sync.Mutex
	groups map[shardKey]*raftShard
}

func (r *raftLeaders) add(g *raftShard) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.groups[g.key] = g
}

func (r *raftLeaders) leaseOf(key shardKey) *shardlogpb.Lease {
	r.mu.Lock()
	g := r.groups[key]
	r.mu.Unlock()
	if g == nil {
		return nil
	}
	if idx, ok := g.leader(); ok {
		return &shardlogpb.Lease{Holder: idx}
	}
	return nil
}

// Leader implements shardlogpb.ShardLeaseServer
func (r *raftLeaders) Leader(_ context.Context, req *shardlogpb.LeaderRequest) (*shardlogpb.LeaderResponse, error) {
	key := shardKey{req.GetChannel(), req.GetShard()}
	r.mu.Lock()
	known := r.groups[key] != nil
	r.mu.Unlock()
	if !known {
		return nil, status.Errorf(codes.NotFound, "shard %s of channel %s has no raft group on this peer", key.shard, key.channel)
	}
	return &shardlogpb.LeaderResponse{Lease: r.leaseOf(key)}, nil
}
