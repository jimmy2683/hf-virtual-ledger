/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package vlload

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/hyperledger/fabric-lib-go/bccsp/utils"
	"github.com/hyperledger/fabric-protos-go-apiv2/common"
	"github.com/hyperledger/fabric-protos-go-apiv2/gateway"
	"github.com/hyperledger/fabric-protos-go-apiv2/msp"
	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// fakeGateway is a Fabric Gateway over an in-memory bank with stock Fabric's
// MVCC: an endorsement records the versions it read, and a submission whose
// versions changed meanwhile fails with MVCC_READ_CONFLICT
type fakeGateway struct {
	latency      time.Duration
	abortEvery   int // every n-th endorsement fails with Aborted (a reservation conflict)
	mu           sync.Mutex
	balance      map[string]int64
	version      map[string]int
	pending      map[string]pendingTx
	results      map[string]peer.TxValidationCode
	endorsements int
}

type pendingTx struct {
	from, to       string
	amount         int64
	fromVer, toVer int
}

func newFakeGateway() *fakeGateway {
	return &fakeGateway{balance: map[string]int64{}, version: map[string]int{}, pending: map[string]pendingTx{}, results: map[string]peer.TxValidationCode{}}
}

func args(t *testing.T, sp *peer.SignedProposal) []string {
	prop, err := protoutil.UnmarshalProposal(sp.GetProposalBytes())
	require.NoError(t, err)
	cpp, err := protoutil.UnmarshalChaincodeProposalPayload(prop.GetPayload())
	require.NoError(t, err)
	cis, err := protoutil.UnmarshalChaincodeInvocationSpec(cpp.GetInput())
	require.NoError(t, err)
	var out []string
	for _, a := range cis.GetChaincodeSpec().GetInput().GetArgs() {
		out = append(out, string(a))
	}
	return out
}

func (g *fakeGateway) bal(a string) int64 {
	if b, ok := g.balance[a]; ok {
		return b
	}
	return InitialBalance
}

type gatewayTest struct {
	gateway.UnimplementedGatewayServer
	t *testing.T
	g *fakeGateway
}

func (s gatewayTest) Endorse(_ context.Context, req *gateway.EndorseRequest) (*gateway.EndorseResponse, error) {
	time.Sleep(s.g.latency)
	a := args(s.t, req.GetProposedTransaction())
	amount, _ := strconv.ParseInt(a[3], 10, 64)
	g := s.g
	g.mu.Lock()
	defer g.mu.Unlock()
	g.endorsements++
	if g.abortEvery > 0 && g.endorsements%g.abortEvery == 0 {
		return nil, status.Error(codes.Aborted, "transaction read a key that a transaction reserved later wrote; retry")
	}
	g.pending[req.GetTransactionId()] = pendingTx{from: a[1], to: a[2], amount: amount, fromVer: g.version[a[1]], toVer: g.version[a[2]]}
	return &gateway.EndorseResponse{PreparedTransaction: &common.Envelope{Payload: []byte(req.GetTransactionId())}}, nil
}

func (s gatewayTest) Submit(_ context.Context, req *gateway.SubmitRequest) (*gateway.SubmitResponse, error) {
	time.Sleep(s.g.latency)
	g := s.g
	g.mu.Lock()
	defer g.mu.Unlock()
	p := g.pending[req.GetTransactionId()]
	if g.version[p.from] != p.fromVer || g.version[p.to] != p.toVer {
		g.results[req.GetTransactionId()] = peer.TxValidationCode_MVCC_READ_CONFLICT
		return &gateway.SubmitResponse{}, nil
	}
	g.balance[p.from], g.balance[p.to] = g.bal(p.from)-p.amount, g.bal(p.to)+p.amount
	g.version[p.from]++
	g.version[p.to]++
	g.results[req.GetTransactionId()] = peer.TxValidationCode_VALID
	return &gateway.SubmitResponse{}, nil
}

func (s gatewayTest) CommitStatus(_ context.Context, req *gateway.SignedCommitStatusRequest) (*gateway.CommitStatusResponse, error) {
	r := &gateway.CommitStatusRequest{}
	require.NoError(s.t, proto.Unmarshal(req.GetRequest(), r))
	s.g.mu.Lock()
	defer s.g.mu.Unlock()
	return &gateway.CommitStatusResponse{Result: s.g.results[r.GetTransactionId()]}, nil
}

func (s gatewayTest) Evaluate(_ context.Context, req *gateway.EvaluateRequest) (*gateway.EvaluateResponse, error) {
	a := args(s.t, req.GetProposedTransaction())
	s.g.mu.Lock()
	defer s.g.mu.Unlock()
	out := map[string]int64{}
	for _, acct := range a[1:] {
		out[acct] = s.g.bal(acct)
	}
	b, _ := json.Marshal(out)
	return &gateway.EvaluateResponse{Result: &peer.Response{Status: 200, Payload: b}}, nil
}

// serve starts g on a local gRPC server and returns a client for it
func serve(t *testing.T, g *fakeGateway) gateway.GatewayClient {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer()
	gateway.RegisterGatewayServer(srv, gatewayTest{t: t, g: g})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return gateway.NewGatewayClient(conn)
}

// testIdentity writes a self-signed ECDSA certificate and key, in PKCS#8 or SEC 1
func testIdentity(t *testing.T, pkcs8 bool) *Identity {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "client"}, NotBefore: time.Now(), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	dir := t.TempDir()
	certFile, keyFile := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	require.NoError(t, os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	var keyBlock *pem.Block
	if pkcs8 {
		b, err := x509.MarshalPKCS8PrivateKey(key)
		require.NoError(t, err)
		keyBlock = &pem.Block{Type: "PRIVATE KEY", Bytes: b}
	} else {
		b, err := x509.MarshalECPrivateKey(key)
		require.NoError(t, err)
		keyBlock = &pem.Block{Type: "EC PRIVATE KEY", Bytes: b}
	}
	require.NoError(t, os.WriteFile(keyFile, pem.EncodeToMemory(keyBlock), 0o600))
	id, err := LoadIdentity("Org1MSP", certFile, keyFile)
	require.NoError(t, err)
	return id
}

func clientsFor(t *testing.T, gw gateway.GatewayClient, n int) []*Client {
	id := testIdentity(t, true)
	var cs []*Client
	for range n {
		cs = append(cs, &Client{GW: gw, ID: id, Channel: "mychannel", Chaincode: "bank"})
	}
	return cs
}

// mustS returns the S of an ASN.1 ECDSA signature
func mustS(t *testing.T, sig []byte) *big.Int {
	var rs struct{ R, S *big.Int }
	_, err := asn1.Unmarshal(sig, &rs)
	require.NoError(t, err)
	return rs.S
}

func TestIdentitySignsVerifiably(t *testing.T) {
	for _, pkcs8 := range []bool{true, false} {
		id := testIdentity(t, pkcs8)
		// sign many messages: about half of raw ECDSA signatures have a high S,
		// which Fabric refuses
		for i := range 32 {
			msg := []byte("message " + strconv.Itoa(i))
			sig, err := id.Sign(msg)
			require.NoError(t, err)
			digest := sha256.Sum256(msg)
			require.True(t, ecdsa.VerifyASN1(&id.key.PublicKey, digest[:], sig), "the signature verifies")
			lowS, err := utils.IsLowS(&id.key.PublicKey, mustS(t, sig))
			require.NoError(t, err)
			require.True(t, lowS, "Fabric accepts only low-S signatures")
		}
		b, err := id.Serialize()
		require.NoError(t, err)
		sid := &msp.SerializedIdentity{}
		require.NoError(t, proto.Unmarshal(b, sid))
		require.Equal(t, "Org1MSP", sid.GetMspid())
	}
}

// Two workers on the same hot accounts, as two hosts would be: the merged view
// counts their conflicts, and verification proves every committed transfer is
// in the state, and nothing else is
func TestDistributedRunMergesAndVerifies(t *testing.T) {
	g := newFakeGateway()
	g.latency = time.Millisecond
	gw := serve(t, g)
	start := time.Now().Add(100 * time.Millisecond)
	var results []*Result
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, worker := range []string{"host-a", "host-b"} {
		wg.Go(func() {
			r, err := Run(t.Context(), Config{Worker: worker, Clients: 8, Hot: 2, Prefix: "acct-", Duration: time.Second, Seed: uint64(len(worker)), StartAt: start}, clientsFor(t, gw, 2))
			require.NoError(t, err)
			mu.Lock()
			results = append(results, r)
			mu.Unlock()
		})
	}
	wg.Wait()

	s, err := Merge(results...)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"host-a", "host-b"}, s.Workers)
	require.Equal(t, 16, s.Clients)
	require.Positive(t, s.Committed)
	require.Positive(t, s.Attempts[peer.TxValidationCode_MVCC_READ_CONFLICT.String()], "two hot accounts and sixteen clients conflict")
	require.Greater(t, s.AbortRate, 0.0)
	require.Greater(t, s.AttemptsPerCommit, 1.0)
	require.Greater(t, s.Fairness, 0.0)
	require.LessOrEqual(t, s.Fairness, 1.0)
	require.NotEmpty(t, s.OpMs)
	require.GreaterOrEqual(t, s.OpMs["p99"], s.OpMs["p50"])
	timeline := 0
	for _, n := range s.Timeline {
		timeline += n
	}
	require.Equal(t, s.Committed, timeline, "the timeline counts every in-window commit once")

	rep, err := Verify(t.Context(), results, map[string]*Client{"peer0.org1": clientsFor(t, gw, 1)[0], "peer0.org2": clientsFor(t, gw, 1)[0]})
	require.NoError(t, err)
	require.True(t, rep.OK, "%+v", rep)
	require.True(t, rep.Conserved)
	require.Equal(t, 2, rep.Matched)
}

func TestVerifyFindsDivergenceAndLoss(t *testing.T) {
	g1, g2 := newFakeGateway(), newFakeGateway()
	results := []*Result{{Worker: "w", Hot: 2, Prefix: "acct-", Deltas: map[string]int64{"acct-0": -5, "acct-1": 5}}}
	g1.balance["acct-0"], g1.balance["acct-1"] = InitialBalance-5, InitialBalance+5
	g2.balance["acct-0"], g2.balance["acct-1"] = InitialBalance-5, InitialBalance+5

	peers := map[string]*Client{"p1": clientsFor(t, serve(t, g1), 1)[0], "p2": clientsFor(t, serve(t, g2), 1)[0]}
	rep, err := Verify(t.Context(), results, peers)
	require.NoError(t, err)
	require.True(t, rep.OK)

	g2.balance["acct-1"] = InitialBalance + 6 // a peer that diverged
	rep, err = Verify(t.Context(), results, peers)
	require.NoError(t, err)
	require.False(t, rep.OK)
	require.False(t, rep.Peers["p2"])

	g2.balance["acct-1"] = InitialBalance + 5
	results[0].Deltas["acct-1"] = 7 // a committed transfer missing from the state
	rep, err = Verify(t.Context(), results, peers)
	require.NoError(t, err)
	require.False(t, rep.OK)
	require.Equal(t, []string{"acct-1"}, rep.Mismatched)

	results[0].Ambiguous = []Transfer{{From: "acct-0", To: "acct-1", Amount: 2}}
	rep, err = Verify(t.Context(), results, peers)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"acct-0", "acct-1"}, rep.Unverifiable, "an unknown outcome cannot be checked")
}

func TestReservationConflictsAreRetried(t *testing.T) {
	g := newFakeGateway()
	g.abortEvery = 3
	r, err := Run(t.Context(), Config{Worker: "w", Clients: 2, Hot: 64, Prefix: "a", Duration: 500 * time.Millisecond}, clientsFor(t, serve(t, g), 1))
	require.NoError(t, err)
	require.Positive(t, r.Attempts["endorse:Aborted"])
	require.Positive(t, r.Committed)
	require.Zero(t, r.GaveUp)
}

func TestOpenLoopDropsWhatItCannotStart(t *testing.T) {
	g := newFakeGateway()
	g.latency = 25 * time.Millisecond // an attempt takes about 50 ms: 2 clients carry about 40 per second
	r, err := Run(t.Context(), Config{Worker: "w", Clients: 2, Rate: 200, Hot: 1000, Prefix: "a", Duration: time.Second}, clientsFor(t, serve(t, g), 1))
	require.NoError(t, err)
	require.Equal(t, "open", r.Mode)
	require.Positive(t, r.Dropped, "arrivals beyond capacity are dropped, not queued")
	require.Less(t, r.Committed, 100)
	require.Positive(t, r.Committed)
}

func TestMergeRefusesMixedRuns(t *testing.T) {
	a := &Result{Worker: "a", Hot: 2, Prefix: "x", Mode: "closed"}
	_, err := Merge(a, &Result{Worker: "b", Hot: 4, Prefix: "x", Mode: "closed"})
	require.ErrorContains(t, err, "another workload")
	_, err = Merge(a, &Result{Worker: "a", Hot: 2, Prefix: "x", Mode: "closed"})
	require.ErrorContains(t, err, "appears twice")
	_, err = Merge()
	require.Error(t, err)
}

func TestJainAndPercentiles(t *testing.T) {
	require.InDelta(t, 1.0, Jain([]int{5, 5, 5, 5}), 1e-9)
	require.InDelta(t, 0.25, Jain([]int{20, 0, 0, 0}), 1e-9)
	p := percentiles([]float64{5, 1, 4, 2, 3, 6, 7, 8, 9, 10})
	require.Equal(t, 5.0, p["p50"])
	require.Equal(t, 10.0, p["p99"])
	require.Equal(t, 5.5, p["mean"])
	require.Nil(t, percentiles(nil))
}

func TestRunRefusesBadConfig(t *testing.T) {
	_, err := Run(t.Context(), Config{Clients: 1, Hot: 1, Duration: time.Second}, []*Client{{}})
	require.Error(t, err)
}
