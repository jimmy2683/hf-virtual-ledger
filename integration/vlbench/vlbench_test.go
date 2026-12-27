/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package vlbench

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hyperledger/fabric-protos-go-apiv2/common"
	"github.com/hyperledger/fabric-protos-go-apiv2/gateway"
	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"github.com/hyperledger/fabric/integration/chaincode/bank"
	"github.com/hyperledger/fabric/integration/nwo"
	"github.com/hyperledger/fabric/integration/nwo/commands"
	"github.com/hyperledger/fabric/protoutil"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gexec"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// The benchmark runs only when VL_BENCH_MODE is set:
//
//	VL_BENCH_MODE      vanilla (Fabric as is), vl (shard log and capability on, one
//	                   fixed sequencer) or vl-leased (the same, with the peers electing
//	                   the shard leader; the failover benchmark needs it)
//	VL_BENCH_OUT       JSON file the results are written to
//	VL_BENCH_DURATION  measured time per workload (default 30s)
//	VL_BENCH_BATCH     orderer batch timeout (default 500ms); blocks hold up to 100 transactions
//	VL_BENCH_WORKLOADS semicolon-separated hot=<accounts>,clients=<n> (default matrix below)
//	VL_BENCH_LABEL     free text stored with the results (for example the commit)
//	VL_BENCH_PROFILE   directory for CPU profiles of every organisation's peer0, one per workload
//	VL_BENCH_RESERVE_RETRIES  peer.shardLog.reserveConflictRetries of the Virtual
//	                   Ledger's peers: how many times a Gateway endorses a transaction
//	                   again after a reservation conflict (default: the peer's, 2)
//
// The suite imports nothing of the Virtual Ledger, so that it runs unchanged on an
// upstream checkout.

const (
	channelName = "testchannel"
	chaincode   = "bank"
	maxAttempts = 50
)

type workload struct {
	Hot     int `json:"hot"`     // accounts the transfers choose from
	Clients int `json:"clients"` // closed-loop clients, spread over the organisations' gateways
	// open loop: transfers arrive at this many per second (Poisson), whatever the
	// commits; Clients then caps how many are in flight, and an arrival beyond the cap
	// is dropped (counted, not sent). 0: closed loop
	Rate float64 `json:"rate,omitzero"`
}

type latency struct {
	Count int     `json:"count"`
	Mean  float64 `json:"mean_ms"`
	P50   float64 `json:"p50_ms"`
	P90   float64 `json:"p90_ms"`
	P99   float64 `json:"p99_ms"`
	Max   float64 `json:"max_ms"`
}

type result struct {
	Mode  string `json:"mode"`
	Label string `json:"label"`
	Batch string `json:"batch_timeout"`
	// peer.shardLog.reserveConflictRetries, when the run set it
	ReserveRetries string `json:"reserve_retries,omitempty"`
	// the clients' retry policy: "" (1-20 ms jitter) or "exp" (VL_BENCH_BACKOFF)
	Backoff string `json:"backoff,omitempty"`
	// where the nodes ran
	Placement *placement     `json:"placement,omitempty"`
	Workload  workload       `json:"workload"`
	Seconds   float64        `json:"seconds"`
	Attempts  map[string]int `json:"attempts"` // outcome of every attempt
	Valid     int            `json:"valid"`    // valid commits within the measured time
	Ops       int            `json:"ops"`      // transfers that eventually committed within the measured time
	GaveUp    int            `json:"gave_up"`  // transfers abandoned after maxAttempts
	// transfers in flight when the measured time ended (closed loop: at most one per
	// client; open loop: at most the in-flight cap)
	Incomplete int `json:"incomplete"`
	// open loop: transfers that arrived, and arrivals dropped because the in-flight cap
	// (the workload's clients) was reached
	Offered   int     `json:"offered,omitzero"`
	Dropped   int     `json:"dropped,omitzero"`
	AbortRate float64 `json:"abort_rate"` // failed attempts / attempts
	// Jain's fairness index over the transfers each client completed (1 is fair);
	// closed loop only (0 in the open loop, which has no lasting clients)
	Fairness  float64 `json:"fairness"`
	PerClient []int   `json:"per_client_ops"`
	Goodput   float64 `json:"goodput_tps"`
	// seed of the workload's transfer mix (see seedFor)
	Seed uint64 `json:"seed"`
	// latency of a transfer from its first attempt to its valid commit (with retries)
	OpLatency latency `json:"op_latency"`
	// the same over every transfer started in the measured time: those that gave up
	// count until they gave up, those unfinished when the measured time ended count
	// until it ended (a lower bound), so that a system is not flattered by the
	// transfers it leaves unfinished
	OpLatencyAll latency `json:"op_latency_all"`
	// latency of one valid attempt, from endorse to commit status
	TxLatency latency `json:"tx_latency"`
	// latency of endorse calls that succeeded
	EndorseLatency latency `json:"endorse_latency"`
	// latency of submit calls that succeeded (for a reserved transaction, the
	// sequencer's ordered broadcast)
	SubmitLatency latency `json:"submit_latency"`
	// correctness
	Accounts          int  `json:"accounts_checked"`
	BalancesCorrect   bool `json:"balances_correct"`
	SumConserved      bool `json:"sum_conserved"`
	CommitHashesEqual bool `json:"commit_hashes_equal"`
	Ambiguous         int  `json:"ambiguous_resolved"`
	// CPU seconds each node and the client process used during the measured run
	// (Linux only; empty elsewhere)
	CPUSeconds map[string]float64 `json:"cpu_seconds"`
	// valid commits and failed attempts in each second of the measured run
	Timeline     []int `json:"timeline,omitempty"`
	FailTimeline []int `json:"fail_timeline,omitempty"`
	// failover benchmark: the peer killed, and when
	Killed   string  `json:"killed,omitempty"`
	KilledAt float64 `json:"killed_at_s,omitempty"`
	// failover benchmark: the peer that led the shard after the kill, and when its
	// lease began
	NewLeader   string  `json:"new_leader,omitempty"`
	NewLeaderAt float64 `json:"new_leader_at_s,omitempty"`
}

// timeline counts the instants in each second up to duration
func timeline(at []time.Duration, duration time.Duration) []int {
	out := make([]int, int(duration.Seconds()+0.5))
	for _, d := range at {
		if i := int(d.Seconds()); i >= 0 && i < len(out) {
			out[i]++
		}
	}
	return out
}

// nodeCPU returns the CPU seconds used so far by each Fabric process of the
// network rooted at root, keyed by node ID, and by this (client) process
func nodeCPU(root string) map[string]float64 {
	cpu := map[string]float64{}
	read := func(pid string) (float64, bool) {
		stat, err := os.ReadFile(filepath.Join("/proc", pid, "stat"))
		if err != nil {
			return 0, false
		}
		// fields after the parenthesised command: state is field 3, utime 14, stime 15
		i := strings.LastIndexByte(string(stat), ')')
		fields := strings.Fields(string(stat)[i+1:])
		if len(fields) < 13 {
			return 0, false
		}
		utime, _ := strconv.ParseFloat(fields[11], 64)
		stime, _ := strconv.ParseFloat(fields[12], 64)
		return (utime + stime) / 100, true // USER_HZ is 100 on Linux
	}
	if v, ok := read("self"); ok {
		cpu["client"] = v
	}
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return cpu
	}
	for _, e := range entries {
		if _, err := strconv.Atoi(e.Name()); err != nil {
			continue
		}
		environ, err := os.ReadFile(filepath.Join("/proc", e.Name(), "environ"))
		if err != nil {
			continue
		}
		for kv := range strings.SplitSeq(string(environ), "\x00") {
			dir, ok := strings.CutPrefix(kv, "FABRIC_CFG_PATH=")
			if !ok || !strings.HasPrefix(dir, root) {
				continue
			}
			if v, ok := read(e.Name()); ok {
				cpu[filepath.Base(dir)] += v
			}
		}
	}
	return cpu
}

func summarize(samples []time.Duration) latency {
	if len(samples) == 0 {
		return latency{}
	}
	slices.Sort(samples)
	ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
	// nearest rank: the smallest sample with at least q of the samples at or below it
	at := func(q float64) float64 {
		return ms(samples[min(len(samples)-1, max(0, int(math.Ceil(q*float64(len(samples))))-1))])
	}
	var sum time.Duration
	for _, s := range samples {
		sum += s
	}
	return latency{
		Count: len(samples), Mean: ms(sum / time.Duration(len(samples))),
		P50: at(0.50), P90: at(0.90), P99: at(0.99), Max: ms(samples[len(samples)-1]),
	}
}

// jain returns Jain's fairness index of xs: 1 when all are equal, 1/n when one
// client gets everything
func jain(xs []int) float64 {
	var sum, squares float64
	for _, x := range xs {
		sum += float64(x)
		squares += float64(x) * float64(x)
	}
	if squares == 0 {
		return 0
	}
	return sum * sum / (float64(len(xs)) * squares)
}

func defaultWorkloads() []workload {
	return []workload{
		{Hot: 4096, Clients: 1},  // no contention, one client: latency
		{Hot: 4096, Clients: 64}, // little contention: capacity and overhead
		{Hot: 128, Clients: 64},
		{Hot: 16, Clients: 64},
		{Hot: 2, Clients: 64}, // every transfer touches the same two accounts
		{Hot: 2, Clients: 16},
		{Hot: 2, Clients: 4},
	}
}

func parseWorkloads(s string) []workload {
	var out []workload
	for w := range strings.SplitSeq(s, ";") {
		var wl workload
		for kv := range strings.SplitSeq(w, ",") {
			k, v, ok := strings.Cut(strings.TrimSpace(kv), "=")
			Expect(ok).To(BeTrue(), "workload %q", w)
			if k == "rate" {
				r, err := strconv.ParseFloat(v, 64)
				Expect(err).NotTo(HaveOccurred(), "workload %q", w)
				Expect(r).To(BeNumerically(">", 0), "workload %q", w)
				wl.Rate = r
				continue
			}
			n, err := strconv.Atoi(v)
			Expect(err).NotTo(HaveOccurred(), "workload %q", w)
			switch k {
			case "hot":
				wl.Hot = n
			case "clients":
				wl.Clients = n
			default:
				Fail("unknown workload key " + k)
			}
		}
		Expect(wl.Hot).To(BeNumerically(">=", 2))
		Expect(wl.Clients).To(BeNumerically(">=", 1))
		out = append(out, wl)
	}
	return out
}

// reserveRetries applies VL_BENCH_RESERVE_RETRIES, if set, to a peer's shard log
// configuration as peer.shardLog.reserveConflictRetries (how many times its Gateway
// endorses a transaction again after a reservation conflict) and returns it, so that
// raftSettings turns the Raft mode on in a peer's shardLog section: the
// candidates form a Raft group per shard (VL_BENCH_RAFT_TICK, default 100ms, and
// VL_BENCH_RAFT_ELECTION, default 10 ticks); its data goes under the peer's
// file system path
func raftSettings(shardLog map[string]any) {
	ticks, err := strconv.Atoi(envOr("VL_BENCH_RAFT_ELECTION", "10"))
	Expect(err).NotTo(HaveOccurred(), "VL_BENCH_RAFT_ELECTION")
	shardLog["raft"] = map[string]any{"enabled": true, "tickInterval": envOr("VL_BENCH_RAFT_TICK", "100ms"), "electionTicks": ticks}
}

// the result records the setting; unset, the peer's default applies
func reserveRetries(shardLog map[string]any) string {
	v := os.Getenv("VL_BENCH_RESERVE_RETRIES")
	if v != "" {
		n, err := strconv.Atoi(v)
		Expect(err).NotTo(HaveOccurred(), "VL_BENCH_RESERVE_RETRIES")
		shardLog["reserveConflictRetries"] = n
	}
	return v
}

// seedFor returns the seed of a workload's transfer mix: VL_BENCH_SEED (the
// repetition's base seed, default 0) plus the workload itself, so that the same
// workload gets the same mix in every experiment and system of a repetition,
// whatever its position in the list, and a different mix in another repetition
func seedFor(w workload) uint64 {
	base, err := strconv.ParseUint(envOr("VL_BENCH_SEED", "0"), 10, 64)
	Expect(err).NotTo(HaveOccurred(), "VL_BENCH_SEED")
	// an open-loop rate gets its own mix and arrivals (closed loop, rate 0: unchanged)
	return base + uint64(w.Hot)*1000 + uint64(w.Clients) + uint64(w.Rate*1000)*1000003
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// recorder collects what the clients of one workload observe
type recorder struct {
	mu         sync.Mutex
	attempts   map[string]int
	ops        []time.Duration
	unfinished []time.Duration // transfers that did not commit in the measured time, until they gave up or it ended
	txs        []time.Duration
	endorse    []time.Duration
	submit     []time.Duration
	valid      int
	gaveUp     int
	incomplete int
	perClient  []int
	deltas     map[string]int64 // account -> sum of committed transfers
	ambiguous  []transfer       // submitted, outcome unknown
	validAt    []time.Duration  // when each valid commit was seen, since the start
	failedAt   []time.Duration  // when each failed attempt ended, since the start
	offered    int              // open loop: transfers that arrived in the measured time
	dropped    int              // open loop: arrivals not sent because Clients were in flight
}

type transfer struct {
	txID     string
	from, to string
	amount   int64
}

func (r *recorder) apply(t transfer) {
	r.deltas[t.from] -= t.amount
	r.deltas[t.to] += t.amount
}

// client sends transfers through one gateway
type client struct {
	gw     gateway.GatewayClient
	signer *nwo.SigningIdentity
}

// attempt endorses, submits and waits for one transfer, and returns its outcome
func (c *client) attempt(ctx context.Context, rec *recorder, t *transfer) (string, time.Duration) {
	creator, err := c.signer.Serialize()
	Expect(err).NotTo(HaveOccurred())
	prop, txID, err := protoutil.CreateChaincodeProposal(common.HeaderType_ENDORSER_TRANSACTION, channelName, &peer.ChaincodeInvocationSpec{
		ChaincodeSpec: &peer.ChaincodeSpec{
			ChaincodeId: &peer.ChaincodeID{Name: chaincode},
			Input:       &peer.ChaincodeInput{Args: [][]byte{[]byte("transfer"), []byte(t.from), []byte(t.to), []byte(strconv.FormatInt(t.amount, 10))}},
		},
	}, creator)
	Expect(err).NotTo(HaveOccurred())
	sp, err := protoutil.GetSignedProposal(prop, c.signer)
	Expect(err).NotTo(HaveOccurred())
	t.txID = txID

	start := time.Now()
	resp, err := c.gw.Endorse(ctx, &gateway.EndorseRequest{TransactionId: txID, ChannelId: channelName, ProposedTransaction: sp})
	if err != nil {
		return "endorse:" + status.Code(err).String(), 0
	}
	endorsed := time.Since(start)
	rec.mu.Lock()
	rec.endorse = append(rec.endorse, endorsed)
	rec.mu.Unlock()

	env := resp.GetPreparedTransaction()
	env.Signature, err = c.signer.Sign(env.GetPayload())
	Expect(err).NotTo(HaveOccurred())
	submitStart := time.Now()
	if _, err := c.gw.Submit(ctx, &gateway.SubmitRequest{TransactionId: txID, ChannelId: channelName, PreparedTransaction: env}); err != nil {
		return "submit:" + status.Code(err).String(), 0
	}
	submitted := time.Since(submitStart)
	rec.mu.Lock()
	rec.submit = append(rec.submit, submitted)
	rec.mu.Unlock()
	st, err := c.commitStatus(ctx, txID)
	if err != nil {
		return "status:" + status.Code(err).String(), 0
	}
	return st.GetResult().String(), time.Since(start)
}

func (c *client) commitStatus(ctx context.Context, txID string) (*gateway.CommitStatusResponse, error) {
	idBytes, err := c.signer.Serialize()
	Expect(err).NotTo(HaveOccurred())
	req, err := proto.Marshal(&gateway.CommitStatusRequest{ChannelId: channelName, Identity: idBytes, TransactionId: txID})
	Expect(err).NotTo(HaveOccurred())
	sig, err := c.signer.Sign(req)
	Expect(err).NotTo(HaveOccurred())
	return c.gw.CommitStatus(ctx, &gateway.SignedCommitStatusRequest{Request: req, Signature: sig})
}

// run drives the workload for duration and returns what its clients observed: closed
// loop (w.Rate 0: w.Clients clients, each sending its next transfer when the last
// one ends) or open loop (transfers arrive at w.Rate per second, at most w.Clients in
// flight). Every transfer is retried until it commits, as a closed-loop client does.
func run(clients []*client, w workload, prefix string, duration time.Duration, seed uint64) (*recorder, time.Duration) {
	rec := &recorder{attempts: map[string]int{}, deltas: map[string]int64{}, perClient: make([]int, w.Clients)}
	start := time.Now()
	deadline := start.Add(duration)
	ctx, cancel := context.WithTimeout(context.Background(), duration+2*time.Minute)
	defer cancel()
	next := func(rng *rand.Rand) *transfer {
		a := rng.IntN(w.Hot)
		b := (a + 1 + rng.IntN(w.Hot-1)) % w.Hot
		return &transfer{from: fmt.Sprintf("%s%d", prefix, a), to: fmt.Sprintf("%s%d", prefix, b), amount: 1 + rng.Int64N(100)}
	}
	var wg sync.WaitGroup
	if w.Rate <= 0 {
		for i := range w.Clients {
			wg.Go(func() {
				defer GinkgoRecover()
				c := clients[i%len(clients)]
				// one stream for the transfers and another for the retry jitter, so that
				// every system draws the same transfers whatever its retries
				rng := rand.New(rand.NewPCG(seed, uint64(i)))
				jitter := rand.New(rand.NewPCG(seed, uint64(i)|1<<32))
				for time.Now().Before(deadline) {
					untilDone(ctx, c, rec, next(rng), i, start, deadline, jitter)
				}
			})
		}
		wg.Wait()
		return rec, time.Since(start)
	}
	// open loop: one seeded stream draws the arrival gaps and the transfers, so every
	// system is offered the same transfers at the same instants
	rng := rand.New(rand.NewPCG(seed, 1<<40))
	inFlight := make(chan struct{}, w.Clients)
	at := start
	for i := 0; ; i++ {
		at = at.Add(time.Duration(rng.ExpFloat64() / w.Rate * float64(time.Second)))
		if !at.Before(deadline) || !time.Now().Before(deadline) {
			break
		}
		t := next(rng)
		time.Sleep(time.Until(at))
		rec.mu.Lock()
		rec.offered++
		rec.mu.Unlock()
		select {
		case inFlight <- struct{}{}:
		default:
			rec.mu.Lock()
			rec.dropped++
			rec.mu.Unlock()
			continue
		}
		wg.Go(func() {
			defer GinkgoRecover()
			defer func() { <-inFlight }()
			jitter := rand.New(rand.NewPCG(seed, uint64(i)|1<<33))
			untilDone(ctx, clients[i%len(clients)], rec, t, i%w.Clients, start, deadline, jitter)
		})
	}
	wg.Wait()
	return rec, time.Since(start)
}

// untilDone sends transfer t through c until it commits, maxAttempts attempts fail or
// the measured time ends, and records every attempt (slot: the client it counts for)
func untilDone(ctx context.Context, c *client, rec *recorder, t *transfer, slot int, start, deadline time.Time, jitter *rand.Rand) {
	opStart := time.Now()
	for attempt := 1; ; attempt++ {
		outcome, took := c.attempt(ctx, rec, t)
		now := time.Now()
		rec.mu.Lock()
		rec.attempts[outcome]++
		if outcome == peer.TxValidationCode_VALID.String() {
			rec.validAt = append(rec.validAt, now.Sub(start))
		} else {
			rec.failedAt = append(rec.failedAt, now.Sub(start))
		}
		switch {
		case outcome == peer.TxValidationCode_VALID.String():
			rec.apply(*t)
			if !now.After(deadline) {
				rec.valid++
				rec.perClient[slot]++
				rec.txs = append(rec.txs, took)
				rec.ops = append(rec.ops, now.Sub(opStart))
			}
		case strings.HasPrefix(outcome, "submit:"), strings.HasPrefix(outcome, "status:"):
			rec.ambiguous = append(rec.ambiguous, *t)
		}
		done := outcome == peer.TxValidationCode_VALID.String()
		switch {
		case done && now.After(deadline):
			rec.incomplete++ // completed, but after the measured time
			rec.unfinished = append(rec.unfinished, deadline.Sub(opStart))
		case !done && attempt == maxAttempts:
			rec.gaveUp++
			end := now
			if end.After(deadline) {
				end = deadline
			}
			rec.unfinished = append(rec.unfinished, end.Sub(opStart))
		case !done && now.After(deadline):
			rec.incomplete++
			rec.unfinished = append(rec.unfinished, deadline.Sub(opStart))
		}
		rec.mu.Unlock()
		if done || attempt == maxAttempts || now.After(deadline) {
			return
		}
		time.Sleep(retryDelay(attempt, jitter))
	}
}

// retryDelay is how long a client waits before trying a rejected transfer again: by
// default 1 to 20 ms of jitter (Fabric clients retry at once); VL_BENCH_BACKOFF=exp
// gives exponential backoff with full jitter, a uniform delay in [0, min(2 s,
// 10 ms * 2^(attempt-1))], the tuned client that contention favours for stock Fabric
func retryDelay(attempt int, jitter *rand.Rand) time.Duration {
	if os.Getenv("VL_BENCH_BACKOFF") == "exp" {
		ceiling := min(2*time.Second, 10*time.Millisecond<<min(attempt-1, 10))
		return time.Duration(jitter.Int64N(int64(ceiling) + 1))
	}
	return time.Duration(1+jitter.IntN(5*min(attempt, 4))) * time.Millisecond
}

var _ = Describe("Virtual Ledger benchmark", func() {
	var (
		mode     string
		testDir  string
		network  *nwo.Network
		orderer  *nwo.Orderer
		org1     *nwo.Peer
		orgPeers []*nwo.Peer // peer0 of every organisation; org1 sequences in the fixed mode
		nodes    *netNodes
		remote   *remoteHosts
	)

	BeforeEach(func() {
		mode = os.Getenv("VL_BENCH_MODE")
		if mode == "" {
			Skip("set VL_BENCH_MODE to vanilla or vl to run the benchmark")
		}
		Expect(mode).To(BeElementOf("vanilla", "vl", "vl-leased", "vl-raft"))
		if os.Getenv("VL_BENCH_FAILOVER") != "" {
			Skip("VL_BENCH_FAILOVER runs the failover benchmark instead")
		}

		var err error
		testDir, err = os.MkdirTemp("", "vlbench")
		Expect(err).NotTo(HaveOccurred())
		docker := dockerClient()

		config := baseConfig(orgCount())
		config.Profiles[0].Blocks = &nwo.Blocks{BatchTimeout: 1, MaxMessageCount: 100, AbsoluteMaxBytes: 98, PreferredMaxBytes: 512}
		withOrderers(config, ordererCount())
		remote = remoteFromEnv()
		network = nwo.New(config, testDir, docker, StartPort(), components)
		if remote != nil {
			remote.prepare(network)
		}
		network.GenerateConfigTree()
		if remote != nil {
			remote.confine(network)
		}
		// nwo writes whole seconds; set the batch timeout precisely
		configtx, err := os.ReadFile(network.ConfigTxConfigPath())
		Expect(err).NotTo(HaveOccurred())
		patched := strings.ReplaceAll(string(configtx), "BatchTimeout: 1s", "BatchTimeout: "+envOr("VL_BENCH_BATCH", "500ms"))
		Expect(os.WriteFile(network.ConfigTxConfigPath(), []byte(patched), 0o644)).To(Succeed())

		orgPeers = peer0s(network, orgCount())
		org1 = orgPeers[0]
		if os.Getenv("VL_BENCH_PROFILE") != "" {
			for _, p := range orgPeers {
				core := network.ReadPeerConfig(p)
				if core.Peer.ExtraProperties == nil {
					core.Peer.ExtraProperties = map[string]any{}
				}
				core.Peer.ExtraProperties["profile"] = map[string]any{
					"enabled":       true,
					"listenAddress": fmt.Sprintf("127.0.0.1:%d", network.PeerPort(p, nwo.ProfilePort)),
				}
				network.WritePeerConfig(p, core)
			}
		}
		if mode != "vanilla" {
			shards := map[string]any{channelName: []string{chaincode}}
			var candidates []map[string]any
			for _, p := range orgPeers {
				candidates = append(candidates, map[string]any{
					"address":         network.PeerAddress(p, nwo.ListenPort),
					"mspID":           network.Organization(p.Organization).MSPID,
					"tlsRootCertFile": filepath.Join(network.PeerLocalTLSDir(p), "ca.crt"),
					"signCertFile":    network.PeerCert(p),
				})
			}
			for _, p := range orgPeers {
				shardLog := map[string]any{
					"enabled": true, "shards": shards,
					// one client identity per organisation: do not let the per-creator
					// limit throttle the benchmark
					"reservationsPerSecond": 1000000, "reservationBurst": 1000000,
					"sequencer": map[string]any{"enabled": true},
				}
				switch {
				case mode == "vl-leased":
					delete(shardLog, "sequencer")
					shardLog["candidates"] = candidates
				case mode == "vl-raft":
					delete(shardLog, "sequencer")
					shardLog["candidates"] = candidates
					raftSettings(shardLog)
				case p != org1:
					shardLog["sequencer"] = map[string]any{
						"address":         network.PeerAddress(org1, nwo.ListenPort),
						"tlsRootCertFile": filepath.Join(network.PeerLocalTLSDir(org1), "ca.crt"),
					}
				}
				core := network.ReadPeerConfig(p)
				if core.Peer.ExtraProperties == nil {
					core.Peer.ExtraProperties = map[string]any{}
				}
				reserveRetries(shardLog)
				core.Peer.ExtraProperties["shardLog"] = shardLog
				network.WritePeerConfig(p, core)
			}
		}

		network.Bootstrap()
		chaincodeBinary := components.Build("github.com/hyperledger/fabric/integration/chaincode/bank/cmd")
		nodes = newNetNodes(network, remote)
		if remote != nil {
			chaincodeBinary = remote.ship(network, chaincodeBinary)
		}
		startNetwork(nodes, channelName)
		orderer = network.Orderers[0]
		network.VerifyMembership(network.PeersWithChannel(channelName), channelName)

		// both modes run at the V2_5 application capability; vl adds only its own
		capabilities := map[string]*common.Capability{"V2_5": {}}
		if mode != "vanilla" {
			capabilities["VL_SPECULATIVE_READS"] = &common.Capability{}
		}
		current := nwo.GetConfig(network, org1, orderer, channelName)
		updated := proto.Clone(current).(*common.Config)
		updated.ChannelGroup.Groups["Application"].Values["Capabilities"] = &common.ConfigValue{
			ModPolicy: "Admins",
			Value:     protoutil.MarshalOrPanic(&common.Capabilities{Capabilities: capabilities}),
		}
		nwo.UpdateConfig(network, orderer, channelName, current, updated, false, org1, nil, network.PeersWithChannel(channelName)...)

		nwo.DeployChaincode(network, channelName, orderer, nwo.Chaincode{
			Name:            chaincode,
			Version:         "0.0",
			Path:            chaincodeBinary,
			Lang:            "binary",
			PackageFile:     filepath.Join(testDir, "bank.tar.gz"),
			SignaturePolicy: endorsementPolicy(orgCount()),
			Sequence:        "1",
			Label:           "bank_label",
		})
	})

	AfterEach(func() {
		nodes.stop()
		nodes = nil
		if network != nil {
			network.Cleanup()
		}
		os.RemoveAll(testDir)
	})

	// balancesOn queries the balances of accounts on one peer
	balancesOn := func(p *nwo.Peer, accounts []string) map[string]int64 {
		args, err := json.Marshal(map[string]any{"Args": append([]string{"balances"}, accounts...)})
		Expect(err).NotTo(HaveOccurred())
		sess, err := network.PeerUserSession(p, "User1", commands.ChaincodeQuery{ChannelID: channelName, Name: chaincode, Ctor: string(args)})
		Expect(err).NotTo(HaveOccurred())
		Eventually(sess, network.EventuallyTimeout).Should(gexec.Exit(0))
		out := map[string]int64{}
		Expect(json.Unmarshal(sess.Out.Contents(), &out)).To(Succeed())
		return out
	}

	// commitHashesEqual checks that every organisation's peer0 computed the same commit hash for
	// their latest block, which covers every state update so far
	commitHashesEqual := func() bool {
		waitConverged(network, orgPeers, channelName)
		height := nwo.GetLedgerHeight(network, org1, channelName)
		var hashes [][]byte
		for _, p := range orgPeers {
			file := filepath.Join(testDir, fmt.Sprintf("%s-%d.block", p.ID(), height-1))
			sess, err := network.PeerAdminSession(p, commands.ChannelFetch{ChannelID: channelName, Block: strconv.Itoa(height - 1), OutputFile: file})
			Expect(err).NotTo(HaveOccurred())
			Eventually(sess, network.EventuallyTimeout).Should(gexec.Exit(0))
			block := nwo.UnmarshalBlockFromFile(file)
			md := &common.Metadata{}
			Expect(proto.Unmarshal(block.GetMetadata().GetMetadata()[common.BlockMetadataIndex_COMMIT_HASH], md)).To(Succeed())
			Expect(md.GetValue()).NotTo(BeEmpty())
			hashes = append(hashes, md.GetValue())
		}
		for _, h := range hashes[1:] {
			if string(h) != string(hashes[0]) {
				return false
			}
		}
		return true
	}

	It("measures goodput, latency and correctness under contention", func() {
		duration, err := time.ParseDuration(envOr("VL_BENCH_DURATION", "30s"))
		Expect(err).NotTo(HaveOccurred())
		workloads := defaultWorkloads()
		if v := os.Getenv("VL_BENCH_WORKLOADS"); v != "" {
			workloads = parseWorkloads(v)
		}
		var clients []*client
		for _, p := range orgPeers {
			clients = append(clients, &client{gw: gateway.NewGatewayClient(network.PeerClientConn(p)), signer: network.PeerUserSigner(p, "User1")})
		}

		By("warming up")
		run(clients, workload{Hot: 4096, Clients: 4}, "warmup-", 5*time.Second, 99)

		var results []result
		for i, w := range workloads {
			By(fmt.Sprintf("running workload %d: %d hot accounts, %d clients", i, w.Hot, w.Clients))
			prefix := fmt.Sprintf("w%d-", i)
			var profiles sync.WaitGroup
			if dir := os.Getenv("VL_BENCH_PROFILE"); dir != "" {
				for _, p := range orgPeers {
					profiles.Go(func() {
						defer GinkgoRecover()
						url := fmt.Sprintf("http://127.0.0.1:%d/debug/pprof/profile?seconds=%d", network.PeerPort(p, nwo.ProfilePort), max(1, int(duration.Seconds())-2))
						resp, err := http.Get(url) //nolint:gosec,noctx // a local test peer
						Expect(err).NotTo(HaveOccurred())
						defer resp.Body.Close()
						body, err := io.ReadAll(resp.Body)
						Expect(err).NotTo(HaveOccurred())
						Expect(os.WriteFile(filepath.Join(dir, fmt.Sprintf("%s-%s-hot%d-clients%d-rate%g.pprof", mode, p.ID(), w.Hot, w.Clients, w.Rate)), body, 0o644)).To(Succeed())
					})
				}
			}
			cpuBefore := nodes.cpu()
			seed := seedFor(w)
			rec, took := run(clients, w, prefix, duration, seed)
			profiles.Wait()
			cpuUsed := map[string]float64{}
			for node, v := range nodes.cpu() {
				cpuUsed[node] = v - cpuBefore[node]
			}

			By("resolving transactions whose submission failed")
			var mu sync.Mutex
			var wg sync.WaitGroup
			resolved := 0
			for _, t := range rec.ambiguous {
				wg.Go(func() {
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					if st, err := clients[0].commitStatus(ctx, t.txID); err == nil && st.GetResult() == peer.TxValidationCode_VALID {
						mu.Lock()
						rec.apply(t)
						resolved++
						mu.Unlock()
					}
				})
			}
			wg.Wait()

			By("checking every touched account on every organisation's peer")
			var accounts []string
			for a := range rec.deltas {
				accounts = append(accounts, a)
			}
			sort.Strings(accounts)
			waitConverged(network, orgPeers, channelName)
			correct, conserved := true, true
			for _, p := range orgPeers {
				got := balancesOn(p, accounts)
				var sum int64
				for _, a := range accounts {
					sum += got[a] - bank.InitialBalance
					if got[a] != bank.InitialBalance+rec.deltas[a] {
						correct = false
						GinkgoWriter.Printf("MISMATCH on %s: %s has %d, expected %d\n", p.ID(), a, got[a], bank.InitialBalance+rec.deltas[a])
					}
				}
				conserved = conserved && sum == 0
			}

			attempts, failed := 0, 0
			for outcome, n := range rec.attempts {
				attempts += n
				if outcome != peer.TxValidationCode_VALID.String() {
					failed += n
				}
			}
			res := result{
				Mode: mode, Label: os.Getenv("VL_BENCH_LABEL"), Batch: envOr("VL_BENCH_BATCH", "500ms"),
				ReserveRetries: os.Getenv("VL_BENCH_RESERVE_RETRIES"), Backoff: os.Getenv("VL_BENCH_BACKOFF"), Placement: placementOf(network, remote),
				Workload: w, Seed: seed, Seconds: took.Seconds(), Attempts: rec.attempts,
				Valid: rec.valid, Ops: len(rec.ops), GaveUp: rec.gaveUp, Incomplete: rec.incomplete,
				AbortRate: float64(failed) / float64(max(attempts, 1)),
				Fairness:  jain(rec.perClient), PerClient: rec.perClient,
				Offered: rec.offered, Dropped: rec.dropped,
				Goodput:        float64(rec.valid) / duration.Seconds(),
				OpLatency:      summarize(rec.ops),
				OpLatencyAll:   summarize(append(slices.Clone(rec.ops), rec.unfinished...)),
				TxLatency:      summarize(rec.txs),
				EndorseLatency: summarize(rec.endorse),
				SubmitLatency:  summarize(rec.submit),
				Accounts:       len(accounts), BalancesCorrect: correct, SumConserved: conserved,
				CommitHashesEqual: commitHashesEqual(),
				Ambiguous:         resolved,
				CPUSeconds:        cpuUsed,
				Timeline:          timeline(rec.validAt, duration),
				FailTimeline:      timeline(rec.failedAt, duration),
			}
			if w.Rate > 0 {
				// the open loop's slots are arrival buckets, not clients: no fairness
				res.Fairness, res.PerClient = 0, nil
			}
			results = append(results, res)
			GinkgoWriter.Printf("CPU %s hot=%d clients=%d %v\n", mode, w.Hot, w.Clients, cpuUsed)
			GinkgoWriter.Printf("RESULT %s hot=%d clients=%d rate=%.0f offered=%d dropped=%d goodput=%.1f tps valid=%d abort=%.2f fairness=%.2f incomplete=%d ops p50=%.0fms p99=%.0fms tx p50=%.0fms endorse p50=%.1fms submit p50=%.1fms attempts=%v correct=%t conserved=%t hashes=%t\n",
				mode, w.Hot, w.Clients, w.Rate, res.Offered, res.Dropped, res.Goodput, res.Valid, res.AbortRate, res.Fairness, res.Incomplete, res.OpLatency.P50, res.OpLatency.P99, res.TxLatency.P50, res.EndorseLatency.P50, res.SubmitLatency.P50, res.Attempts, correct, conserved, res.CommitHashesEqual)
			// written before the checks, so that a run whose checks fail keeps what
			// it measured and the checks' outcome
			if out := os.Getenv("VL_BENCH_OUT"); out != "" {
				payload, err := json.Marshal(results)
				Expect(err).NotTo(HaveOccurred())
				Expect(os.WriteFile(out, payload, 0o644)).To(Succeed())
			}
			Expect(correct).To(BeTrue(), "balances on every organisation's peer match the committed transfers")
			Expect(conserved).To(BeTrue(), "transfers conserve the total")
			Expect(res.CommitHashesEqual).To(BeTrue(), "every organisation's peer computed the same commit hash")
		}
	})
})
