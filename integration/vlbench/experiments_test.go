/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package vlbench

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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
	ginkgomon "github.com/tedsuo/ifrit/ginkgomon_v2"
	"google.golang.org/protobuf/proto"
)

// The experiment suite runs the project's experiment list: a fixed number of
// transactions, a share of which depend on each other, sent by a number of client
// threads, against stock Fabric or the Virtual Ledger with a shard-sequencer
// cluster of a given size. It runs only when VL_EXP_SYSTEM is set:
//
//	VL_EXP_SYSTEM   vanilla (Fabric as is), vl (shard log and capability on, the
//	                shard leader elected among VL_EXP_CLUSTER candidates with leases)
//	                or vl-raft (the same candidates form a Raft group that
//	                replicates the shard log; VL_BENCH_RAFT_TICK and
//	                VL_BENCH_RAFT_ELECTION set its tick and election timeout)
//	VL_EXP_CLUSTER  size of the shard-sequencer cluster: the number of peers that
//	                are lease candidates for the shard (default 3; vl only)
//	VL_EXP_PEERS    peers per organisation (default 2); every peer endorses, commits
//	                and, under vl, replicates the shard log
//	VL_EXP_POINTS   semicolon-separated points, each txs=<n>,dep=<percent>,
//	                threads=<n>,retry=<0|1>[,hot=<n>] (default one point:
//	                txs=1000,dep=40,threads=32,retry=1)
//	VL_EXP_OUT      JSON file the results are written to
//	VL_EXP_LABEL    free text stored with the results
//	VL_EXP_SEED     seed of the transaction mix (default 1); points use seed+index
//	VL_BENCH_BATCH  orderer batch timeout (default 500ms); blocks hold up to 100 transactions
//	VL_BENCH_RESERVE_RETRIES  as for the main benchmark
//
// A dependent transaction moves money out of one of `hot` shared accounts
// (default 4) into an account of its own, so dependent transactions read and
// write the same keys; an independent one moves money between two accounts of its
// own and conflicts with nothing. With retry=1 every transaction is retried until
// it commits (at most expMaxAttempts attempts); with retry=0 it is sent once and
// either commits or aborts.

const expMaxAttempts = 500

type expPoint struct {
	Txs     int  `json:"txs"`
	Dep     int  `json:"dependency_pct"`
	Threads int  `json:"threads"`
	Retry   bool `json:"retry"`
	Hot     int  `json:"hot"`
}

type expResult struct {
	System  string `json:"system"`
	Cluster int    `json:"cluster"` // 0 for vanilla
	Peers   int    `json:"peers"`
	Label   string `json:"label"`
	// the clients' retry policy: "" (1-20 ms jitter) or "exp" (VL_BENCH_BACKOFF)
	Backoff string `json:"backoff,omitempty"`
	Batch   string `json:"batch_timeout"`
	// peer.shardLog.reserveConflictRetries, when the run set it
	ReserveRetries string `json:"reserve_retries,omitempty"`
	// where the nodes ran (always set; a single machine has no remote nodes)
	Placement *placement `json:"placement,omitempty"`
	Point     expPoint   `json:"point"`
	Seed      uint64     `json:"seed"`

	Makespan   float64 `json:"makespan_s"`     // first attempt to last outcome
	Committed  int     `json:"committed"`      // transactions that committed
	Aborted    int     `json:"aborted"`        // retry=0: did not commit; retry=1: gave up
	Throughput float64 `json:"throughput_tps"` // committed / makespan
	// failed attempts per transaction (retry=1: rejections before the commit)
	RejectsPerTx      float64        `json:"rejects_per_tx"`
	DepRejectsPerTx   float64        `json:"dep_rejects_per_tx"`
	IndepRejectsPerTx float64        `json:"indep_rejects_per_tx"`
	Attempts          map[string]int `json:"attempts"` // outcome of every attempt
	Dependent         int            `json:"dependent"`
	// retry=1: first attempt to valid commit; retry=0: response time of committed
	// transactions
	CommitLatency      latency `json:"commit_latency"`
	DepCommitLatency   latency `json:"dep_commit_latency"`
	IndepCommitLatency latency `json:"indep_commit_latency"`
	// retry=0: response time of every transaction, and of the aborted ones
	ResponseAll   latency `json:"response_all"`
	ResponseAbort latency `json:"response_abort"`
	// correctness, checked on every peer
	Accounts          int                `json:"accounts_checked"`
	BalancesCorrect   bool               `json:"balances_correct"`
	SumConserved      bool               `json:"sum_conserved"`
	CommitHashesEqual bool               `json:"commit_hashes_equal"`
	Ambiguous         int                `json:"ambiguous_resolved"`
	CPUSeconds        map[string]float64 `json:"cpu_seconds"`
}

func parsePoints(s string) []expPoint {
	var out []expPoint
	for p := range strings.SplitSeq(s, ";") {
		if strings.TrimSpace(p) == "" {
			continue
		}
		pt := expPoint{Txs: 1000, Dep: 40, Threads: 32, Retry: true, Hot: 4}
		for kv := range strings.SplitSeq(p, ",") {
			k, v, ok := strings.Cut(strings.TrimSpace(kv), "=")
			Expect(ok).To(BeTrue(), "point %q", p)
			n, err := strconv.Atoi(v)
			Expect(err).NotTo(HaveOccurred(), "point %q", p)
			switch k {
			case "txs":
				pt.Txs = n
			case "dep":
				pt.Dep = n
			case "threads":
				pt.Threads = n
			case "retry":
				pt.Retry = n != 0
			case "hot":
				pt.Hot = n
			default:
				Fail("unknown point key " + k)
			}
		}
		Expect(pt.Txs).To(BeNumerically(">=", 1))
		Expect(pt.Dep).To(BeNumerically("<=", 100))
		Expect(pt.Threads).To(BeNumerically(">=", 1))
		Expect(pt.Hot).To(BeNumerically(">=", 1))
		out = append(out, pt)
	}
	return out
}

// expTx is one transaction of a point and what happened to it
type expTx struct {
	t         transfer
	dependent bool
	attempts  int
	committed bool
	latency   time.Duration // to the commit (or, retry=0, to the outcome)
	end       time.Time
}

// expTransactions generates the transactions of a point
func expTransactions(p expPoint, prefix string, seed uint64) []*expTx {
	rng := rand.New(rand.NewPCG(seed, 7))
	txs := make([]*expTx, p.Txs)
	for i := range txs {
		tx := &expTx{dependent: rng.IntN(100) < p.Dep}
		if tx.dependent {
			tx.t = transfer{from: fmt.Sprintf("%shot%d", prefix, rng.IntN(p.Hot)), to: fmt.Sprintf("%sc%d", prefix, i)}
		} else {
			tx.t = transfer{from: fmt.Sprintf("%sa%d", prefix, i), to: fmt.Sprintf("%sb%d", prefix, i)}
		}
		tx.t.amount = 1 + rng.Int64N(100)
		txs[i] = tx
	}
	return txs
}

// runPoint sends the transactions with p.Threads client threads, each taking the
// next transaction when it is done with its last
func runPoint(clients []*client, p expPoint, txs []*expTx, seed uint64) (*recorder, time.Time, time.Time) {
	rec := &recorder{attempts: map[string]int{}, deltas: map[string]int64{}}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Hour)
	defer cancel()
	var next atomic.Int64
	start := time.Now()
	var wg sync.WaitGroup
	for g := range p.Threads {
		wg.Go(func() {
			defer GinkgoRecover()
			c := clients[g%len(clients)]
			rng := rand.New(rand.NewPCG(seed, uint64(g)+1000))
			for {
				i := next.Add(1) - 1
				if i >= int64(len(txs)) {
					return
				}
				tx := txs[i]
				first := time.Now()
				for attempt := 1; ; attempt++ {
					outcome, _ := c.attempt(ctx, rec, &tx.t)
					now := time.Now()
					valid := outcome == peer.TxValidationCode_VALID.String()
					rec.mu.Lock()
					rec.attempts[outcome]++
					tx.attempts = attempt
					if valid {
						rec.apply(tx.t)
					} else if strings.HasPrefix(outcome, "submit:") || strings.HasPrefix(outcome, "status:") {
						rec.ambiguous = append(rec.ambiguous, tx.t)
					}
					rec.mu.Unlock()
					if valid || !p.Retry || attempt == expMaxAttempts {
						tx.committed, tx.latency, tx.end = valid, now.Sub(first), now
						break
					}
					time.Sleep(retryDelay(attempt, rng))
				}
			}
		})
	}
	wg.Wait()
	end := start
	for _, tx := range txs {
		if tx.end.After(end) {
			end = tx.end
		}
	}
	return rec, start, end
}

var _ = Describe("Virtual Ledger experiments", func() {
	var (
		system      string
		cluster     int
		testDir     string
		network     *nwo.Network
		orderer     *nwo.Orderer
		gateways    []*nwo.Peer
		candidates  []*nwo.Peer
		nodes       *netNodes
		remote      *remoteHosts
		peerRunners map[string]*ginkgomon.Runner
	)

	BeforeEach(func() {
		system = os.Getenv("VL_EXP_SYSTEM")
		if system == "" {
			Skip("set VL_EXP_SYSTEM to vanilla, vl or vl-raft to run the experiments")
		}
		Expect(system).To(BeElementOf("vanilla", "vl", "vl-raft"))
		var err error
		cluster, err = strconv.Atoi(envOr("VL_EXP_CLUSTER", "3"))
		Expect(err).NotTo(HaveOccurred())
		perOrg, err := strconv.Atoi(envOr("VL_EXP_PEERS", "2"))
		Expect(err).NotTo(HaveOccurred())
		Expect(perOrg).To(BeNumerically(">=", 1))
		if system == "vanilla" {
			cluster = 0
		} else {
			Expect(cluster).To(BeNumerically(">=", 1))
			Expect(cluster).To(BeNumerically("<=", orgCount()*perOrg), "every candidate is a peer")
		}

		testDir, err = os.MkdirTemp("", "vlexp")
		Expect(err).NotTo(HaveOccurred())
		docker := dockerClient()

		orgs := orgCount()
		config := baseConfig(orgs)
		config.Profiles[0].Blocks = &nwo.Blocks{BatchTimeout: 1, MaxMessageCount: 100, AbsoluteMaxBytes: 98, PreferredMaxBytes: 512}
		withOrderers(config, ordererCount())
		remote = remoteFromEnv()
		for i := 1; i < perOrg; i++ {
			for _, org := range orgNames(orgs) {
				config.Peers = append(config.Peers, &nwo.Peer{
					Name:         fmt.Sprintf("peer%d", i),
					Organization: org,
					Channels:     []*nwo.PeerChannel{{Name: channelName, Anchor: false}},
				})
			}
		}
		network = nwo.New(config, testDir, docker, StartPort(), components)
		if remote != nil {
			remote.prepare(network)
		}
		network.GenerateConfigTree()
		if remote != nil {
			remote.confine(network)
		}
		configtx, err := os.ReadFile(network.ConfigTxConfigPath())
		Expect(err).NotTo(HaveOccurred())
		patched := strings.ReplaceAll(string(configtx), "BatchTimeout: 1s", "BatchTimeout: "+envOr("VL_BENCH_BATCH", "500ms"))
		Expect(os.WriteFile(network.ConfigTxConfigPath(), []byte(patched), 0o644)).To(Succeed())

		gateways = peer0s(network, orgs)
		// candidates alternate between the organisations: Org1 peer0, Org2 peer0
		// (, Org3 peer0), Org1 peer1, ...
		candidates = nil
		for i := 0; len(candidates) < cluster; i++ {
			for _, org := range orgNames(orgs) {
				if len(candidates) < cluster {
					candidates = append(candidates, network.Peer(org, fmt.Sprintf("peer%d", i)))
				}
			}
		}
		if system != "vanilla" {
			var list []map[string]any
			for _, p := range candidates {
				list = append(list, map[string]any{
					"address":         network.PeerAddress(p, nwo.ListenPort),
					"mspID":           network.Organization(p.Organization).MSPID,
					"tlsRootCertFile": filepath.Join(network.PeerLocalTLSDir(p), "ca.crt"),
					"signCertFile":    network.PeerCert(p),
				})
			}
			for _, p := range network.Peers {
				core := network.ReadPeerConfig(p)
				if core.Peer.ExtraProperties == nil {
					core.Peer.ExtraProperties = map[string]any{}
				}
				shardLog := map[string]any{
					"enabled": true, "shards": map[string]any{channelName: []string{chaincode}},
					// one client identity per organisation: do not let the per-creator
					// limit throttle the experiment
					"reservationsPerSecond": 1000000, "reservationBurst": 1000000,
					"candidates": list, "leaseDuration": envOr("VL_BENCH_LEASE", "5s"),
				}
				reserveRetries(shardLog)
				if system == "vl-raft" {
					raftSettings(shardLog)
				}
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
		peerRunners = nodes.runners
		orderer = network.Orderers[0]
		network.VerifyMembership(network.PeersWithChannel(channelName), channelName)

		capabilities := map[string]*common.Capability{"V2_5": {}}
		if system != "vanilla" {
			capabilities["VL_SPECULATIVE_READS"] = &common.Capability{}
		}
		current := nwo.GetConfig(network, gateways[0], orderer, channelName)
		updated := proto.Clone(current).(*common.Config)
		updated.ChannelGroup.Groups["Application"].Values["Capabilities"] = &common.ConfigValue{
			ModPolicy: "Admins",
			Value:     protoutil.MarshalOrPanic(&common.Capabilities{Capabilities: capabilities}),
		}
		nwo.UpdateConfig(network, orderer, channelName, current, updated, false, gateways[0], nil, network.PeersWithChannel(channelName)...)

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

		if system != "vanilla" {
			By("waiting for a candidate to lead the shard")
			Eventually(func() int {
				n := 0
				for _, p := range candidates {
					n += nodes.count(p.ID(), "Leading shard")
				}
				return n
			}, network.EventuallyTimeout).Should(BeNumerically(">=", 1))
		}
	})

	AfterEach(func() {
		nodes.stop()
		nodes = nil
		if network != nil {
			network.Cleanup()
		}
		os.RemoveAll(testDir)
	})

	// balancesOn queries the balances of accounts on one peer, in chunks
	balancesOn := func(p *nwo.Peer, accounts []string) map[string]int64 {
		out := map[string]int64{}
		for start := 0; start < len(accounts); start += 500 {
			chunk := accounts[start:min(start+500, len(accounts))]
			args, err := json.Marshal(map[string]any{"Args": append([]string{"balances"}, chunk...)})
			Expect(err).NotTo(HaveOccurred())
			sess, err := network.PeerUserSession(p, "User1", commands.ChaincodeQuery{ChannelID: channelName, Name: chaincode, Ctor: string(args)})
			Expect(err).NotTo(HaveOccurred())
			Eventually(sess, network.EventuallyTimeout).Should(gexec.Exit(0))
			part := map[string]int64{}
			Expect(json.Unmarshal(sess.Out.Contents(), &part)).To(Succeed())
			for k, v := range part {
				out[k] = v
			}
		}
		return out
	}

	// commitHashesEqual waits for every peer to reach the same height and checks
	// that all computed the same commit hash for the latest block
	commitHashesEqual := func() bool {
		height := nwo.GetLedgerHeight(network, gateways[0], channelName)
		for _, p := range network.Peers {
			Eventually(func() int { return nwo.GetLedgerHeight(network, p, channelName) }, network.EventuallyTimeout).
				Should(BeNumerically(">=", height))
		}
		var first []byte
		equal := true
		for i, p := range network.Peers {
			file := filepath.Join(testDir, fmt.Sprintf("%s-%d.block", p.ID(), height-1))
			sess, err := network.PeerAdminSession(p, commands.ChannelFetch{ChannelID: channelName, Block: strconv.Itoa(height - 1), OutputFile: file})
			Expect(err).NotTo(HaveOccurred())
			Eventually(sess, network.EventuallyTimeout).Should(gexec.Exit(0))
			block := nwo.UnmarshalBlockFromFile(file)
			md := &common.Metadata{}
			Expect(proto.Unmarshal(block.GetMetadata().GetMetadata()[common.BlockMetadataIndex_COMMIT_HASH], md)).To(Succeed())
			Expect(md.GetValue()).NotTo(BeEmpty())
			if i == 0 {
				first = md.GetValue()
			} else if string(md.GetValue()) != string(first) {
				equal = false
			}
		}
		return equal
	}

	It("runs the experiment points", func() {
		if dir := os.Getenv("VL_EXP_SERVE"); dir != "" {
			serveForExternalLoad(dir, system, cluster, network, gateways, candidates, peerRunners)
			return
		}
		points := parsePoints(envOr("VL_EXP_POINTS", "txs=1000,dep=40,threads=32,retry=1"))
		seed, err := strconv.ParseUint(envOr("VL_EXP_SEED", "1"), 10, 64)
		Expect(err).NotTo(HaveOccurred())
		var clients []*client
		for _, p := range gateways {
			clients = append(clients, &client{gw: gateway.NewGatewayClient(network.PeerClientConn(p)), signer: network.PeerUserSigner(p, "User1")})
		}

		By("warming up")
		run(clients, workload{Hot: 4096, Clients: 4}, "warmup-", 5*time.Second, 99)

		var results []expResult
		for i, p := range points {
			By(fmt.Sprintf("point %d: %+v", i, p))
			prefix := fmt.Sprintf("s%d-p%d-", seed, i)
			txs := expTransactions(p, prefix, seed+uint64(i))
			cpuBefore := nodes.cpu()
			rec, start, end := runPoint(clients, p, txs, seed+uint64(i))
			cpuUsed := map[string]float64{}
			for node, v := range nodes.cpu() {
				cpuUsed[node] = v - cpuBefore[node]
			}

			By("resolving transactions whose submission failed")
			resolved := 0
			var mu sync.Mutex
			var wg sync.WaitGroup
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

			By("checking every touched account on every peer")
			var accounts []string
			for a := range rec.deltas {
				accounts = append(accounts, a)
			}
			sort.Strings(accounts)
			waitConverged(network, network.Peers, channelName)
			correct, conserved := true, true
			for _, pr := range network.Peers {
				got := balancesOn(pr, accounts)
				var sum int64
				for _, a := range accounts {
					sum += got[a] - bank.InitialBalance
					if got[a] != bank.InitialBalance+rec.deltas[a] {
						correct = false
						GinkgoWriter.Printf("MISMATCH on %s: %s has %d, expected %d\n", pr.ID(), a, got[a], bank.InitialBalance+rec.deltas[a])
					}
				}
				conserved = conserved && sum == 0
			}

			var commitLat, depLat, indepLat, all, aborts []time.Duration
			committed, aborted, dependent := 0, 0, 0
			var rejects, depRejects, indepRejects int
			for _, tx := range txs {
				failed := tx.attempts
				if tx.committed {
					failed--
				}
				rejects += failed
				if tx.dependent {
					dependent++
					depRejects += failed
				} else {
					indepRejects += failed
				}
				all = append(all, tx.latency)
				if tx.committed {
					committed++
					commitLat = append(commitLat, tx.latency)
					if tx.dependent {
						depLat = append(depLat, tx.latency)
					} else {
						indepLat = append(indepLat, tx.latency)
					}
				} else {
					aborted++
					aborts = append(aborts, tx.latency)
				}
			}
			makespan := end.Sub(start).Seconds()
			res := expResult{
				System: system, Cluster: cluster, Peers: len(network.Peers), Label: os.Getenv("VL_EXP_LABEL"),
				Placement: placementOf(network, remote),
				Backoff:   os.Getenv("VL_BENCH_BACKOFF"),
				Batch:     envOr("VL_BENCH_BATCH", "500ms"), Point: p, Seed: seed + uint64(i),
				ReserveRetries: os.Getenv("VL_BENCH_RESERVE_RETRIES"),
				Makespan:       makespan, Committed: committed, Aborted: aborted,
				Throughput:        float64(committed) / max(makespan, 1e-9),
				RejectsPerTx:      float64(rejects) / float64(len(txs)),
				DepRejectsPerTx:   float64(depRejects) / float64(max(dependent, 1)),
				IndepRejectsPerTx: float64(indepRejects) / float64(max(len(txs)-dependent, 1)),
				Attempts:          rec.attempts, Dependent: dependent,
				CommitLatency: summarize(commitLat), DepCommitLatency: summarize(depLat), IndepCommitLatency: summarize(indepLat),
				ResponseAll: summarize(all), ResponseAbort: summarize(aborts),
				Accounts: len(accounts), BalancesCorrect: correct, SumConserved: conserved,
				CommitHashesEqual: commitHashesEqual(), Ambiguous: resolved, CPUSeconds: cpuUsed,
			}
			results = append(results, res)
			GinkgoWriter.Printf("EXP %s cluster=%d peers=%d txs=%d dep=%d threads=%d retry=%t: makespan=%.1fs committed=%d aborted=%d tput=%.1f/s rejects/tx=%.2f commit mean=%.0fms p99=%.0fms all mean=%.0fms abort mean=%.0fms attempts=%v correct=%t conserved=%t hashes=%t\n",
				system, cluster, res.Peers, p.Txs, p.Dep, p.Threads, p.Retry, makespan, committed, aborted, res.Throughput, res.RejectsPerTx,
				res.CommitLatency.Mean, res.CommitLatency.P99, res.ResponseAll.Mean, res.ResponseAbort.Mean, rec.attempts, correct, conserved, res.CommitHashesEqual)
			// written after every point, and before its checks, so that a long run
			// keeps what it measured and a failed check is recorded, not lost
			if out := os.Getenv("VL_EXP_OUT"); out != "" {
				payload, err := json.Marshal(results)
				Expect(err).NotTo(HaveOccurred())
				Expect(os.WriteFile(out, payload, 0o644)).To(Succeed())
			}
			Expect(correct).To(BeTrue(), "balances on every peer match the committed transfers")
			Expect(conserved).To(BeTrue(), "transfers conserve the total")
			Expect(res.CommitHashesEqual).To(BeTrue(), "every peer computed the same commit hash")
		}
	})
})
