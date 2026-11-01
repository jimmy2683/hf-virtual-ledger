/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package vlbench

import (
	"context"
	"encoding/json/v2"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/hyperledger/fabric-protos-go-apiv2/common"
	"github.com/hyperledger/fabric-protos-go-apiv2/gateway"
	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"github.com/hyperledger/fabric/integration/chaincode/bank"
	"github.com/hyperledger/fabric/integration/nwo"
	"github.com/hyperledger/fabric/integration/nwo/commands"
	"github.com/hyperledger/fabric/protoutil"
	dcli "github.com/moby/moby/client"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gexec"
	"github.com/tedsuo/ifrit"
	ginkgomon "github.com/tedsuo/ifrit/ginkgomon_v2"
	"google.golang.org/protobuf/proto"
)

// The failover benchmark runs when VL_BENCH_FAILOVER is set, with VL_BENCH_MODE
// vanilla or vl-leased. Four peers: Org1 peer0 and peer1 and Org2 peer0 are the
// shard leader candidates, and every client uses the gateway of Org2 peer1, which
// is not one. One peer is killed during the run: the shard leader (vl-leased) or
// Org1 peer0 (vanilla).
//
//	VL_BENCH_DURATION  measured time (default 60s)
//	VL_BENCH_KILL_AT   when the peer is killed (default 20s)
//	VL_BENCH_LEASE     the candidates' lease (default 5s)
//	VL_BENCH_WORKLOADS one workload (default hot=16,clients=32)
var _ = Describe("Virtual Ledger failover benchmark", func() {
	var (
		mode           string
		testDir        string
		network        *nwo.Network
		orderer        *nwo.Orderer
		candidates     []*nwo.Peer
		follower       *nwo.Peer
		ordererProcess ifrit.Process
		peerProcesses  map[string]ifrit.Process
		peerRunners    map[string]*ginkgomon.Runner
	)

	BeforeEach(func() {
		mode = os.Getenv("VL_BENCH_MODE")
		if mode == "" || os.Getenv("VL_BENCH_FAILOVER") == "" {
			Skip("set VL_BENCH_FAILOVER and VL_BENCH_MODE to run the failover benchmark")
		}
		Expect(mode).To(BeElementOf("vanilla", "vl-leased"))

		var err error
		testDir, err = os.MkdirTemp("", "vlbench-failover")
		Expect(err).NotTo(HaveOccurred())
		docker, err := dcli.New(dcli.FromEnv)
		Expect(err).NotTo(HaveOccurred())

		config := nwo.BasicEtcdRaft()
		config.Profiles[0].Blocks = &nwo.Blocks{BatchTimeout: 1, MaxMessageCount: 100, AbsoluteMaxBytes: 98, PreferredMaxBytes: 512}
		for _, org := range []string{"Org1", "Org2"} {
			config.Peers = append(config.Peers, &nwo.Peer{
				Name:         "peer1",
				Organization: org,
				Channels:     []*nwo.PeerChannel{{Name: channelName, Anchor: false}},
			})
		}
		network = nwo.New(config, testDir, docker, StartPort(), components)
		network.GenerateConfigTree()
		configtx, err := os.ReadFile(network.ConfigTxConfigPath())
		Expect(err).NotTo(HaveOccurred())
		patched := strings.ReplaceAll(string(configtx), "BatchTimeout: 1s", "BatchTimeout: "+envOr("VL_BENCH_BATCH", "500ms"))
		Expect(os.WriteFile(network.ConfigTxConfigPath(), []byte(patched), 0o644)).To(Succeed())

		candidates = []*nwo.Peer{network.Peer("Org1", "peer0"), network.Peer("Org1", "peer1"), network.Peer("Org2", "peer0")}
		follower = network.Peer("Org2", "peer1")
		if mode == "vl-leased" {
			var list []map[string]any
			for _, p := range candidates {
				list = append(list, map[string]any{
					"address":         network.PeerAddress(p, nwo.ListenPort),
					"mspID":           network.Organization(p.Organization).MSPID,
					"tlsRootCertFile": filepath.Join(network.PeerLocalTLSDir(p), "ca.crt"),
				})
			}
			for _, p := range network.Peers {
				core := network.ReadPeerConfig(p)
				if core.Peer.ExtraProperties == nil {
					core.Peer.ExtraProperties = map[string]any{}
				}
				core.Peer.ExtraProperties["shardLog"] = map[string]any{
					"enabled": true, "shards": map[string]any{channelName: []string{chaincode}}, "retryDelay": "200ms",
					"reservationsPerSecond": 1000000, "reservationBurst": 1000000,
					"candidates": list, "leaseDuration": envOr("VL_BENCH_LEASE", "5s"),
				}
				network.WritePeerConfig(p, core)
			}
		}

		network.Bootstrap()
		var ordererRunner *ginkgomon.Runner
		ordererRunner, ordererProcess = network.StartOrderer("orderer")
		peerProcesses, peerRunners = map[string]ifrit.Process{}, map[string]*ginkgomon.Runner{}
		for _, p := range network.Peers {
			runner := network.PeerRunner(p)
			process := ifrit.Invoke(runner)
			Eventually(process.Ready(), network.EventuallyTimeout).Should(BeClosed())
			peerRunners[p.ID()], peerProcesses[p.ID()] = runner, process
		}
		orderer = network.Orderer("orderer")
		nwo.JoinOrdererJoinPeersAppChannel(network, channelName, orderer, ordererRunner)
		network.VerifyMembership(network.PeersWithChannel(channelName), channelName)

		capabilities := map[string]*common.Capability{"V2_5": {}}
		if mode != "vanilla" {
			capabilities["VL_SPECULATIVE_READS"] = &common.Capability{}
		}
		current := nwo.GetConfig(network, follower, orderer, channelName)
		updated := proto.Clone(current).(*common.Config)
		updated.ChannelGroup.Groups["Application"].Values["Capabilities"] = &common.ConfigValue{
			ModPolicy: "Admins",
			Value:     protoutil.MarshalOrPanic(&common.Capabilities{Capabilities: capabilities}),
		}
		nwo.UpdateConfig(network, orderer, channelName, current, updated, false, follower, nil, network.PeersWithChannel(channelName)...)

		nwo.DeployChaincode(network, channelName, orderer, nwo.Chaincode{
			Name:            chaincode,
			Version:         "0.0",
			Path:            components.Build("github.com/hyperledger/fabric/integration/chaincode/bank/cmd"),
			Lang:            "binary",
			PackageFile:     filepath.Join(testDir, "bank.tar.gz"),
			SignaturePolicy: `AND ('Org1MSP.peer','Org2MSP.peer')`,
			Sequence:        "1",
			Label:           "bank_label",
		})
	})

	AfterEach(func() {
		for _, process := range peerProcesses {
			process.Signal(syscall.SIGTERM)
			Eventually(process.Wait(), network.EventuallyTimeout).Should(Receive())
		}
		if ordererProcess != nil {
			ordererProcess.Signal(syscall.SIGTERM)
			Eventually(ordererProcess.Wait(), network.EventuallyTimeout).Should(Receive())
		}
		if network != nil {
			network.Cleanup()
		}
		os.RemoveAll(testDir)
	})

	// leads counts each peer's "Leading shard" log lines: a peer logs one each
	// time it begins to lead the shard
	leads := func() map[string]int {
		out := map[string]int{}
		for _, p := range candidates {
			if r := peerRunners[p.ID()]; r != nil {
				out[p.ID()] = strings.Count(string(r.Err().Contents()), "Leading shard")
			}
		}
		return out
	}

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

	It("measures goodput across a crash of the shard leader", func() {
		duration, err := time.ParseDuration(envOr("VL_BENCH_DURATION", "60s"))
		Expect(err).NotTo(HaveOccurred())
		killAt, err := time.ParseDuration(envOr("VL_BENCH_KILL_AT", "20s"))
		Expect(err).NotTo(HaveOccurred())
		w := workload{Hot: 16, Clients: 32}
		if v := os.Getenv("VL_BENCH_WORKLOADS"); v != "" {
			w = parseWorkloads(v)[0]
		}
		clients := []*client{{gw: gateway.NewGatewayClient(network.PeerClientConn(follower)), signer: network.PeerUserSigner(follower, "User1")}}

		By("warming up")
		run(clients, workload{Hot: 4096, Clients: 4}, "warmup-", 5*time.Second, 99)

		victim := network.Peer("Org1", "peer0")
		if mode == "vl-leased" {
			var leaders []string
			for id, n := range leads() {
				if n > 0 {
					leaders = append(leaders, id)
				}
			}
			Expect(leaders).To(HaveLen(1), "one candidate has led the shard since the start")
			for _, p := range candidates {
				if p.ID() == leaders[0] {
					victim = p
				}
			}
		}
		before := leads()

		var res result
		var mu sync.Mutex
		start := time.Now()
		go func() {
			defer GinkgoRecover()
			time.Sleep(killAt)
			By("killing " + victim.ID())
			peerProcesses[victim.ID()].Signal(syscall.SIGKILL)
			mu.Lock()
			res.Killed, res.KilledAt = victim.ID(), time.Since(start).Seconds()
			mu.Unlock()
			if mode != "vl-leased" {
				return
			}
			for time.Since(start) < duration {
				for id, n := range leads() {
					if id != victim.ID() && n > before[id] {
						mu.Lock()
						res.NewLeader, res.NewLeaderAt = id, time.Since(start).Seconds()
						mu.Unlock()
						return
					}
				}
				time.Sleep(20 * time.Millisecond)
			}
		}()
		rec, took := run(clients, w, "f-", duration, 1)
		Eventually(peerProcesses[victim.ID()].Wait(), network.EventuallyTimeout).Should(Receive())
		delete(peerProcesses, victim.ID())

		By("resolving transactions whose submission failed")
		for _, t := range rec.ambiguous {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			if st, err := clients[0].commitStatus(ctx, t.txID); err == nil && st.GetResult() == peer.TxValidationCode_VALID {
				rec.apply(t)
				res.Ambiguous++
			}
			cancel()
		}

		By("checking every touched account on every surviving peer")
		var accounts []string
		for a := range rec.deltas {
			accounts = append(accounts, a)
		}
		sort.Strings(accounts)
		correct, conserved := true, true
		for _, p := range network.Peers {
			if p == victim {
				continue
			}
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
		mu.Lock()
		res.Mode, res.Label, res.Batch = mode, os.Getenv("VL_BENCH_LABEL"), envOr("VL_BENCH_BATCH", "500ms")
		res.Workload, res.Seconds, res.Attempts = w, took.Seconds(), rec.attempts
		res.Valid, res.Ops, res.GaveUp, res.Incomplete = rec.valid, len(rec.ops), rec.gaveUp, rec.incomplete
		res.AbortRate = float64(failed) / float64(max(attempts, 1))
		res.Fairness, res.PerClient = jain(rec.perClient), rec.perClient
		res.Goodput = float64(rec.valid) / duration.Seconds()
		res.OpLatency, res.TxLatency = summarize(rec.ops), summarize(rec.txs)
		res.EndorseLatency, res.SubmitLatency = summarize(rec.endorse), summarize(rec.submit)
		res.Accounts, res.BalancesCorrect, res.SumConserved = len(accounts), correct, conserved
		res.Timeline, res.FailTimeline = timeline(rec.validAt, duration), timeline(rec.failedAt, duration)
		mu.Unlock()
		GinkgoWriter.Printf("FAILOVER %s killed=%s at %.1fs new leader=%s at %.1fs goodput=%.1f tps attempts=%v correct=%t conserved=%t\ntimeline=%v\nfailures=%v\n",
			mode, res.Killed, res.KilledAt, res.NewLeader, res.NewLeaderAt, res.Goodput, res.Attempts, correct, conserved, res.Timeline, res.FailTimeline)
		Expect(correct).To(BeTrue(), "balances on every surviving peer match the committed transfers")
		Expect(conserved).To(BeTrue(), "transfers conserve the total")
		if mode == "vl-leased" {
			Expect(res.NewLeader).NotTo(BeEmpty(), "another candidate leads the shard")
		}
		if out := os.Getenv("VL_BENCH_OUT"); out != "" {
			payload, err := json.Marshal([]result{res})
			Expect(err).NotTo(HaveOccurred())
			Expect(os.WriteFile(out, payload, 0o644)).To(Succeed())
		}
	})
})
