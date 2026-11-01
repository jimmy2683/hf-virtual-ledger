/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package speculative

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/hyperledger/fabric-protos-go-apiv2/common"
	"github.com/hyperledger/fabric-protos-go-apiv2/gateway"
	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"github.com/hyperledger/fabric/integration/nwo"
	"github.com/hyperledger/fabric/integration/nwo/commands"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/hyperledger/fabric/protoutil"
	dcli "github.com/moby/moby/client"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gbytes"
	"github.com/onsi/gomega/gexec"
	"github.com/tedsuo/ifrit"
	ginkgomon "github.com/tedsuo/ifrit/ginkgomon_v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	channelName     = "testchannel"
	shardChaincode  = "bankcc"  // a speculated shard
	plainChaincode  = "plaincc" // the same chaincode, not a shard
	chainLength     = 5
	withdrawPerStep = 1
)

// enableSpeculativeReads sets the application capabilities to V2_5 and
// VL_SPECULATIVE_READS (nwo.EnableCapabilities can only set one)
func enableSpeculativeReads(network *nwo.Network, orderer *nwo.Orderer, peers ...*nwo.Peer) {
	config := nwo.GetConfig(network, peers[0], orderer, channelName)
	updated := proto.Clone(config).(*common.Config)
	updated.ChannelGroup.Groups["Application"].Values["Capabilities"] = &common.ConfigValue{
		ModPolicy: "Admins",
		Value: protoutil.MarshalOrPanic(&common.Capabilities{Capabilities: map[string]*common.Capability{
			"V2_5":                 {},
			"VL_SPECULATIVE_READS": {},
		}}),
	}
	nwo.UpdateConfig(network, orderer, channelName, config, updated, false, peers[0], nil, peers...)
}

func setShardLogConfig(network *nwo.Network, p *nwo.Peer, shardLog map[string]any) {
	core := network.ReadPeerConfig(p)
	if core.Peer.ExtraProperties == nil {
		core.Peer.ExtraProperties = map[string]any{}
	}
	core.Peer.ExtraProperties["shardLog"] = shardLog
	network.WritePeerConfig(p, core)
}

var _ = Describe("Virtual Ledger speculative reads", func() {
	var (
		testDir              string
		network              *nwo.Network
		orderer              *nwo.Orderer
		org1Peer0, org2Peer0 *nwo.Peer
		ordererRunner        *ginkgomon.Runner
		ordererProcess       ifrit.Process
		peerProcesses        map[string]ifrit.Process
		peerRunners          map[string]*ginkgomon.Runner
		conn                 *grpc.ClientConn
		gatewayClient        gateway.GatewayClient
		ctx                  context.Context
		cancel               context.CancelFunc
		signer               *nwo.SigningIdentity
		blocks               *nwo.Blocks // block cutting; nil is the nwo default of one transaction per block
		reservationTTL       string      // the sequencer's reservation TTL; empty is the default
		viewRetention        string      // the sequencer's view retention; empty is the default
	)

	BeforeEach(func() {
		blocks = nil
		reservationTTL = ""
		viewRetention = ""
	})

	startPeer := func(p *nwo.Peer) {
		runner := network.PeerRunner(p)
		process := ifrit.Invoke(runner)
		Eventually(process.Ready(), network.EventuallyTimeout).Should(BeClosed())
		peerRunners[p.ID()], peerProcesses[p.ID()] = runner, process
	}

	stopPeer := func(p *nwo.Peer) {
		process := peerProcesses[p.ID()]
		process.Signal(syscall.SIGTERM)
		Eventually(process.Wait(), network.EventuallyTimeout).Should(Receive())
		delete(peerProcesses, p.ID())
	}

	JustBeforeEach(func() {
		var err error
		testDir, err = os.MkdirTemp("", "speculative")
		Expect(err).NotTo(HaveOccurred())
		client, err := dcli.New(dcli.FromEnv)
		Expect(err).NotTo(HaveOccurred())

		config := nwo.BasicEtcdRaft()
		config.Profiles[0].Blocks = blocks
		network = nwo.New(config, testDir, client, StartPort(), components)
		network.GenerateConfigTree()

		org1Peer0 = network.Peer("Org1", "peer0")
		org2Peer0 = network.Peer("Org2", "peer0")
		shards := map[string]any{channelName: []string{shardChaincode}}
		By("making Org1's peer the shard log sequencer and Org2's peer a replica")
		sequencerConfig := map[string]any{
			"enabled":    true,
			"shards":     shards,
			"sequencer":  map[string]any{"enabled": true},
			"retryDelay": "200ms",
		}
		if reservationTTL != "" {
			sequencerConfig["reservationTTL"] = reservationTTL
		}
		if viewRetention != "" {
			sequencerConfig["viewRetention"] = viewRetention
		}
		setShardLogConfig(network, org1Peer0, sequencerConfig)
		setShardLogConfig(network, org2Peer0, map[string]any{
			"enabled": true,
			"shards":  shards,
			"sequencer": map[string]any{
				"address":         network.PeerAddress(org1Peer0, nwo.ListenPort),
				"tlsRootCertFile": filepath.Join(network.PeerLocalTLSDir(org1Peer0), "ca.crt"),
			},
			"retryDelay": "200ms",
		})

		network.Bootstrap()
		ordererRunner, ordererProcess = network.StartOrderer("orderer")
		peerProcesses, peerRunners = map[string]ifrit.Process{}, map[string]*ginkgomon.Runner{}
		for _, p := range network.Peers {
			startPeer(p)
		}
		orderer = network.Orderer("orderer")
		nwo.JoinOrdererJoinPeersAppChannel(network, channelName, orderer, ordererRunner)
		network.VerifyMembership(network.PeersWithChannel(channelName), channelName)

		By("enabling the V2_5 and VL_SPECULATIVE_READS capabilities")
		enableSpeculativeReads(network, orderer, network.PeersWithChannel(channelName)...)

		By("deploying the same chaincode as a shard and as an ordinary chaincode")
		for _, name := range []string{shardChaincode, plainChaincode} {
			nwo.DeployChaincode(network, channelName, orderer, nwo.Chaincode{
				Name:            name,
				Version:         "0.0",
				Path:            components.Build("github.com/hyperledger/fabric/integration/chaincode/simple/cmd"),
				Lang:            "binary",
				PackageFile:     filepath.Join(testDir, name+".tar.gz"),
				Ctor:            `{"Args":["init","a","100","b","200"]}`,
				SignaturePolicy: `AND ('Org1MSP.peer','Org2MSP.peer')`,
				Sequence:        "1",
				InitRequired:    true,
				Label:           name + "_label",
			})
		}

		conn = network.PeerClientConn(org1Peer0)
		gatewayClient = gateway.NewGatewayClient(conn)
		ctx, cancel = context.WithTimeout(context.Background(), network.EventuallyTimeout)
		signer = network.PeerUserSigner(org1Peer0, "User1")
	})

	AfterEach(func() {
		if conn != nil {
			conn.Close()
		}
		if cancel != nil {
			cancel()
		}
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

	proposal := func(chaincode, function string, args ...string) (*peer.SignedProposal, string) {
		creator, err := signer.Serialize()
		Expect(err).NotTo(HaveOccurred())
		ccArgs := [][]byte{[]byte(function)}
		for _, a := range args {
			ccArgs = append(ccArgs, []byte(a))
		}
		prop, txID, err := protoutil.CreateChaincodeProposal(common.HeaderType_ENDORSER_TRANSACTION, channelName, &peer.ChaincodeInvocationSpec{
			ChaincodeSpec: &peer.ChaincodeSpec{ChaincodeId: &peer.ChaincodeID{Name: chaincode}, Input: &peer.ChaincodeInput{Args: ccArgs}},
		}, creator)
		Expect(err).NotTo(HaveOccurred())
		sp, err := protoutil.GetSignedProposal(prop, signer)
		Expect(err).NotTo(HaveOccurred())
		return sp, txID
	}

	// endorseChain endorses n withdrawals from a before any of them is submitted
	endorseChain := func(chaincode string, n int) ([]*common.Envelope, []string) {
		var envelopes []*common.Envelope
		var txIDs []string
		for range n {
			sp, txID := proposal(chaincode, "invoke", "a", "b", "1")
			resp, err := gatewayClient.Endorse(ctx, &gateway.EndorseRequest{TransactionId: txID, ChannelId: channelName, ProposedTransaction: sp})
			Expect(err).NotTo(HaveOccurred())
			env := resp.GetPreparedTransaction()
			env.Signature, err = signer.Sign(env.GetPayload())
			Expect(err).NotTo(HaveOccurred())
			envelopes = append(envelopes, env)
			txIDs = append(txIDs, txID)
		}
		return envelopes, txIDs
	}

	submitAll := func(envelopes []*common.Envelope, txIDs []string) {
		for i, env := range envelopes {
			_, err := gatewayClient.Submit(ctx, &gateway.SubmitRequest{TransactionId: txIDs[i], ChannelId: channelName, PreparedTransaction: env})
			Expect(err).NotTo(HaveOccurred())
		}
	}

	commitStatus := func(txID string) *gateway.CommitStatusResponse {
		idBytes, err := signer.Serialize()
		Expect(err).NotTo(HaveOccurred())
		req, err := proto.Marshal(&gateway.CommitStatusRequest{ChannelId: channelName, Identity: idBytes, TransactionId: txID})
		Expect(err).NotTo(HaveOccurred())
		sig, err := signer.Sign(req)
		Expect(err).NotTo(HaveOccurred())
		status, err := gatewayClient.CommitStatus(ctx, &gateway.SignedCommitStatusRequest{Request: req, Signature: sig})
		Expect(err).NotTo(HaveOccurred())
		return status
	}

	// logIndex returns the index of the last entry of the shard's log, as the
	// sequencer reports it
	logIndex := func() uint64 {
		sp, _ := proposal(shardChaincode, "query", "a")
		spBytes, err := proto.Marshal(sp)
		Expect(err).NotTo(HaveOccurred())
		resp, err := shardlogpb.NewShardLogClient(conn).CurrentIndex(ctx, &shardlogpb.CurrentIndexRequest{
			Channel: channelName, Shard: shardChaincode, SignedProposal: spBytes,
		})
		Expect(err).NotTo(HaveOccurred())
		return resp.GetPosition().GetIndex()
	}

	// outOfLogWithdraw commits a withdrawal from a with the peer CLI, which calls
	// the endorsers and the orderer directly: a write the shard log never sees
	outOfLogWithdraw := func(amount string) {
		sess, err := network.PeerUserSession(org1Peer0, "User1", commands.ChaincodeInvoke{
			ChannelID: channelName,
			Orderer:   network.OrdererAddress(orderer, nwo.ListenPort),
			Name:      shardChaincode,
			Ctor:      `{"Args":["invoke","a","b","` + amount + `"]}`,
			PeerAddresses: []string{
				network.PeerAddress(org1Peer0, nwo.ListenPort),
				network.PeerAddress(org2Peer0, nwo.ListenPort),
			},
			WaitForEvent: true,
		})
		Expect(err).NotTo(HaveOccurred())
		Eventually(sess, network.EventuallyTimeout).Should(gexec.Exit(0))
	}

	query := func(chaincode, key string) string {
		sp, txID := proposal(chaincode, "query", key)
		resp, err := gatewayClient.Evaluate(ctx, &gateway.EvaluateRequest{TransactionId: txID, ChannelId: channelName, ProposedTransaction: sp})
		Expect(err).NotTo(HaveOccurred())
		return string(resp.GetResult().GetPayload())
	}

	// commitChain endorses a chain of withdrawals from the shard before submitting
	// any, submits them, checks that all commit, and returns the number of
	// chained transactions in each block
	commitChain := func() map[uint64]int {
		By("endorsing five withdrawals from the same account before submitting any")
		envelopes, txIDs := endorseChain(shardChaincode, chainLength)

		By("checking each endorsement read the previous one's uncommitted write")
		for i, env := range envelopes {
			action, err := protoutil.GetActionFromEnvelopeMsg(env)
			Expect(err).NotTo(HaveOccurred())
			Expect(action.GetResponse().GetStatus()).To(Equal(int32(200)), "transaction %d", i)
		}

		By("submitting them; the shard log submits parents before children")
		submitAll(envelopes, txIDs)

		By("checking that every transaction is valid")
		perBlock := map[uint64]int{}
		for _, txID := range txIDs {
			status := commitStatus(txID)
			Expect(status.GetResult()).To(Equal(peer.TxValidationCode_VALID), "transaction %s", txID)
			perBlock[status.GetBlockNumber()]++
		}
		GinkgoWriter.Printf("%d chained transactions committed in %d block(s): %v\n", chainLength, len(perBlock), perBlock)

		Expect(query(shardChaincode, "a")).To(Equal("95"))
		Expect(query(shardChaincode, "b")).To(Equal("205"))
		return perBlock
	}

	It("commits a chain of hot-key transactions endorsed before any of them commits", func() {
		// one transaction per block: every child's parent committed in an
		// earlier block (rule b)
		Expect(commitChain()).To(HaveLen(chainLength))
	})

	When("blocks hold several transactions", func() {
		BeforeEach(func() {
			blocks = &nwo.Blocks{BatchTimeout: 3, MaxMessageCount: 10, AbsoluteMaxBytes: 98, PreferredMaxBytes: 512}
		})

		It("commits children in the same block as their parents", func() {
			// rule (a): the parent is earlier in the same block
			sharing := 0
			for _, n := range commitChain() {
				if n > 1 {
					sharing += n
				}
			}
			Expect(sharing).To(BeNumerically(">", 1), "at least one block holds a parent and its child")
		})
	})

	It("recovers when a producer fails at commit", func() {
		By("endorsing a withdrawal through the shard log")
		envelopes, txIDs := endorseChain(shardChaincode, 1)

		By("committing a conflicting withdrawal outside the shard log")
		outOfLogWithdraw("10")
		Expect(query(shardChaincode, "a")).To(Equal("90"))

		By("submitting the reserved withdrawal, which fails at commit")
		submitAll(envelopes, txIDs)
		Expect(commitStatus(txIDs[0]).GetResult()).To(Equal(peer.TxValidationCode_MVCC_READ_CONFLICT))

		By("waiting for the sequencer to drop it")
		Eventually(logIndex, network.EventuallyTimeout, 100*time.Millisecond).Should(BeEquivalentTo(2))

		By("checking that the next transaction no longer reads the failed write")
		envelopes, txIDs = endorseChain(shardChaincode, 1)
		submitAll(envelopes, txIDs)
		Expect(commitStatus(txIDs[0]).GetResult()).To(Equal(peer.TxValidationCode_VALID))
		Expect(query(shardChaincode, "a")).To(Equal("89"))
	})

	It("reads from the ledger once a producer has committed", func() {
		By("committing a withdrawal through the shard log")
		envelopes, txIDs := endorseChain(shardChaincode, 1)
		submitAll(envelopes, txIDs)
		Expect(commitStatus(txIDs[0]).GetResult()).To(Equal(peer.TxValidationCode_VALID))
		Eventually(logIndex, network.EventuallyTimeout, 100*time.Millisecond).Should(BeEquivalentTo(2), "a commit entry follows the reservation")

		By("committing a withdrawal outside the shard log")
		outOfLogWithdraw("10")
		Expect(query(shardChaincode, "a")).To(Equal("89"))

		By("checking that the next transaction reads the ledger, not the committed producer")
		envelopes, txIDs = endorseChain(shardChaincode, 1)
		submitAll(envelopes, txIDs)
		Expect(commitStatus(txIDs[0]).GetResult()).To(Equal(peer.TxValidationCode_VALID))
		Expect(query(shardChaincode, "a")).To(Equal("88"))
	})

	When("reservations expire quickly", func() {
		BeforeEach(func() {
			reservationTTL = "2s"
		})

		It("drops a reservation that is never submitted", func() {
			By("endorsing a withdrawal and not submitting it")
			abandoned, abandonedIDs := endorseChain(shardChaincode, 1)

			By("waiting for the reservation to expire")
			Eventually(logIndex, network.EventuallyTimeout, 100*time.Millisecond).Should(BeEquivalentTo(2))

			By("checking that the next transaction does not depend on it")
			envelopes, txIDs := endorseChain(shardChaincode, 1)
			submitAll(envelopes, txIDs)
			Expect(commitStatus(txIDs[0]).GetResult()).To(Equal(peer.TxValidationCode_VALID))
			Expect(query(shardChaincode, "a")).To(Equal("99"))

			By("checking that the expired transaction can no longer be submitted")
			_, err := gatewayClient.Submit(ctx, &gateway.SubmitRequest{TransactionId: abandonedIDs[0], ChannelId: channelName, PreparedTransaction: abandoned[0]})
			Expect(status.Code(err)).To(Equal(codes.Aborted), "%v", err)
		})
	})

	When("log positions are retained briefly", func() {
		BeforeEach(func() {
			viewRetention = "3s"
			reservationTTL = "60s"
		})

		It("lets a restarted replica rejoin from a snapshot that carries a reservation", func() {
			By("committing a withdrawal through the shard log")
			envelopes, txIDs := endorseChain(shardChaincode, 1)
			submitAll(envelopes, txIDs)
			Expect(commitStatus(txIDs[0]).GetResult()).To(Equal(peer.TxValidationCode_VALID))

			By("endorsing a withdrawal and holding it")
			held, heldIDs := endorseChain(shardChaincode, 1)

			By("waiting until the horizon passes the held reservation")
			// reserve, commit, reserve, then a horizon at each of the two tails
			Eventually(logIndex, network.EventuallyTimeout, 200*time.Millisecond).Should(BeEquivalentTo(5))
			Consistently(logIndex, 3*time.Second, 200*time.Millisecond).Should(BeEquivalentTo(5), "an idle log stops appending horizons")

			By("restarting Org2's peer, whose replica must start from a snapshot")
			stopPeer(org2Peer0)
			startPeer(org2Peer0)
			Eventually(peerRunners[org2Peer0.ID()].Err(), network.EventuallyTimeout).Should(gbytes.Say(`Shard log replica restored from a snapshot.*reservations=1`))
			network.VerifyMembership(network.PeersWithChannel(channelName), channelName, shardChaincode)

			By("endorsing a withdrawal that reads the held one's write on both organisations")
			envelopes, txIDs = endorseChain(shardChaincode, 1)

			By("submitting both")
			submitAll(held, heldIDs)
			submitAll(envelopes, txIDs)
			Expect(commitStatus(heldIDs[0]).GetResult()).To(Equal(peer.TxValidationCode_VALID))
			Expect(commitStatus(txIDs[0]).GetResult()).To(Equal(peer.TxValidationCode_VALID))
			Expect(query(shardChaincode, "a")).To(Equal("97"))
		})
	})

	It("conflicts as stock Fabric does for a chaincode that is not a shard", func() {
		envelopes, txIDs := endorseChain(plainChaincode, chainLength)
		submitAll(envelopes, txIDs)

		valid := 0
		for _, txID := range txIDs {
			status := commitStatus(txID)
			switch status.GetResult() {
			case peer.TxValidationCode_VALID:
				valid++
			default:
				Expect(status.GetResult()).To(Equal(peer.TxValidationCode_MVCC_READ_CONFLICT))
			}
		}
		Expect(valid).To(Equal(1), "only one of transactions that read the same committed version can commit")
		Expect(query(plainChaincode, "a")).To(Equal("99"))
	})
})
