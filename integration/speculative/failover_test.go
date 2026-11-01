/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package speculative

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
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
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// leaseDuration is the candidates' lease in the failover specs: short, so that
// a failover takes seconds
const leaseDuration = 2 * time.Second

var _ = Describe("Virtual Ledger elected shard leaders", func() {
	var (
		testDir        string
		network        *nwo.Network
		orderer        *nwo.Orderer
		candidates     []*nwo.Peer // Org1 peer0, Org1 peer1, Org2 peer0, in this order on every peer
		follower       *nwo.Peer   // Org2 peer1: not a candidate
		ordererProcess ifrit.Process
		peerProcesses  map[string]ifrit.Process
		peerRunners    map[string]*ginkgomon.Runner
		ctx            context.Context
		cancel         context.CancelFunc
		signer         *nwo.SigningIdentity
	)

	startPeer := func(p *nwo.Peer) {
		runner := network.PeerRunner(p)
		process := ifrit.Invoke(runner)
		Eventually(process.Ready(), network.EventuallyTimeout).Should(BeClosed())
		peerRunners[p.ID()], peerProcesses[p.ID()] = runner, process
	}

	BeforeEach(func() {
		var err error
		testDir, err = os.MkdirTemp("", "speculative-failover")
		Expect(err).NotTo(HaveOccurred())
		client, err := dcli.New(dcli.FromEnv)
		Expect(err).NotTo(HaveOccurred())

		config := nwo.BasicEtcdRaft()
		for _, org := range []string{"Org1", "Org2"} {
			config.Peers = append(config.Peers, &nwo.Peer{
				Name:         "peer1",
				Organization: org,
				Channels:     []*nwo.PeerChannel{{Name: channelName, Anchor: false}},
			})
		}
		network = nwo.New(config, testDir, client, StartPort(), components)
		network.GenerateConfigTree()

		candidates = []*nwo.Peer{network.Peer("Org1", "peer0"), network.Peer("Org1", "peer1"), network.Peer("Org2", "peer0")}
		follower = network.Peer("Org2", "peer1")
		var candidateList []map[string]any
		for _, p := range candidates {
			candidateList = append(candidateList, map[string]any{
				"address":         network.PeerAddress(p, nwo.ListenPort),
				"mspID":           network.Organization(p.Organization).MSPID,
				"tlsRootCertFile": filepath.Join(network.PeerLocalTLSDir(p), "ca.crt"),
			})
		}
		By("making three peers candidates for shard leadership and a fourth a follower")
		for _, p := range network.Peers {
			setShardLogConfig(network, p, map[string]any{
				"enabled":       true,
				"shards":        map[string]any{channelName: []string{shardChaincode}},
				"candidates":    candidateList,
				"leaseDuration": leaseDuration.String(),
				"retryDelay":    "200ms",
			})
		}

		network.Bootstrap()
		var ordererRunner *ginkgomon.Runner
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

		By("deploying the shard chaincode")
		nwo.DeployChaincode(network, channelName, orderer, nwo.Chaincode{
			Name:            shardChaincode,
			Version:         "0.0",
			Path:            components.Build("github.com/hyperledger/fabric/integration/chaincode/simple/cmd"),
			Lang:            "binary",
			PackageFile:     filepath.Join(testDir, shardChaincode+".tar.gz"),
			Ctor:            `{"Args":["init","a","100","b","200"]}`,
			SignaturePolicy: `AND ('Org1MSP.peer','Org2MSP.peer')`,
			Sequence:        "1",
			InitRequired:    true,
			Label:           shardChaincode + "_label",
		})

		ctx, cancel = context.WithTimeout(context.Background(), 2*network.EventuallyTimeout)
		signer = network.PeerUserSigner(candidates[0], "User1")
	})

	AfterEach(func() {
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

	running := func(p *nwo.Peer) bool { return peerProcesses[p.ID()] != nil }

	// leader asks the running candidates which candidate holds the shard's lease
	leader := func() *nwo.Peer {
		for _, p := range candidates {
			if !running(p) {
				continue
			}
			conn := network.PeerClientConn(p)
			resp, err := shardlogpb.NewShardLeaseClient(conn).Leader(ctx, &shardlogpb.LeaderRequest{Channel: channelName, Shard: shardChaincode})
			conn.Close()
			if err == nil && resp.GetLease() != nil {
				return candidates[resp.GetLease().GetHolder()]
			}
		}
		return nil
	}

	proposal := func(function string, args ...string) (*peer.SignedProposal, string) {
		creator, err := signer.Serialize()
		Expect(err).NotTo(HaveOccurred())
		ccArgs := [][]byte{[]byte(function)}
		for _, a := range args {
			ccArgs = append(ccArgs, []byte(a))
		}
		prop, txID, err := protoutil.CreateChaincodeProposal(common.HeaderType_ENDORSER_TRANSACTION, channelName, &peer.ChaincodeInvocationSpec{
			ChaincodeSpec: &peer.ChaincodeSpec{ChaincodeId: &peer.ChaincodeID{Name: shardChaincode}, Input: &peer.ChaincodeInput{Args: ccArgs}},
		}, creator)
		Expect(err).NotTo(HaveOccurred())
		sp, err := protoutil.GetSignedProposal(prop, signer)
		Expect(err).NotTo(HaveOccurred())
		return sp, txID
	}

	// endorse endorses a withdrawal of 1 from a through p's gateway and signs it
	endorse := func(gw gateway.GatewayClient) (*common.Envelope, string, error) {
		sp, txID := proposal("invoke", "a", "b", "1")
		resp, err := gw.Endorse(ctx, &gateway.EndorseRequest{TransactionId: txID, ChannelId: channelName, ProposedTransaction: sp})
		if err != nil {
			return nil, txID, err
		}
		env := resp.GetPreparedTransaction()
		env.Signature, err = signer.Sign(env.GetPayload())
		Expect(err).NotTo(HaveOccurred())
		return env, txID, nil
	}

	commitStatus := func(gw gateway.GatewayClient, txID string) peer.TxValidationCode {
		idBytes, err := signer.Serialize()
		Expect(err).NotTo(HaveOccurred())
		req, err := proto.Marshal(&gateway.CommitStatusRequest{ChannelId: channelName, Identity: idBytes, TransactionId: txID})
		Expect(err).NotTo(HaveOccurred())
		sig, err := signer.Sign(req)
		Expect(err).NotTo(HaveOccurred())
		resp, err := gw.CommitStatus(ctx, &gateway.SignedCommitStatusRequest{Request: req, Signature: sig})
		Expect(err).NotTo(HaveOccurred())
		return resp.GetResult()
	}

	query := func(p *nwo.Peer, key string) string {
		conn := network.PeerClientConn(p)
		defer conn.Close()
		sp, txID := proposal("query", key)
		resp, err := gateway.NewGatewayClient(conn).Evaluate(ctx, &gateway.EvaluateRequest{
			TransactionId: txID, ChannelId: channelName, ProposedTransaction: sp, TargetOrganizations: []string{network.Organization(p.Organization).MSPID},
		})
		Expect(err).NotTo(HaveOccurred())
		return string(resp.GetResult().GetPayload())
	}

	// commitChain endorses five withdrawals through p's gateway before submitting
	// any, then submits them and requires every one to be valid, which only
	// speculation through the shard leader makes possible
	commitChain := func(p *nwo.Peer) {
		conn := network.PeerClientConn(p)
		defer conn.Close()
		gw := gateway.NewGatewayClient(conn)
		var envelopes []*common.Envelope
		var txIDs []string
		for range chainLength {
			env, txID, err := endorse(gw)
			Expect(err).NotTo(HaveOccurred())
			envelopes = append(envelopes, env)
			txIDs = append(txIDs, txID)
		}
		for i, env := range envelopes {
			_, err := gw.Submit(ctx, &gateway.SubmitRequest{TransactionId: txIDs[i], ChannelId: channelName, PreparedTransaction: env})
			Expect(err).NotTo(HaveOccurred())
		}
		for _, txID := range txIDs {
			Expect(commitStatus(gw, txID)).To(Equal(peer.TxValidationCode_VALID), "transaction %s", txID)
		}
	}

	expectBalance := func(want int) {
		for _, p := range network.Peers {
			if running(p) {
				Eventually(func() string { return query(p, "a") }, network.EventuallyTimeout, 200*time.Millisecond).
					Should(Equal(strconv.Itoa(want)), "balance of a on %s", p.ID())
			}
		}
	}

	// expectSameCommitHash checks that every running peer computed the same commit
	// hash for the latest block, which covers every state update so far
	expectSameCommitHash := func() {
		var height int
		Eventually(func() bool {
			heights := map[int]bool{}
			for _, p := range network.Peers {
				if running(p) {
					height = nwo.GetLedgerHeight(network, p, channelName)
					heights[height] = true
				}
			}
			return len(heights) == 1
		}, network.EventuallyTimeout, 200*time.Millisecond).Should(BeTrue(), "running peers reach the same height")
		var hashes []string
		for _, p := range network.Peers {
			if !running(p) {
				continue
			}
			file := filepath.Join(testDir, fmt.Sprintf("%s-%d.block", p.ID(), height-1))
			sess, err := network.PeerAdminSession(p, commands.ChannelFetch{ChannelID: channelName, Block: strconv.Itoa(height - 1), OutputFile: file})
			Expect(err).NotTo(HaveOccurred())
			Eventually(sess, network.EventuallyTimeout).Should(gexec.Exit(0))
			md := &common.Metadata{}
			Expect(proto.Unmarshal(nwo.UnmarshalBlockFromFile(file).GetMetadata().GetMetadata()[common.BlockMetadataIndex_COMMIT_HASH], md)).To(Succeed())
			Expect(md.GetValue()).NotTo(BeEmpty())
			hashes = append(hashes, string(md.GetValue()))
		}
		for _, h := range hashes {
			Expect(h).To(Equal(hashes[0]), "commit hash of block %d", height-1)
		}
	}

	It("elects a leader among the candidates and replaces it when it crashes", func() {
		By("waiting for the candidates to elect a shard leader")
		var first *nwo.Peer
		Eventually(func() *nwo.Peer { first = leader(); return first }, network.EventuallyTimeout, 100*time.Millisecond).ShouldNot(BeNil())
		GinkgoWriter.Printf("shard leader: %s\n", first.ID())

		By("committing a chain of five withdrawals through the follower's gateway")
		commitChain(follower)
		balance := 100 - chainLength
		expectBalance(balance)

		By("killing the leader while a client keeps submitting through the follower's gateway")
		conn := network.PeerClientConn(follower)
		defer conn.Close()
		gw := gateway.NewGatewayClient(conn)
		peerProcesses[first.ID()].Signal(syscall.SIGKILL)
		Eventually(peerProcesses[first.ID()].Wait(), network.EventuallyTimeout).Should(Receive())
		delete(peerProcesses, first.ID())
		killed := time.Now()

		var next *nwo.Peer
		var failover time.Duration
		valid, invalid, endorseErrors, submitErrors := 0, 0, 0, 0
		for time.Since(killed) < 6*leaseDuration {
			if next == nil {
				if l := leader(); l != nil && l != first {
					next, failover = l, time.Since(killed)
				}
			}
			env, txID, err := endorse(gw)
			if err != nil {
				endorseErrors++
				GinkgoWriter.Printf("%5.1fs endorse: %s\n", time.Since(killed).Seconds(), status.Convert(err).Message())
				continue
			}
			if _, err := gw.Submit(ctx, &gateway.SubmitRequest{TransactionId: txID, ChannelId: channelName, PreparedTransaction: env}); err != nil {
				submitErrors++
				GinkgoWriter.Printf("%5.1fs submit: %s\n", time.Since(killed).Seconds(), status.Convert(err).Message())
				continue
			}
			if code := commitStatus(gw, txID); code == peer.TxValidationCode_VALID {
				valid++
			} else {
				invalid++
				GinkgoWriter.Printf("%5.1fs committed %s\n", time.Since(killed).Seconds(), code)
			}
		}
		GinkgoWriter.Printf("new leader %v after %s; during %s: %d valid, %d invalid, %d endorsement errors, %d submit errors\n",
			next, failover, 6*leaseDuration, valid, invalid, endorseErrors, submitErrors)
		Expect(next).NotTo(BeNil(), "a new leader")
		Expect(failover).To(BeNumerically("<", 2*leaseDuration+time.Second), "the new leader took too long")
		Expect(valid).To(BeNumerically(">", 0))
		Expect(submitErrors).To(BeZero(), "a submission falls back to the normal path instead of failing")
		balance -= valid
		expectBalance(balance)
		expectSameCommitHash()

		By("committing a chain of five withdrawals with the new leader")
		commitChain(follower)
		balance -= chainLength
		expectBalance(balance)

		By("restarting the killed peer, which rejoins without taking the shard back")
		startPeer(first)
		network.VerifyMembership(network.PeersWithChannel(channelName), channelName, shardChaincode)
		Consistently(leader, 3*leaseDuration, 200*time.Millisecond).Should(Equal(next))
		Expect(peerRunners[first.ID()].Err()).NotTo(gbytes.Say("Leading shard"))

		By("committing a chain of five withdrawals through the restarted peer's gateway")
		// its replica follows the new leader, so the chain is speculated there too
		commitChain(first)
		balance -= chainLength
		expectBalance(balance)
		expectSameCommitHash()
	})
})
