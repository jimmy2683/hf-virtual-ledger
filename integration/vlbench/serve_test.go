/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package vlbench

import (
	"encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/hyperledger/fabric/integration/nwo"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/tedsuo/ifrit/ginkgomon_v2"
)

// serveForExternalLoad keeps the network running for load generators on another machine
// (VL_EXP_SERVE=<dir>): it writes <dir>/ready.json with what a client needs (gateway and peer
// ports, a client identity per organisation, the TLS CA bundle, the shard leader), then waits
// until <dir>/done exists, at most VL_EXP_SERVE_TIMEOUT (default 3h). The load generators reach
// the ports through forward tunnels of their own SSH connection, so nothing listens beyond
// this machine's loopback.
func serveForExternalLoad(dir, system string, cluster int, network *nwo.Network, gateways, candidates []*nwo.Peer, runners map[string]*ginkgomon_v2.Runner) {
	type gw struct {
		ID    string `json:"id"`
		Port  uint16 `json:"port"`
		MSPID string `json:"msp_id"`
		Cert  string `json:"cert"`
		Key   string `json:"key"`
	}
	type peerPort struct {
		ID   string `json:"id"`
		Port uint16 `json:"port"`
	}
	ready := struct {
		System    string     `json:"system"`
		Cluster   int        `json:"cluster"`
		Root      string     `json:"root"`
		Channel   string     `json:"channel"`
		Chaincode string     `json:"chaincode"`
		TLSCA     string     `json:"tls_ca"`
		Leader    string     `json:"leader,omitempty"`
		Gateways  []gw       `json:"gateways"`
		Peers     []peerPort `json:"peers"`
	}{System: system, Cluster: cluster, Root: network.RootDir, Channel: channelName, Chaincode: chaincode, TLSCA: network.CACertsBundlePath()}
	for _, p := range gateways {
		ready.Gateways = append(ready.Gateways, gw{ID: p.ID(), Port: network.PeerPort(p, nwo.ListenPort),
			MSPID: network.Organization(p.Organization).MSPID, Cert: network.PeerUserCert(p, "User1"), Key: network.PeerUserKey(p, "User1")})
	}
	for _, p := range network.Peers {
		ready.Peers = append(ready.Peers, peerPort{ID: p.ID(), Port: network.PeerPort(p, nwo.ListenPort)})
	}
	for _, p := range candidates {
		if r := runners[p.ID()]; r != nil && strings.Contains(string(r.Err().Contents()), "Leading shard") {
			ready.Leader = p.ID()
		}
	}
	Expect(os.MkdirAll(dir, 0o755)).To(Succeed())
	payload, err := json.Marshal(ready)
	Expect(err).NotTo(HaveOccurred())
	Expect(os.WriteFile(filepath.Join(dir, "ready.json.tmp"), payload, 0o644)).To(Succeed())
	Expect(os.Rename(filepath.Join(dir, "ready.json.tmp"), filepath.Join(dir, "ready.json"))).To(Succeed())
	timeout, err := time.ParseDuration(envOr("VL_EXP_SERVE_TIMEOUT", "3h"))
	Expect(err).NotTo(HaveOccurred())
	By(fmt.Sprintf("serving the network to external load generators until %s exists", filepath.Join(dir, "done")))
	Eventually(func() bool {
		_, err := os.Stat(filepath.Join(dir, "done"))
		return err == nil
	}, timeout, 2*time.Second).Should(BeTrue())
}
