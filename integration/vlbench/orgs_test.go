/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package vlbench

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/hyperledger/fabric/integration/nwo"
	. "github.com/onsi/gomega"
)

// Number of peer organisations. VL_ORGS (2, the default, or 3) sets it; with 3, Org3
// joins the channel, endorses every transaction (the policy names every organisation),
// hosts a gateway and its peers are sequencer candidates like the others'.

func orgCount() int {
	n, err := strconv.Atoi(envOr("VL_ORGS", "2"))
	Expect(err).NotTo(HaveOccurred(), "VL_ORGS")
	Expect(n).To(BeElementOf(2, 3), "VL_ORGS is 2 or 3")
	return n
}

func orgNames(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("Org%d", i+1)
	}
	return out
}

// baseConfig is nwo's network of n organisations with one peer each and a Raft orderer
func baseConfig(n int) *nwo.Config {
	if n == 3 {
		config := nwo.ThreeOrgEtcdRaft()
		// nwo's three-organisation network leaves Org3 without node OUs, so its peers are
		// not "peer" members and a policy naming Org3MSP.peer could never be met; Org1 and
		// Org2 have them
		for _, o := range config.Organizations {
			if o.Name == "Org3" {
				o.EnableNodeOUs = true
			}
		}
		return config
	}
	return nwo.BasicEtcdRaft()
}

// endorsementPolicy requires a peer of every organisation
func endorsementPolicy(n int) string {
	var parts []string
	for _, org := range orgNames(n) {
		parts = append(parts, "'"+org+"MSP.peer'")
	}
	return "AND (" + strings.Join(parts, ",") + ")"
}

// peer0s returns the first peer of every organisation
func peer0s(network *nwo.Network, n int) []*nwo.Peer {
	var out []*nwo.Peer
	for _, org := range orgNames(n) {
		out = append(out, network.Peer(org, "peer0"))
	}
	return out
}
