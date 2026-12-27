/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package vlbench

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/hyperledger/fabric-lib-go/common/flogging"
	"github.com/hyperledger/fabric/integration"
	"github.com/hyperledger/fabric/integration/nwo"
	dcli "github.com/moby/moby/client"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestVLBench(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Virtual Ledger Benchmark Suite")
}

var (
	buildServer *nwo.BuildServer
	components  *nwo.Components
)

var _ = SynchronizedBeforeSuite(func() []byte {
	// VL_BENCH_BUILD_SERVER: the address of a build server already running (one
	// started with VL_BENCH_SERVE_BUILDS), so that processes running at the same time
	// share one set of binaries
	if addr := os.Getenv("VL_BENCH_BUILD_SERVER"); addr != "" {
		components = &nwo.Components{ServerAddress: addr}
	} else {
		buildServer = nwo.NewBuildServer()
		buildServer.Serve()
		components = buildServer.Components()
	}
	if os.Getenv("VL_BENCH_SERVE_BUILDS") != "" {
		// build everything the benchmarks use, print the address, and serve until killed
		for _, b := range []string{"cmd/peer", "cmd/orderer", "cmd/configtxgen", "cmd/cryptogen", "cmd/osnadmin", "cmd/discover", "integration/chaincode/bank/cmd"} {
			components.Build("github.com/hyperledger/fabric/" + b)
		}
		fmt.Printf("BUILD_SERVER %s\n", components.ServerAddress)
		select {}
	}
	payload, err := json.Marshal(components)
	Expect(err).NotTo(HaveOccurred())

	return payload
}, func(payload []byte) {
	err := json.Unmarshal(payload, &components)
	Expect(err).NotTo(HaveOccurred())

	flogging.SetWriter(GinkgoWriter)
})

var _ = SynchronizedAfterSuite(func() {
}, func() {
	if buildServer != nil {
		buildServer.Shutdown()
	}
})

// benchBasePort is outside the ranges of integration/ports.go, so that this suite
// also runs unchanged on an upstream checkout
const benchBasePort integration.TestPortRange = 30000

// StartPort is the first port of this process's network. VL_BENCH_PORT_BASE moves it,
// so that several benchmark processes (for example one per repetition, each pinned to
// its own cores) can run on one machine at the same time.
func StartPort() int {
	if v := os.Getenv("VL_BENCH_PORT_BASE"); v != "" {
		base, err := strconv.Atoi(v)
		Expect(err).NotTo(HaveOccurred(), "VL_BENCH_PORT_BASE")
		return integration.TestPortRange(base).StartPortForNode()
	}
	return benchBasePort.StartPortForNode()
}

// dockerClient returns a Docker client, or nil when no Docker daemon is reachable:
// the benchmarks run their chaincode as a binary, and nwo needs Docker only for
// chaincode containers and CouchDB
func dockerClient() dcli.APIClient {
	c, err := dcli.New(dcli.FromEnv)
	if err != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := c.Ping(ctx, dcli.PingOptions{}); err != nil {
		return nil
	}
	return c
}
