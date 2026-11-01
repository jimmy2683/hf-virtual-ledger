/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package main

import (
	"fmt"
	"os"

	"github.com/hyperledger/fabric-chaincode-go/v2/shim"
	"github.com/hyperledger/fabric/integration/chaincode/bank"
)

func main() {
	if err := shim.Start(bank.Bank{}); err != nil {
		fmt.Fprintf(os.Stderr, "Exiting bank chaincode: %s", err)
		os.Exit(2)
	}
}
