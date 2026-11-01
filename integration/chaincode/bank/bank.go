/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

// Package bank is a benchmark chaincode: transfers between accounts that read
// and write both balances. An account that was never written holds
// InitialBalance, so transfers never fail and the final state depends only on
// which transfers committed, not on their order.
package bank

import (
	"encoding/json"
	"strconv"

	"github.com/hyperledger/fabric-chaincode-go/v2/shim"
	pb "github.com/hyperledger/fabric-protos-go-apiv2/peer"
)

// InitialBalance is the balance of an account that was never written
const InitialBalance = 1_000_000_000_000

// Bank implements shim.Chaincode
type Bank struct{}

// Init does nothing
func (Bank) Init(shim.ChaincodeStubInterface) *pb.Response {
	return shim.Success(nil)
}

// Invoke runs transfer(from, to, amount) or balances(account...)
func (Bank) Invoke(stub shim.ChaincodeStubInterface) *pb.Response {
	fn, args := stub.GetFunctionAndParameters()
	switch fn {
	case "transfer":
		return transfer(stub, args)
	case "balances":
		return balances(stub, args)
	default:
		return shim.Error("unknown function " + fn)
	}
}

func balance(stub shim.ChaincodeStubInterface, account string) (int64, error) {
	v, err := stub.GetState(account)
	if err != nil || v == nil {
		return InitialBalance, err
	}
	return strconv.ParseInt(string(v), 10, 64)
}

func transfer(stub shim.ChaincodeStubInterface, args []string) *pb.Response {
	if len(args) != 3 || args[0] == args[1] {
		return shim.Error("transfer takes two different accounts and an amount")
	}
	amount, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil {
		return shim.Error(err.Error())
	}
	from, err := balance(stub, args[0])
	if err != nil {
		return shim.Error(err.Error())
	}
	to, err := balance(stub, args[1])
	if err != nil {
		return shim.Error(err.Error())
	}
	if err := stub.PutState(args[0], []byte(strconv.FormatInt(from-amount, 10))); err != nil {
		return shim.Error(err.Error())
	}
	if err := stub.PutState(args[1], []byte(strconv.FormatInt(to+amount, 10))); err != nil {
		return shim.Error(err.Error())
	}
	return shim.Success(nil)
}

func balances(stub shim.ChaincodeStubInterface, accounts []string) *pb.Response {
	out := make(map[string]int64, len(accounts))
	for _, a := range accounts {
		b, err := balance(stub, a)
		if err != nil {
			return shim.Error(err.Error())
		}
		out[a] = b
	}
	payload, err := json.Marshal(out)
	if err != nil {
		return shim.Error(err.Error())
	}
	return shim.Success(payload)
}
