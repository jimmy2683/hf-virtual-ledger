/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

// Package speculative holds the definitions shared by the endorsing and the
// committing side of Virtual Ledger speculative reads.
//
// A transaction that may be read speculatively carries a marker write in the
// reserved namespace Namespace. When such a transaction commits as valid, the
// ledger records it as the last writer of every public key it wrote, under
// LastWriterKey in the same namespace. Committing peers use these records to
// check a speculative read whose producer committed in an earlier block. The
// records live in the state database, so every peer has them, including peers
// bootstrapped from a snapshot. See docs/virtual-ledger/DESIGN.md.
package speculative

import (
	"bytes"

	"github.com/hyperledger/fabric-protos-go-apiv2/ledger/rwset/kvrwset"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
)

const (
	// Namespace is the reserved state namespace for Virtual Ledger records.
	// Chaincode names cannot start with an underscore, so it cannot collide
	// with a chaincode namespace.
	Namespace = "_vl"

	// MarkerKey is the key of the marker write that opts a transaction in to
	// last-writer records.
	MarkerKey = "w"

	lastWriterPrefix    = "lw/"
	lastWriterSeparator = "/"
)

// MarkerValue is the value of the marker write
var MarkerValue = []byte{1}

// LastWriterKey returns the key, within Namespace, of the last-writer record
// for key in namespace ns. Chaincode namespaces cannot contain a slash, so the
// first slash after the prefix separates the two parts unambiguously. The fixed
// prefix keeps the key from starting with an underscore, which CouchDB reserves.
func LastWriterKey(ns, key string) string {
	return lastWriterPrefix + ns + lastWriterSeparator + key
}

// RecordsLastWriter returns true if writes to namespace ns get last-writer
// records. System namespaces (starting with an underscore) never do.
func RecordsLastWriter(ns string) bool {
	return ns != "" && ns[0] != '_'
}

// IsMarkerOnly returns true if kvRWSet is exactly the marker: a single write of
// MarkerValue to MarkerKey, and nothing else.
func IsMarkerOnly(kvRWSet *kvrwset.KVRWSet) bool {
	if len(kvRWSet.GetReads()) != 0 ||
		len(kvRWSet.GetRangeQueriesInfo()) != 0 ||
		len(kvRWSet.GetMetadataWrites()) != 0 ||
		len(kvRWSet.GetWrites()) != 1 {
		return false
	}
	w := kvRWSet.GetWrites()[0]
	return w.GetKey() == MarkerKey && !w.GetIsDelete() && bytes.Equal(w.GetValue(), MarkerValue)
}

// HasMarker returns true if txRWSet carries the marker: the speculative
// simulator adds it to every transaction that writes
func HasMarker(txRWSet *rwsetutil.TxRwSet) bool {
	for _, ns := range txRWSet.NsRwSets {
		if ns.NameSpace == Namespace && IsMarkerOnly(ns.KvRwSet) {
			return true
		}
	}
	return false
}

// Speculated returns true if txRWSet came from a speculative simulation of
// namespace: it carries the marker or a speculative read of namespace. A
// simulation that fell back to committed state (a range scan, rich query or
// metadata read in namespace), or that ran on an endorser with speculation off,
// carries neither, and must not be reserved: its writes would enter the overlay
// although nothing records it as their last writer, so every transaction that
// read them would abort.
func Speculated(txRWSet *rwsetutil.TxRwSet, namespace string) bool {
	if HasMarker(txRWSet) {
		return true
	}
	for _, ns := range txRWSet.NsRwSets {
		if ns.NameSpace != namespace {
			continue
		}
		for _, r := range ns.KvRwSet.GetReads() {
			if len(r.GetSpec()) != 0 {
				return true
			}
		}
	}
	return false
}

// IsReservedNamespace returns true for the reserved Virtual Ledger namespace
func IsReservedNamespace(ns string) bool {
	return ns == Namespace
}

// ValueHash returns the hash recorded in a speculative read for value. Endorsers
// and committers must both use the ledger's hash function. A deleted value is
// hashed as an empty value, consistent with Fabric treating an empty write as a
// delete.
func ValueHash(hashFunc func([]byte) ([]byte, error), value []byte) ([]byte, error) {
	return hashFunc(value)
}
