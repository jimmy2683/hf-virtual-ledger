/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package validation

import (
	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"github.com/hyperledger/fabric/core/ledger/internal/version"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/privacyenabledstate"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
	"github.com/hyperledger/fabric/core/ledger/speculative"
)

// block is used to used to hold the information from its proto format to a structure
// that is more suitable/friendly for validation
type block struct {
	num uint64
	txs []*transaction
	// speculativeReads is true when the channel's speculative-reads capability is in
	// effect for this block (Virtual Ledger); otherwise speculative reads are validated
	// exactly as a peer without the capability does
	speculativeReads bool
}

// Options carries per-block validation options
type Options struct {
	// SpeculativeReads enables validation of Virtual Ledger speculative reads
	SpeculativeReads bool
}

// transaction is used to hold the information from its proto format to a structure
// that is more suitable/friendly for validation
type transaction struct {
	indexInBlock            int
	id                      string
	rwset                   *rwsetutil.TxRwSet
	validationCode          peer.TxValidationCode
	containsPostOrderWrites bool
}

// publicAndHashUpdates encapsulates public and hash updates. The intended use of this to hold the updates
// that are to be applied to the statedb  as a result of the block commit
type publicAndHashUpdates struct {
	publicUpdates *privacyenabledstate.PubUpdateBatch
	hashUpdates   *privacyenabledstate.HashedUpdateBatch
}

// newPubAndHashUpdates constructs an empty PubAndHashUpdates
func newPubAndHashUpdates() *publicAndHashUpdates {
	return &publicAndHashUpdates{
		privacyenabledstate.NewPubUpdateBatch(),
		privacyenabledstate.NewHashedUpdateBatch(),
	}
}

// containsPvtWrites returns true if this transaction is not limited to affecting the public data only
func (t *transaction) containsPvtWrites() bool {
	for _, ns := range t.rwset.NsRwSets {
		for _, coll := range ns.CollHashedRwSets {
			if coll.PvtRwSetHash != nil {
				return true
			}
		}
	}
	return false
}

// retrieveHash returns the hash of the private write-set present
// in the public data for a given namespace-collection
func (t *transaction) retrieveHash(ns string, coll string) []byte {
	if t.rwset == nil {
		return nil
	}
	for _, nsData := range t.rwset.NsRwSets {
		if nsData.NameSpace != ns {
			continue
		}

		for _, collData := range nsData.CollHashedRwSets {
			if collData.CollectionName == coll {
				return collData.PvtRwSetHash
			}
		}
	}
	return nil
}

// applyWriteSet adds (or deletes) the key/values present in the write set to the publicAndHashUpdates
func (u *publicAndHashUpdates) applyWriteSet(
	txRWSet *rwsetutil.TxRwSet,
	txHeight *version.Height,
	db *privacyenabledstate.DB,
	containsPostOrderWrites bool,
	speculativeReads bool,
) error {
	u.publicUpdates.ContainsPostOrderWrites =
		u.publicUpdates.ContainsPostOrderWrites || containsPostOrderWrites
	txops, err := prepareTxOps(txRWSet, u, db)
	logger.Debugf("txops=%#v", txops)
	if err != nil {
		return err
	}
	for compositeKey, keyops := range txops {
		if compositeKey.coll == "" {
			ns, key := compositeKey.ns, compositeKey.key
			if speculativeReads && speculative.IsReservedNamespace(ns) {
				// Where the speculative-reads capability is in effect, only the ledger
				// writes the reserved namespace (applyLastWriterRecords): a
				// transaction's own writes to it (the marker) are never applied.
				// Elsewhere the namespace is an ordinary one, as on an upstream peer:
				// on a V2 channel no chaincode is defined for it, so no transaction
				// writing it is valid, but a V1.x channel validates a system
				// chaincode's writes to other namespaces against no policy of theirs.
				continue
			}
			if keyops.isDelete() {
				u.publicUpdates.Delete(ns, key, txHeight)
			} else {
				u.publicUpdates.PutValAndMetadata(ns, key, keyops.value, keyops.metadata, txHeight)
			}
		} else {
			ns, coll, keyHash := compositeKey.ns, compositeKey.coll, []byte(compositeKey.key)
			if keyops.isDelete() {
				u.hashUpdates.Delete(ns, coll, keyHash, txHeight)
			} else {
				u.hashUpdates.PutValHashAndMetadata(ns, coll, keyHash, keyops.value, keyops.metadata, txHeight)
			}
		}
	}
	return nil
}

// carriesSpeculativeMarker returns true if the transaction opted in to last-writer
// records with the Virtual Ledger marker write
func carriesSpeculativeMarker(txRWSet *rwsetutil.TxRwSet) bool {
	for _, nsRWSet := range txRWSet.NsRwSets {
		if speculative.IsReservedNamespace(nsRWSet.NameSpace) && speculative.IsMarkerOnly(nsRWSet.KvRwSet) {
			return true
		}
	}
	return false
}

// applyLastWriterRecords records txID as the last writer of every public key that a
// valid, marker-carrying transaction wrote (value or metadata), at the transaction's
// height. It runs only when the block's channel configuration enables the
// speculative-reads capability; recovery (which does not run MVCC validation)
// passes the same flag, read from the config block in effect, so live commit and
// recovery produce the same state.
func (u *publicAndHashUpdates) applyLastWriterRecords(txRWSet *rwsetutil.TxRwSet, txID string, txHeight *version.Height) {
	for _, nsRWSet := range txRWSet.NsRwSets {
		ns := nsRWSet.NameSpace
		if !speculative.RecordsLastWriter(ns) {
			continue
		}
		for _, kvWrite := range nsRWSet.KvRwSet.GetWrites() {
			u.publicUpdates.Put(speculative.Namespace, speculative.LastWriterKey(ns, kvWrite.GetKey()), []byte(txID), txHeight)
		}
		for _, kvMetadataWrite := range nsRWSet.KvRwSet.GetMetadataWrites() {
			u.publicUpdates.Put(speculative.Namespace, speculative.LastWriterKey(ns, kvMetadataWrite.GetKey()), []byte(txID), txHeight)
		}
	}
}
