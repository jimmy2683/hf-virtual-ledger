/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package validation

import (
	"bytes"

	"github.com/hyperledger/fabric-protos-go-apiv2/ledger/rwset/kvrwset"
	"github.com/hyperledger/fabric/core/ledger/internal/version"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/privacyenabledstate"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
	"github.com/hyperledger/fabric/core/ledger/speculative"
)

// specReadContext holds what the validation of Virtual Ledger speculative reads
// needs about the block being validated
type specReadContext struct {
	enabled     bool
	blockNum    uint64
	txIDByIndex map[uint64]string
}

func newSpecReadContext(blk *block) *specReadContext {
	ctx := &specReadContext{enabled: blk.speculativeReads, blockNum: blk.num}
	if !ctx.enabled {
		return ctx
	}
	ctx.txIDByIndex = make(map[uint64]string, len(blk.txs))
	for _, tx := range blk.txs {
		ctx.txIDByIndex[uint64(tx.indexInBlock)] = tx.id
	}
	return ctx
}

// validateSpecRead decides whether a speculative read of key in namespace ns observed
// the value that the committed history holds at this point of the block. With
// (K, P, h) = (key, producer, value hash), the read is valid if either
//
//	(a) P is earlier in this block, valid, the last writer of K before this
//	    transaction, and its write of K hashes to h; or
//	(b) no earlier transaction in this block wrote K, K exists in the state, P is
//	    K's recorded last writer at K's current version, and K's value hashes to h.
//
// Everything else is invalid, including a producer later in the block, a producer
// that never committed, and a read of a value deleted in an earlier block. The rule
// reads only the block and the state database, so every peer, including one
// bootstrapped from a snapshot, reaches the same result.
func (v *validator) validateSpecRead(
	ns string,
	kvRead *kvrwset.KVRead,
	updates *privacyenabledstate.PubUpdateBatch,
	specCtx *specReadContext,
) (bool, error) {
	spec, err := rwsetutil.SpecReadOf(kvRead)
	if err != nil {
		logger.Debugw("Speculative read does not decode", "namespace", ns, "key", kvRead.GetKey(), "error", err)
		return false, nil
	}
	producer := spec.GetProducerTxId()
	if kvRead.GetVersion() != nil || producer == "" || len(spec.GetValueHash()) == 0 {
		logger.Debugw("Speculative read is malformed", "namespace", ns, "key", kvRead.GetKey())
		return false, nil
	}
	key := kvRead.GetKey()

	// Rule (a): updates hold the writes of the valid transactions that precede this
	// one in the block, the latest write per key last
	if inBlock := updates.Get(ns, key); inBlock != nil {
		if inBlock.Version == nil || inBlock.Version.BlockNum != specCtx.blockNum ||
			specCtx.txIDByIndex[inBlock.Version.TxNum] != producer {
			logger.Warnw("Transaction invalidation: speculative read's producer is not the last writer in this block",
				"namespace", ns, "key", key, "producer", producer)
			return false, nil
		}
		return v.valueHashMatches(inBlock.Value, spec.GetValueHash())
	}

	// Rule (b): the producer committed in an earlier block
	committed, err := v.db.GetState(ns, key)
	if err != nil {
		return false, err
	}
	if committed == nil {
		logger.Warnw("Transaction invalidation: speculative read of a key absent from the state", "namespace", ns, "key", key, "producer", producer)
		return false, nil
	}
	record, err := v.db.GetState(speculative.Namespace, speculative.LastWriterKey(ns, key))
	if err != nil {
		return false, err
	}
	if record == nil || string(record.Value) != producer || !version.AreSame(record.Version, committed.Version) {
		logger.Warnw("Transaction invalidation: speculative read's producer is not the key's last committed writer",
			"namespace", ns, "key", key, "producer", producer)
		return false, nil
	}
	return v.valueHashMatches(committed.Value, spec.GetValueHash())
}

func (v *validator) valueHashMatches(value, expected []byte) (bool, error) {
	h, err := speculative.ValueHash(v.hashFunc, value)
	if err != nil {
		return false, err
	}
	return bytes.Equal(h, expected), nil
}
