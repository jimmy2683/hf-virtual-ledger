/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package speculative

import (
	"slices"
	"strings"
	"sync"

	"github.com/hyperledger/fabric-protos-go-apiv2/ledger/rwset"
	"github.com/hyperledger/fabric-protos-go-apiv2/ledger/rwset/kvrwset"
	commonledger "github.com/hyperledger/fabric/common/ledger"
	"github.com/hyperledger/fabric/core/ledger"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
	"github.com/pkg/errors"
	"google.golang.org/protobuf/proto"
)

// ErrRetryWithoutOverlay is returned by Simulator.GetTxSimulationResults when the
// chaincode made a call that could observe the speculated namespace without going
// through the overlay (a range scan, a rich query, or a metadata read). The caller
// must simulate again with a plain simulator. Every endorser simulating the same
// proposal against the same view reaches the same decision.
var ErrRetryWithoutOverlay = errors.New("speculative simulation must be repeated without the overlay")

// Simulator wraps a ledger.TxSimulator so that reads of one namespace (the shard
// being speculated) are answered from an overlay view first. A read answered by
// the overlay is recorded as a speculative read (producer and value hash) instead
// of a committed read. All other calls go to the wrapped simulator unchanged.
type Simulator struct {
	ledger.TxSimulator

	namespace string
	view      View
	hashFunc  func([]byte) ([]byte, error)

	mu        sync.Mutex
	specReads map[string]*kvrwset.KVRead
	specValue map[string][]byte
	tainted   bool
}

// NewSimulator returns a Simulator speculating namespace against view
func NewSimulator(inner ledger.TxSimulator, namespace string, view View, hashFunc func([]byte) ([]byte, error)) *Simulator {
	return &Simulator{
		TxSimulator: inner,
		namespace:   namespace,
		view:        view,
		hashFunc:    hashFunc,
		specReads:   make(map[string]*kvrwset.KVRead),
		specValue:   make(map[string][]byte),
	}
}

// speculativeGet returns the overlay answer for key, recording the speculative read
// the first time. found is false when the overlay has no entry for key.
func (s *Simulator) speculativeGet(key string) (value []byte, found bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.specValue[key]; ok {
		return append([]byte(nil), v...), true, nil
	}
	e, ok := s.view.Get(s.namespace, key)
	if !ok {
		return nil, false, nil
	}
	if e.IsDelete {
		e.Value = nil
	}
	h, err := ValueHash(s.hashFunc, e.Value)
	if err != nil {
		return nil, false, err
	}
	s.specReads[key] = rwsetutil.NewSpecKVRead(key, e.Producer, h)
	s.specValue[key] = e.Value
	return append([]byte(nil), e.Value...), true, nil
}

func (s *Simulator) taintIf(namespace string) {
	if namespace != s.namespace {
		return
	}
	s.mu.Lock()
	s.tainted = true
	s.mu.Unlock()
}

// GetState implements ledger.QueryExecutor
func (s *Simulator) GetState(namespace, key string) ([]byte, error) {
	if namespace == s.namespace {
		v, found, err := s.speculativeGet(key)
		if err != nil || found {
			return v, err
		}
	}
	return s.TxSimulator.GetState(namespace, key)
}

// GetStateMultipleKeys implements ledger.QueryExecutor
func (s *Simulator) GetStateMultipleKeys(namespace string, keys []string) ([][]byte, error) {
	if namespace != s.namespace {
		return s.TxSimulator.GetStateMultipleKeys(namespace, keys)
	}
	values := make([][]byte, len(keys))
	var missKeys []string
	var missIdx []int
	for i, key := range keys {
		v, found, err := s.speculativeGet(key)
		if err != nil {
			return nil, err
		}
		if found {
			values[i] = v
			continue
		}
		missKeys = append(missKeys, key)
		missIdx = append(missIdx, i)
	}
	if len(missKeys) > 0 {
		committed, err := s.TxSimulator.GetStateMultipleKeys(namespace, missKeys)
		if err != nil {
			return nil, err
		}
		for j, i := range missIdx {
			values[i] = committed[j]
		}
	}
	return values, nil
}

// GetStateRangeScanIterator implements ledger.QueryExecutor
func (s *Simulator) GetStateRangeScanIterator(namespace, startKey, endKey string) (commonledger.ResultsIterator, error) {
	s.taintIf(namespace)
	return s.TxSimulator.GetStateRangeScanIterator(namespace, startKey, endKey)
}

// GetStateRangeScanIteratorWithPagination implements ledger.QueryExecutor
func (s *Simulator) GetStateRangeScanIteratorWithPagination(namespace, startKey, endKey string, pageSize int32) (ledger.QueryResultsIterator, error) {
	s.taintIf(namespace)
	return s.TxSimulator.GetStateRangeScanIteratorWithPagination(namespace, startKey, endKey, pageSize)
}

// ExecuteQuery implements ledger.QueryExecutor
func (s *Simulator) ExecuteQuery(namespace, query string) (commonledger.ResultsIterator, error) {
	s.taintIf(namespace)
	return s.TxSimulator.ExecuteQuery(namespace, query)
}

// ExecuteQueryWithPagination implements ledger.QueryExecutor
func (s *Simulator) ExecuteQueryWithPagination(namespace, query, bookmark string, pageSize int32) (ledger.QueryResultsIterator, error) {
	s.taintIf(namespace)
	return s.TxSimulator.ExecuteQueryWithPagination(namespace, query, bookmark, pageSize)
}

// GetStateMetadata implements ledger.QueryExecutor
func (s *Simulator) GetStateMetadata(namespace, key string) (map[string][]byte, error) {
	s.taintIf(namespace)
	return s.TxSimulator.GetStateMetadata(namespace, key)
}

// SetStateMetadata implements ledger.TxSimulator. A metadata write in the
// speculated namespace makes the transaction run without the overlay: the shard
// log reserves value writes only, while commit would record the transaction as
// the key's last writer and change its version, so readers of the key's earlier
// producer would fail rules (a) and (b) (issue VL-24)
func (s *Simulator) SetStateMetadata(namespace, key string, metadata map[string][]byte) error {
	s.taintIf(namespace)
	return s.TxSimulator.SetStateMetadata(namespace, key, metadata)
}

// DeleteStateMetadata implements ledger.TxSimulator, like SetStateMetadata
func (s *Simulator) DeleteStateMetadata(namespace, key string) error {
	s.taintIf(namespace)
	return s.TxSimulator.DeleteStateMetadata(namespace, key)
}

// GetTxSimulationResults implements ledger.TxSimulator. It adds the speculative
// reads to the speculated namespace's read set, kept sorted by key, and adds the
// marker write that opts the transaction in to last-writer records.
func (s *Simulator) GetTxSimulationResults() (*ledger.TxSimulationResults, error) {
	s.mu.Lock()
	tainted := s.tainted
	specReads := make([]*kvrwset.KVRead, 0, len(s.specReads))
	for _, r := range s.specReads {
		specReads = append(specReads, r)
	}
	s.mu.Unlock()
	if tainted {
		return nil, ErrRetryWithoutOverlay
	}

	results, err := s.TxSimulator.GetTxSimulationResults()
	if err != nil {
		return nil, err
	}
	if results.PubSimulationResults == nil {
		results.PubSimulationResults = &rwset.TxReadWriteSet{DataModel: rwset.TxReadWriteSet_KV}
	}
	if err := addSpecReads(results.PubSimulationResults, s.namespace, specReads); err != nil {
		return nil, err
	}
	writes, err := writesPublicState(results.PubSimulationResults)
	if err != nil {
		return nil, err
	}
	if writes {
		if err := addMarker(results.PubSimulationResults); err != nil {
			return nil, err
		}
	}
	return results, nil
}

func findNsRwSet(txRWSet *rwset.TxReadWriteSet, namespace string) *rwset.NsReadWriteSet {
	for _, ns := range txRWSet.GetNsRwset() {
		if ns.GetNamespace() == namespace {
			return ns
		}
	}
	return nil
}

// insertNsRwSet adds a namespace keeping namespaces sorted, as the read-set builder does
func insertNsRwSet(txRWSet *rwset.TxReadWriteSet, nsRWSet *rwset.NsReadWriteSet) {
	nsRWSets := append(txRWSet.GetNsRwset(), nsRWSet)
	slices.SortStableFunc(nsRWSets, func(a, b *rwset.NsReadWriteSet) int {
		return strings.Compare(a.GetNamespace(), b.GetNamespace())
	})
	txRWSet.NsRwset = nsRWSets
}

func addSpecReads(txRWSet *rwset.TxReadWriteSet, namespace string, specReads []*kvrwset.KVRead) error {
	if len(specReads) == 0 {
		return nil
	}
	kvRWSet := &kvrwset.KVRWSet{}
	nsRWSet := findNsRwSet(txRWSet, namespace)
	if nsRWSet != nil {
		if err := proto.Unmarshal(nsRWSet.GetRwset(), kvRWSet); err != nil {
			return errors.Wrapf(err, "unmarshaling read-write set of namespace %s", namespace)
		}
	}
	reads := kvRWSet.GetReads()
	existing := make(map[string]bool, len(reads))
	for _, r := range reads {
		existing[r.GetKey()] = true
	}
	for _, r := range specReads {
		if existing[r.GetKey()] {
			return errors.Errorf("key %s of namespace %s was read both speculatively and from committed state", r.GetKey(), namespace)
		}
		reads = append(reads, r)
	}
	slices.SortStableFunc(reads, func(a, b *kvrwset.KVRead) int {
		return strings.Compare(a.GetKey(), b.GetKey())
	})
	kvRWSet.Reads = reads
	rwsetBytes, err := proto.Marshal(kvRWSet)
	if err != nil {
		return errors.Wrapf(err, "marshaling read-write set of namespace %s", namespace)
	}
	if nsRWSet != nil {
		nsRWSet.Rwset = rwsetBytes
		return nil
	}
	insertNsRwSet(txRWSet, &rwset.NsReadWriteSet{Namespace: namespace, Rwset: rwsetBytes})
	return nil
}

// writesPublicState reports whether the transaction writes a value or metadata in a
// namespace that gets last-writer records
func writesPublicState(txRWSet *rwset.TxReadWriteSet) (bool, error) {
	for _, ns := range txRWSet.GetNsRwset() {
		if !RecordsLastWriter(ns.GetNamespace()) {
			continue
		}
		kvRWSet := &kvrwset.KVRWSet{}
		if err := proto.Unmarshal(ns.GetRwset(), kvRWSet); err != nil {
			return false, errors.Wrapf(err, "unmarshaling read-write set of namespace %s", ns.GetNamespace())
		}
		if len(kvRWSet.GetWrites()) > 0 || len(kvRWSet.GetMetadataWrites()) > 0 {
			return true, nil
		}
	}
	return false, nil
}

func addMarker(txRWSet *rwset.TxReadWriteSet) error {
	if findNsRwSet(txRWSet, Namespace) != nil {
		return errors.Errorf("read-write set already has namespace %s", Namespace)
	}
	markerBytes, err := proto.Marshal(&kvrwset.KVRWSet{
		Writes: []*kvrwset.KVWrite{{Key: MarkerKey, Value: MarkerValue}},
	})
	if err != nil {
		return errors.Wrap(err, "marshaling marker")
	}
	insertNsRwSet(txRWSet, &rwset.NsReadWriteSet{Namespace: Namespace, Rwset: markerBytes})
	return nil
}
