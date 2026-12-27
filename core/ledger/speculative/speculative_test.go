/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package speculative

import (
	"crypto/sha256"
	"testing"

	"github.com/hyperledger/fabric-protos-go-apiv2/ledger/rwset/kvrwset"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
	"github.com/stretchr/testify/require"
)

func TestLastWriterKey(t *testing.T) {
	require.Equal(t, "lw/mycc/acct:A", LastWriterKey("mycc", "acct:A"))
	// a slash in the key does not make two (ns, key) pairs collide,
	// because chaincode namespaces cannot contain a slash
	require.NotEqual(t, LastWriterKey("a", "b/c"), LastWriterKey("ab", "c"))
	// never starts with an underscore, which CouchDB reserves
	require.Equal(t, "lw/_lifecycle/k", LastWriterKey("_lifecycle", "k"))
}

func TestRecordsLastWriter(t *testing.T) {
	require.True(t, RecordsLastWriter("mycc"))
	require.False(t, RecordsLastWriter(Namespace))
	require.False(t, RecordsLastWriter("_lifecycle"))
	require.False(t, RecordsLastWriter(""))
}

func TestIsMarkerOnly(t *testing.T) {
	marker := &kvrwset.KVWrite{Key: MarkerKey, Value: MarkerValue}

	tests := []struct {
		name  string
		rwset *kvrwset.KVRWSet
		want  bool
	}{
		{"marker", &kvrwset.KVRWSet{Writes: []*kvrwset.KVWrite{marker}}, true},
		{"empty", &kvrwset.KVRWSet{}, false},
		{"other key", &kvrwset.KVRWSet{Writes: []*kvrwset.KVWrite{{Key: "x", Value: MarkerValue}}}, false},
		{"other value", &kvrwset.KVRWSet{Writes: []*kvrwset.KVWrite{{Key: MarkerKey, Value: []byte("2")}}}, false},
		{"delete", &kvrwset.KVRWSet{Writes: []*kvrwset.KVWrite{{Key: MarkerKey, IsDelete: true}}}, false},
		{"extra write", &kvrwset.KVRWSet{Writes: []*kvrwset.KVWrite{marker, {Key: "lw/cc/k", Value: []byte("tx")}}}, false},
		{"with read", &kvrwset.KVRWSet{Reads: []*kvrwset.KVRead{{Key: "k"}}, Writes: []*kvrwset.KVWrite{marker}}, false},
		{"with range query", &kvrwset.KVRWSet{RangeQueriesInfo: []*kvrwset.RangeQueryInfo{{}}, Writes: []*kvrwset.KVWrite{marker}}, false},
		{"with metadata write", &kvrwset.KVRWSet{MetadataWrites: []*kvrwset.KVMetadataWrite{{Key: MarkerKey}}, Writes: []*kvrwset.KVWrite{marker}}, false},
		{"nil", nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, IsMarkerOnly(tt.rwset))
		})
	}
}

func TestValueHash(t *testing.T) {
	sha := func(b []byte) ([]byte, error) { h := sha256.Sum256(b); return h[:], nil }
	h1, err := ValueHash(sha, []byte("90"))
	require.NoError(t, err)
	h2, err := ValueHash(sha, []byte("90"))
	require.NoError(t, err)
	require.Equal(t, h1, h2)
	hNil, err := ValueHash(sha, nil)
	require.NoError(t, err)
	hEmpty, err := ValueHash(sha, []byte{})
	require.NoError(t, err)
	require.Equal(t, hNil, hEmpty)
}

func TestSpeculated(t *testing.T) {
	marker := func(b *rwsetutil.RWSetBuilder) { b.AddToWriteSet(Namespace, MarkerKey, MarkerValue) }
	tests := map[string]struct {
		build      func(*rwsetutil.RWSetBuilder)
		marker     bool
		speculated bool
	}{
		"writes with the marker": {func(b *rwsetutil.RWSetBuilder) {
			b.AddToWriteSet("cc", "k", []byte("v"))
			marker(b)
		}, true, true},
		"a speculative read only": {func(b *rwsetutil.RWSetBuilder) {
			b.AddToSpecReadSet("cc", "k", "tx-p", []byte("h"))
		}, false, true},
		"committed reads and writes": {func(b *rwsetutil.RWSetBuilder) {
			b.AddToReadSet("cc", "k", nil)
			b.AddToWriteSet("cc", "k", []byte("v"))
		}, false, false},
		"a speculative read of another namespace": {func(b *rwsetutil.RWSetBuilder) {
			b.AddToSpecReadSet("other", "k", "tx-p", []byte("h"))
		}, false, false},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			b := rwsetutil.NewRWSetBuilder()
			tt.build(b)
			sim, err := b.GetTxSimulationResults()
			require.NoError(t, err)
			txRWSet, err := rwsetutil.TxRwSetFromProtoMsg(sim.PubSimulationResults)
			require.NoError(t, err)
			require.Equal(t, tt.marker, HasMarker(txRWSet))
			require.Equal(t, tt.speculated, Speculated(txRWSet, "cc"))
		})
	}
}
