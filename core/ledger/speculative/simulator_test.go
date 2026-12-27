/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package speculative

import (
	"crypto/sha256"
	"testing"

	"github.com/hyperledger/fabric-protos-go-apiv2/ledger/rwset/kvrwset"
	commonledger "github.com/hyperledger/fabric/common/ledger"
	"github.com/hyperledger/fabric/core/ledger"
	"github.com/hyperledger/fabric/core/ledger/internal/version"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func sha(b []byte) ([]byte, error) {
	h := sha256.Sum256(b)
	return h[:], nil
}

type committedValue struct {
	value []byte
	ver   *version.Height
}

// fakeSimulator records reads and writes with the real read-set builder, as the
// ledger's simulator does
type fakeSimulator struct {
	ledger.TxSimulator
	state   map[string]committedValue
	builder *rwsetutil.RWSetBuilder
	calls   []string
}

func newFakeSimulator() *fakeSimulator {
	return &fakeSimulator{
		state: map[string]committedValue{
			"cc/a":    {[]byte("100"), version.NewHeight(1, 0)},
			"cc/b":    {[]byte("7"), version.NewHeight(1, 1)},
			"other/a": {[]byte("x"), version.NewHeight(1, 2)},
		},
		builder: rwsetutil.NewRWSetBuilder(),
	}
}

func (f *fakeSimulator) GetState(ns, key string) ([]byte, error) {
	f.calls = append(f.calls, "GetState "+ns+"/"+key)
	cv := f.state[ns+"/"+key]
	f.builder.AddToReadSet(ns, key, cv.ver)
	return cv.value, nil
}

func (f *fakeSimulator) GetStateMultipleKeys(ns string, keys []string) ([][]byte, error) {
	values := make([][]byte, len(keys))
	for i, k := range keys {
		values[i], _ = f.GetState(ns, k)
	}
	return values, nil
}

func (f *fakeSimulator) SetState(ns, key string, value []byte) error {
	f.builder.AddToWriteSet(ns, key, value)
	return nil
}

func (f *fakeSimulator) GetStateRangeScanIterator(ns, start, end string) (commonledger.ResultsIterator, error) {
	f.calls = append(f.calls, "Range "+ns)
	return nil, nil
}

func (f *fakeSimulator) GetStateMetadata(ns, key string) (map[string][]byte, error) {
	return nil, nil
}

func (f *fakeSimulator) SetStateMetadata(ns, key string, metadata map[string][]byte) error {
	return nil
}

func (f *fakeSimulator) DeleteStateMetadata(ns, key string) error {
	return nil
}

func (f *fakeSimulator) GetTxSimulationResults() (*ledger.TxSimulationResults, error) {
	return f.builder.GetTxSimulationResults()
}

func testView(t *testing.T) View {
	o := NewOverlay()
	require.NoError(t, o.ApplyReserve(1, "tx-a1", []Write{
		{Namespace: "cc", Key: "a", Value: []byte("90")},
		{Namespace: "other", Key: "a", Value: []byte("ignored")},
	}))
	require.NoError(t, o.ApplyReserve(2, "tx-d", []Write{{Namespace: "cc", Key: "gone", IsDelete: true}}))
	v, err := o.ViewAt(2)
	require.NoError(t, err)
	return v
}

func readsOf(t *testing.T, res *ledger.TxSimulationResults, ns string) *kvrwset.KVRWSet {
	t.Helper()
	nsRWSet := findNsRwSet(res.PubSimulationResults, ns)
	require.NotNil(t, nsRWSet, "namespace %s missing", ns)
	kv := &kvrwset.KVRWSet{}
	require.NoError(t, proto.Unmarshal(nsRWSet.GetRwset(), kv))
	return kv
}

func TestSimulatorReadsOverlayFirst(t *testing.T) {
	inner := newFakeSimulator()
	s := NewSimulator(inner, "cc", testView(t), sha)

	v, err := s.GetState("cc", "a")
	require.NoError(t, err)
	require.Equal(t, "90", string(v))
	v, err = s.GetState("cc", "b")
	require.NoError(t, err)
	require.Equal(t, "7", string(v))
	v, err = s.GetState("other", "a")
	require.NoError(t, err)
	require.Equal(t, "x", string(v), "only the speculated namespace uses the overlay")
	v, err = s.GetState("cc", "a")
	require.NoError(t, err)
	require.Equal(t, "90", string(v))
	require.NoError(t, s.SetState("cc", "a", []byte("70")))

	// the overlay hit never reached the committed state
	require.Equal(t, []string{"GetState cc/b", "GetState other/a"}, inner.calls)

	res, err := s.GetTxSimulationResults()
	require.NoError(t, err)
	h90, _ := sha([]byte("90"))
	cc := readsOf(t, res, "cc")
	require.Len(t, cc.GetReads(), 2)
	require.True(t, proto.Equal(rwsetutil.NewSpecKVRead("a", "tx-a1", h90), cc.GetReads()[0]))
	require.Equal(t, "b", cc.GetReads()[1].GetKey())
	require.Equal(t, uint64(1), cc.GetReads()[1].GetVersion().GetTxNum())

	// namespaces stay sorted and the marker is added because the transaction writes
	var names []string
	for _, ns := range res.PubSimulationResults.GetNsRwset() {
		names = append(names, ns.GetNamespace())
	}
	require.Equal(t, []string{Namespace, "cc", "other"}, names)
	require.True(t, IsMarkerOnly(readsOf(t, res, Namespace)))
}

func TestSimulatorMultipleKeysAndDeletes(t *testing.T) {
	inner := newFakeSimulator()
	s := NewSimulator(inner, "cc", testView(t), sha)

	values, err := s.GetStateMultipleKeys("cc", []string{"b", "a", "gone", "missing"})
	require.NoError(t, err)
	require.Equal(t, "7", string(values[0]))
	require.Equal(t, "90", string(values[1]))
	require.Nil(t, values[2], "a deletion reads as no value")
	require.Nil(t, values[3])
	require.Equal(t, []string{"GetState cc/b", "GetState cc/missing"}, inner.calls)

	res, err := s.GetTxSimulationResults()
	require.NoError(t, err)
	cc := readsOf(t, res, "cc")
	var keys []string
	for _, r := range cc.GetReads() {
		keys = append(keys, r.GetKey())
	}
	require.Equal(t, []string{"a", "b", "gone", "missing"}, keys)
	hEmpty, _ := sha(nil)
	spec, err := rwsetutil.SpecReadOf(cc.GetReads()[2])
	require.NoError(t, err)
	require.Equal(t, "tx-d", spec.GetProducerTxId())
	require.Equal(t, hEmpty, spec.GetValueHash())

	// read-only: no marker
	require.Nil(t, findNsRwSet(res.PubSimulationResults, Namespace))
}

func TestSimulatorTaint(t *testing.T) {
	t.Run("range scan of the speculated namespace", func(t *testing.T) {
		s := NewSimulator(newFakeSimulator(), "cc", testView(t), sha)
		_, err := s.GetState("cc", "a")
		require.NoError(t, err)
		_, err = s.GetStateRangeScanIterator("cc", "a", "z")
		require.NoError(t, err)
		_, err = s.GetTxSimulationResults()
		require.ErrorIs(t, err, ErrRetryWithoutOverlay)
	})
	t.Run("metadata read of the speculated namespace", func(t *testing.T) {
		s := NewSimulator(newFakeSimulator(), "cc", testView(t), sha)
		_, err := s.GetStateMetadata("cc", "a")
		require.NoError(t, err)
		_, err = s.GetTxSimulationResults()
		require.ErrorIs(t, err, ErrRetryWithoutOverlay)
	})
	t.Run("metadata write of the speculated namespace (VL-24)", func(t *testing.T) {
		s := NewSimulator(newFakeSimulator(), "cc", testView(t), sha)
		require.NoError(t, s.SetStateMetadata("cc", "a", map[string][]byte{"k": []byte("v")}))
		_, err := s.GetTxSimulationResults()
		require.ErrorIs(t, err, ErrRetryWithoutOverlay)
	})
	t.Run("metadata delete of the speculated namespace (VL-24)", func(t *testing.T) {
		s := NewSimulator(newFakeSimulator(), "cc", testView(t), sha)
		require.NoError(t, s.DeleteStateMetadata("cc", "a"))
		_, err := s.GetTxSimulationResults()
		require.ErrorIs(t, err, ErrRetryWithoutOverlay)
	})
	t.Run("metadata write of another namespace", func(t *testing.T) {
		s := NewSimulator(newFakeSimulator(), "cc", testView(t), sha)
		require.NoError(t, s.SetStateMetadata("other", "a", nil))
		_, err := s.GetTxSimulationResults()
		require.NoError(t, err)
	})
	t.Run("range scan of another namespace", func(t *testing.T) {
		s := NewSimulator(newFakeSimulator(), "cc", testView(t), sha)
		_, err := s.GetStateRangeScanIterator("other", "a", "z")
		require.NoError(t, err)
		_, err = s.GetTxSimulationResults()
		require.NoError(t, err)
	})
}

// Two endorsers simulating the same proposal against the same view must produce
// byte-identical read-write sets
func TestSimulatorDeterministic(t *testing.T) {
	run := func() []byte {
		s := NewSimulator(newFakeSimulator(), "cc", testView(t), sha)
		for _, k := range []string{"gone", "b", "a"} {
			_, err := s.GetState("cc", k)
			require.NoError(t, err)
		}
		require.NoError(t, s.SetState("cc", "a", []byte("70")))
		res, err := s.GetTxSimulationResults()
		require.NoError(t, err)
		b, err := res.GetPubSimulationBytes()
		require.NoError(t, err)
		return b
	}
	first, second := run(), run()
	require.Equal(t, first, second)
}

func TestSimulatorRejectsMixedProvenance(t *testing.T) {
	inner := newFakeSimulator()
	s := NewSimulator(inner, "cc", testView(t), sha)
	_, err := s.GetState("cc", "a")
	require.NoError(t, err)
	// a committed read of the same key reaching the inner simulator by another path
	_, err = inner.GetState("cc", "a")
	require.NoError(t, err)
	_, err = s.GetTxSimulationResults()
	require.ErrorContains(t, err, "both speculatively and from committed state")
}
