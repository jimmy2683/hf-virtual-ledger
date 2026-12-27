/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package speculative

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func requireEntry(t *testing.T, v View, key, value, producer string) {
	t.Helper()
	e, ok := v.Get("cc", key)
	require.True(t, ok, "expected an entry for %s", key)
	require.Equal(t, value, string(e.Value))
	require.Equal(t, producer, e.Producer)
}

func requireNoEntry(t *testing.T, v View, key string) {
	t.Helper()
	_, ok := v.Get("cc", key)
	require.False(t, ok, "expected no entry for %s", key)
}

func TestOverlayViewsArePinnedToAnIndex(t *testing.T) {
	o := NewOverlay()
	require.NoError(t, o.ApplyReserve(1, "tx1", []Write{{Namespace: "cc", Key: "a", Value: []byte("90")}}))
	require.NoError(t, o.ApplyReserve(2, "tx2", []Write{{Namespace: "cc", Key: "a", Value: []byte("70")}}))

	v1, err := o.ViewAt(1)
	require.NoError(t, err)
	v2, err := o.ViewAt(2)
	require.NoError(t, err)
	v0, err := o.ViewAt(0)
	require.NoError(t, err)

	// later entries never change an earlier view
	require.NoError(t, o.ApplyReserve(3, "tx3", []Write{{Namespace: "cc", Key: "a", Value: []byte("65")}}))
	require.NoError(t, o.ApplyDrop(4, "tx1"))

	requireNoEntry(t, v0, "a")
	requireEntry(t, v1, "a", "90", "tx1")
	requireEntry(t, v2, "a", "70", "tx2")
	require.Equal(t, uint64(2), v2.Index())

	_, err = o.ViewAt(5)
	require.ErrorContains(t, err, "not applied")
}

func TestOverlayDropFallsBackToPreviousVersion(t *testing.T) {
	o := NewOverlay()
	require.NoError(t, o.ApplyReserve(1, "tx1", []Write{{Namespace: "cc", Key: "a", Value: []byte("90")}}))
	require.NoError(t, o.ApplyReserve(2, "tx2", []Write{
		{Namespace: "cc", Key: "a", Value: []byte("70")},
		{Namespace: "cc", Key: "b", Value: []byte("1")},
	}))
	require.NoError(t, o.ApplyDrop(3, "tx2"))

	v2, _ := o.ViewAt(2)
	requireEntry(t, v2, "a", "70", "tx2")
	v3, _ := o.ViewAt(3)
	requireEntry(t, v3, "a", "90", "tx1")
	requireNoEntry(t, v3, "b")

	// a dropped producer cannot reserve again
	require.ErrorContains(t, o.ApplyReserve(4, "tx2", nil), "already resolved")
}

func TestOverlayDropsSeveralProducersAtOnce(t *testing.T) {
	o := NewOverlay()
	require.NoError(t, o.ApplyReserve(1, "tx1", []Write{{Namespace: "cc", Key: "a", Value: []byte("90")}}))
	require.NoError(t, o.ApplyReserve(2, "tx2", []Write{{Namespace: "cc", Key: "a", Value: []byte("80")}}))
	require.NoError(t, o.ApplyReserve(3, "tx3", []Write{{Namespace: "cc", Key: "b", Value: []byte("1")}}))
	// a parent and its child disappear in the same entry; an unknown producer is harmless
	require.NoError(t, o.ApplyDrop(4, "tx1", "tx2", "unknown"))

	v3, _ := o.ViewAt(3)
	requireEntry(t, v3, "a", "80", "tx2")
	v4, _ := o.ViewAt(4)
	requireNoEntry(t, v4, "a")
	requireEntry(t, v4, "b", "1", "tx3")
	require.Equal(t, uint64(0), o.RequiredHeight(4), "a drop requires no ledger height")
}

func TestOverlayCommitHidesProducerAndRequiresHeight(t *testing.T) {
	o := NewOverlay()
	require.NoError(t, o.ApplyReserve(1, "tx1", []Write{{Namespace: "cc", Key: "a", Value: []byte("90")}}))
	require.NoError(t, o.ApplyReserve(2, "tx2", []Write{{Namespace: "cc", Key: "a", Value: []byte("80")}}))
	require.NoError(t, o.ApplyCommit(3, 7, "tx1"))
	require.NoError(t, o.ApplyReserve(4, "tx3", []Write{{Namespace: "cc", Key: "b", Value: []byte("1")}}))
	require.NoError(t, o.ApplyCommit(5, 8, "tx2"))
	// a commit of an older block never lowers the requirement
	require.NoError(t, o.ApplyCommit(6, 5, "tx3"))

	// the child stays visible while its committed parent is read from the ledger
	v3, _ := o.ViewAt(3)
	requireEntry(t, v3, "a", "80", "tx2")
	v5, _ := o.ViewAt(5)
	requireNoEntry(t, v5, "a")
	requireEntry(t, v5, "b", "1", "tx3")
	v6, _ := o.ViewAt(6)
	requireNoEntry(t, v6, "b")

	for index, want := range map[uint64]uint64{0: 0, 1: 0, 2: 0, 3: 8, 4: 8, 5: 9, 6: 9, 100: 9} {
		require.Equal(t, want, o.RequiredHeight(index), "index %d", index)
	}
	require.ErrorContains(t, o.ApplyReserve(7, "tx1", nil), "already resolved")
	require.ErrorContains(t, o.ApplyCommit(6, 9, "tx9"), "not after applied index 6")
}

func TestOverlayDeletesAndNamespaces(t *testing.T) {
	o := NewOverlay()
	require.NoError(t, o.ApplyReserve(1, "tx1", []Write{
		{Namespace: "cc", Key: "a", IsDelete: true},
		{Namespace: "other", Key: "a", Value: []byte("x")},
	}))
	v, _ := o.ViewAt(1)
	e, ok := v.Get("cc", "a")
	require.True(t, ok)
	require.True(t, e.IsDelete)
	require.Empty(t, e.Value)
	e, ok = v.Get("other", "a")
	require.True(t, ok)
	require.Equal(t, "x", string(e.Value))
}

func TestOverlayIndicesMustIncrease(t *testing.T) {
	o := NewOverlay()
	require.NoError(t, o.ApplyReserve(5, "tx1", nil))
	require.ErrorContains(t, o.ApplyReserve(5, "tx2", nil), "not after applied index 5")
	require.ErrorContains(t, o.ApplyDrop(3, "tx1"), "not after applied index 5")
	require.ErrorContains(t, o.ApplyReserve(6, "", nil), "without producer")
	require.Equal(t, uint64(5), o.AppliedIndex())
}

func TestOverlayValuesAreCopied(t *testing.T) {
	o := NewOverlay()
	value := []byte("90")
	require.NoError(t, o.ApplyReserve(1, "tx1", []Write{{Namespace: "cc", Key: "a", Value: value}}))
	value[0] = 'X'
	v, _ := o.ViewAt(1)
	e, _ := v.Get("cc", "a")
	e.Value[1] = 'Y'
	requireEntry(t, v, "a", "90", "tx1")
}

func TestOverlayWaitFor(t *testing.T) {
	o := NewOverlay()
	done := make(chan error, 1)
	go func() { done <- o.WaitFor(context.Background(), 2) }()

	require.NoError(t, o.ApplyReserve(1, "tx1", nil))
	select {
	case <-done:
		t.Fatal("WaitFor returned before index 2 was applied")
	case <-time.After(50 * time.Millisecond):
	}
	require.NoError(t, o.ApplyReserve(2, "tx2", nil))
	require.NoError(t, <-done)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	require.ErrorContains(t, o.WaitFor(ctx, 10), "not applied")
}

func TestOverlayHorizonForgetsResolvedProducers(t *testing.T) {
	o := NewOverlay()
	require.NoError(t, o.ApplyReserve(1, "tx1", []Write{{Namespace: "cc", Key: "a", Value: []byte("1")}}))
	require.NoError(t, o.ApplyReserve(2, "tx2", []Write{{Namespace: "cc", Key: "a", Value: []byte("2")}}))
	require.NoError(t, o.ApplyReserve(3, "tx3", []Write{{Namespace: "cc", Key: "b", Value: []byte("3")}}))
	require.NoError(t, o.ApplyDrop(4, "tx1"))
	require.NoError(t, o.ApplyCommit(5, 5, "tx2"))
	require.Equal(t, Size{Keys: 2, Versions: 3, Producers: 3, Resolved: 2, Heights: 1}, o.Size())

	// tx1 was resolved before the horizon and is forgotten; tx2 was resolved at it
	require.NoError(t, o.ApplyHorizon(6, 5))
	require.Equal(t, Size{Keys: 2, Versions: 2, Producers: 2, Resolved: 1, Heights: 1}, o.Size())
	require.Equal(t, uint64(5), o.Horizon())

	_, err := o.ViewAt(4)
	require.ErrorContains(t, err, "overlay index 4 is below the horizon 5")
	v0, err := o.ViewAt(0)
	require.NoError(t, err, "the empty view is always served")
	requireNoEntry(t, v0, "a")
	v5, err := o.ViewAt(5)
	require.NoError(t, err)
	requireNoEntry(t, v5, "a")
	requireEntry(t, v5, "b", "3", "tx3")
	v5.Release() // views in use keep what they can see (VL-12)

	// a lower horizon changes nothing; one beyond its own entry is invalid
	require.NoError(t, o.ApplyHorizon(7, 3))
	require.Equal(t, uint64(5), o.Horizon())
	require.ErrorContains(t, o.ApplyHorizon(8, 9), "beyond its entry's index 8")

	// later horizons keep the last required height before them
	require.NoError(t, o.ApplyCommit(8, 9, "tx3"))
	require.NoError(t, o.ApplyHorizon(9, 9))
	require.Equal(t, Size{Heights: 1}, o.Size())
	require.Equal(t, uint64(10), o.RequiredHeight(9))
	require.NoError(t, o.ApplyHorizon(10, 10))
	require.Equal(t, uint64(10), o.RequiredHeight(10))
}

func TestRestoreOverlay(t *testing.T) {
	o, err := RestoreOverlay(9, 10, 4, []Reserved{
		{Index: 3, Producer: "tx3", Writes: []Write{{Namespace: "cc", Key: "a", Value: []byte("3")}}},
		{Index: 7, Producer: "tx7", Writes: []Write{{Namespace: "cc", Key: "a", Value: []byte("7")}}},
	})
	require.NoError(t, err)
	require.Equal(t, uint64(9), o.AppliedIndex())
	require.Equal(t, uint64(10), o.Horizon())
	require.Equal(t, uint64(4), o.RequiredHeight(9))
	_, err = o.ViewAt(9)
	require.ErrorContains(t, err, "below the horizon")

	require.NoError(t, o.ApplyDrop(10, "tx7"))
	v, err := o.ViewAt(10)
	require.NoError(t, err)
	requireEntry(t, v, "a", "3", "tx3")
	require.Equal(t, uint64(4), o.RequiredHeight(10))

	_, err = RestoreOverlay(5, 7, 0, nil)
	require.ErrorContains(t, err, "horizon 7 is beyond its index 5")
	_, err = RestoreOverlay(5, 6, 0, []Reserved{{Index: 6, Producer: "tx6"}})
	require.ErrorContains(t, err, "reservation 6 is beyond its index 5")
	_, err = RestoreOverlay(5, 6, 0, []Reserved{{Index: 3, Producer: "tx3"}, {Index: 2, Producer: "tx2"}})
	require.ErrorContains(t, err, "not after applied index 3")
	o, err = RestoreOverlay(0, 0, 0, nil)
	require.NoError(t, err)
	require.Equal(t, Size{}, o.Size())
}

// TestViewIsStableAcrossAHorizon is the regression test of issue VL-12: a horizon
// that passes the index of a view in use must not take away what that view can
// see, or a simulation running on it would read a value change mid-run
func TestViewIsStableAcrossAHorizon(t *testing.T) {
	o := NewOverlay()
	require.NoError(t, o.ApplyReserve(1, "p1", []Write{{Namespace: "ns", Key: "a", Value: []byte("v1")}}))
	require.NoError(t, o.ApplyReserve(2, "p2", []Write{{Namespace: "ns", Key: "a", Value: []byte("v2")}}))
	require.NoError(t, o.ApplyCommit(3, 9, "p2"))

	view, err := o.ViewAt(2)
	require.NoError(t, err)
	got := func(v View) string {
		e, ok := v.Get("ns", "a")
		require.True(t, ok)
		return string(e.Value)
	}
	require.Equal(t, "v2", got(view), "p2 committed after index 2, so the view still sees it")

	// a horizon at 4 forgets producers resolved before 4, p2 included...
	require.NoError(t, o.ApplyHorizon(4, 4))
	_, err = o.ViewAt(2)
	require.ErrorContains(t, err, "below the horizon", "no new view below the horizon")
	// ...but not while a view that sees it is in use
	require.Equal(t, "v2", got(view), "the view in use is unchanged")
	require.Equal(t, 1, o.Size().Views)

	view.Release()
	view.Release() // idempotent
	require.Zero(t, o.Size().Views)
	require.Equal(t, 1, o.Size().Producers, "p2 is forgotten once the view is released; p1 is pending")
	views := o.Size().Versions
	require.Equal(t, 1, views, "only p1's version remains")
}

func TestViewsAreCountedPerIndex(t *testing.T) {
	o := NewOverlay()
	require.NoError(t, o.ApplyReserve(1, "p1", []Write{{Namespace: "ns", Key: "a", Value: []byte("v1")}}))
	require.NoError(t, o.ApplyDrop(2, "p1"))
	v1, err := o.ViewAt(1)
	require.NoError(t, err)
	v2, err := o.ViewAt(1)
	require.NoError(t, err)
	empty, err := o.ViewAt(0)
	require.NoError(t, err)
	require.NoError(t, o.ApplyHorizon(3, 3))
	require.Equal(t, 2, o.Size().Views, "the empty view at 0 is not counted")
	empty.Release()
	v1.Release()
	require.Equal(t, 1, o.Size().Producers, "p1 is kept while another view at 1 is in use")
	v2.Release()
	require.Zero(t, o.Size().Producers)
	require.Zero(t, o.Size().Views)
}

// Releasing a view at or above the horizon cannot free anything (a view keeps
// only producers resolved after its index and before the horizon), so it must not
// scan every resolved producer: endorsements release views at the current index
// all the time, under the overlay's write lock
func TestReleaseAboveTheHorizonDoesNotCollect(t *testing.T) {
	o := NewOverlay()
	require.NoError(t, o.ApplyReserve(1, "p1", []Write{{Namespace: "ns", Key: "a", Value: []byte("v1")}}))
	require.NoError(t, o.ApplyCommit(2, 9, "p1"))
	require.NoError(t, o.ApplyReserve(3, "p3", []Write{{Namespace: "ns", Key: "a", Value: []byte("v3")}}))
	require.NoError(t, o.ApplyHorizon(4, 2))
	before := o.collections
	for range 10 {
		v, err := o.ViewAt(4)
		require.NoError(t, err)
		v.Release()
	}
	require.Equal(t, before, o.collections, "no scan when views at or above the horizon are released")

	// a view below a later horizon still frees what it kept when released
	v, err := o.ViewAt(2)
	require.NoError(t, err)
	require.NoError(t, o.ApplyCommit(5, 10, "p3"))
	require.NoError(t, o.ApplyHorizon(6, 6))
	require.Equal(t, 1, o.Size().Resolved, "p3 is kept for the view at 2")
	v.Release()
	require.Zero(t, o.Size().Resolved, "and forgotten once it is released")
}
