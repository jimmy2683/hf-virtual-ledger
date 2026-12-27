/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package speculative

import (
	"cmp"
	"context"
	"slices"
	"sync"

	"github.com/pkg/errors"
)

// Write is one public write of a reserved transaction
type Write struct {
	Namespace string
	Key       string
	Value     []byte
	IsDelete  bool
}

// Entry is what a View returns for a key: the value an uncommitted (or not yet
// reconciled) transaction wrote, and that transaction's ID
type Entry struct {
	Value    []byte
	IsDelete bool
	Producer string
}

// View is the overlay of one shard as of one log index. It is immutable until
// released: what it can see is kept even when a horizon passes its index.
type View interface {
	// Index returns the log index the view was taken at
	Index() uint64
	// Get returns the overlay entry for a key, if any
	Get(namespace, key string) (Entry, bool)
	// Release ends the view's use, letting the overlay forget what only it could
	// see; it may be called more than once
	Release()
}

type nsKey struct {
	ns, key string
}

type overlayVersion struct {
	index    uint64
	producer string
	value    []byte
	isDelete bool
}

// Overlay holds the speculative writes of one shard as a pure function of an
// ordered log: every replica that applies the same entries in the same order
// returns the same view for the same index. Entries are applied with strictly
// increasing indices; index 0 means "nothing applied".
type Overlay struct {
	mu       sync.RWMutex
	applied  uint64
	advanced chan struct{} // closed and replaced whenever applied grows
	versions map[nsKey][]overlayVersion
	writes   map[string][]nsKey // producer -> the keys it wrote
	resolved map[string]uint64  // producer -> index of the entry that dropped or committed it
	heights  []requiredHeight   // in index order, with non-decreasing heights
	horizon  uint64             // views below it are refused; what only they could see is forgotten
	active   map[uint64]int     // index -> views at it taken and not yet released
	// collections counts the scans of resolved producers (for tests)
	collections int
}

// requiredHeight is the ledger height that views at index or later need
type requiredHeight struct {
	index, height uint64
}

// NewOverlay returns an empty overlay
func NewOverlay() *Overlay {
	return &Overlay{
		advanced: make(chan struct{}),
		versions: make(map[nsKey][]overlayVersion),
		writes:   make(map[string][]nsKey),
		resolved: make(map[string]uint64),
		active:   make(map[uint64]int),
	}
}

// Reserved is a reservation that a snapshot carries, with its original index
type Reserved struct {
	Index    uint64
	Producer string
	Writes   []Write
}

// RestoreOverlay returns the overlay of a log as of index applied, from a snapshot
// of it: the horizon, the ledger height that views at applied need, and the
// reservations before applied that views at or after the horizon can see, in index
// order. For every view at or after the horizon it equals the overlay of a replica
// that applied the whole log.
func RestoreOverlay(applied, horizon, height uint64, reserves []Reserved) (*Overlay, error) {
	if horizon > applied+1 {
		return nil, errors.Errorf("snapshot horizon %d is beyond its index %d", horizon, applied)
	}
	o := NewOverlay()
	for _, r := range reserves {
		if r.Index > applied {
			return nil, errors.Errorf("snapshot reservation %d is beyond its index %d", r.Index, applied)
		}
		if err := o.ApplyReserve(r.Index, r.Producer, r.Writes); err != nil {
			return nil, err
		}
	}
	o.applied = applied
	o.horizon = horizon
	if height > 0 {
		o.heights = []requiredHeight{{index: applied, height: height}}
	}
	return o, nil
}

func (o *Overlay) checkNext(index uint64) error {
	if index <= o.applied {
		return errors.Errorf("overlay entry index %d is not after applied index %d", index, o.applied)
	}
	return nil
}

func (o *Overlay) advanceTo(index uint64) {
	o.applied = index
	close(o.advanced)
	o.advanced = make(chan struct{})
}

// ApplyReserve applies a reservation: producer's writes become visible to views
// taken at index or later
func (o *Overlay) ApplyReserve(index uint64, producer string, writes []Write) error {
	if producer == "" {
		return errors.New("reservation without producer")
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := o.checkNext(index); err != nil {
		return err
	}
	if _, ok := o.resolved[producer]; ok {
		return errors.Errorf("producer %s was already resolved", producer)
	}
	for _, w := range writes {
		k := nsKey{w.Namespace, w.Key}
		o.versions[k] = append(o.versions[k], overlayVersion{
			index:    index,
			producer: producer,
			value:    append([]byte(nil), w.Value...),
			isDelete: w.IsDelete,
		})
		o.writes[producer] = append(o.writes[producer], k)
	}
	o.advanceTo(index)
	return nil
}

// ApplyHorizon applies a horizon entry: views below horizon are refused from now
// on, and the writes of producers resolved before it are forgotten, since no
// later view can see them. A horizon below the current one changes nothing.
func (o *Overlay) ApplyHorizon(index, horizon uint64) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := o.checkNext(index); err != nil {
		return err
	}
	if horizon > index {
		return errors.Errorf("horizon %d is beyond its entry's index %d", horizon, index)
	}
	if horizon > o.horizon {
		o.horizon = horizon
		o.collectLocked()
	}
	o.advanceTo(index)
	return nil
}

// collectLocked forgets what no view at or after the horizon, and no view still
// in use, can see. A producer resolved at index at is hidden from views at or
// after at, so it may go once at is at most the lowest index in use.
func (o *Overlay) collectLocked() {
	o.collections++
	lowestActive, anyActive := uint64(0), false
	for index := range o.active {
		if !anyActive || index < lowestActive {
			lowestActive, anyActive = index, true
		}
	}
	for producer, at := range o.resolved {
		if at >= o.horizon || (anyActive && at > lowestActive) {
			continue
		}
		for _, k := range o.writes[producer] {
			kept := slices.DeleteFunc(o.versions[k], func(v overlayVersion) bool { return v.producer == producer })
			if len(kept) == 0 {
				delete(o.versions, k)
			} else {
				o.versions[k] = kept
			}
		}
		delete(o.writes, producer)
		delete(o.resolved, producer)
	}
	// the last required height before the horizon still applies to views after it
	i, _ := slices.BinarySearchFunc(o.heights, o.horizon, func(h requiredHeight, target uint64) int {
		return cmp.Compare(h.index, target)
	})
	if i > 1 {
		o.heights = slices.Clone(o.heights[i-1:])
	}
}

// Size describes how much an overlay holds
type Size struct {
	Keys, Versions, Producers, Resolved, Heights int
	// Views is the number of views taken at a non-zero index and not released
	Views int
}

// Size returns how much the overlay holds
func (o *Overlay) Size() Size {
	o.mu.RLock()
	defer o.mu.RUnlock()
	s := Size{Keys: len(o.versions), Producers: len(o.writes), Resolved: len(o.resolved), Heights: len(o.heights)}
	for _, n := range o.active {
		s.Views += n
	}
	for _, versions := range o.versions {
		s.Versions += len(versions)
	}
	return s
}

// Horizon returns the index below which views are refused
func (o *Overlay) Horizon() uint64 {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.horizon
}

// ApplyDrop applies a drop: views taken at index or later no longer see the
// producers' writes, and fall back to the previous version of each key
func (o *Overlay) ApplyDrop(index uint64, producers ...string) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := o.checkNext(index); err != nil {
		return err
	}
	o.resolveLocked(index, producers)
	o.advanceTo(index)
	return nil
}

// ApplyCommit applies a commit in block: views taken at index or later no longer
// see the producers' writes, which they read from a ledger of height above block
func (o *Overlay) ApplyCommit(index, block uint64, producers ...string) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := o.checkNext(index); err != nil {
		return err
	}
	o.resolveLocked(index, producers)
	height := block + 1
	if n := len(o.heights); n > 0 {
		height = max(height, o.heights[n-1].height)
	}
	o.heights = append(o.heights, requiredHeight{index: index, height: height})
	o.advanceTo(index)
	return nil
}

func (o *Overlay) resolveLocked(index uint64, producers []string) {
	for _, p := range producers {
		if _, ok := o.resolved[p]; !ok {
			o.resolved[p] = index
		}
	}
}

// RequiredHeight returns the ledger height a view at index needs: above every
// block that a commit entry at or before index refers to (0 when there is none)
func (o *Overlay) RequiredHeight(index uint64) uint64 {
	o.mu.RLock()
	defer o.mu.RUnlock()
	// the first entry after index; the one before it applies
	i, _ := slices.BinarySearchFunc(o.heights, index+1, func(h requiredHeight, target uint64) int {
		return cmp.Compare(h.index, target)
	})
	if i == 0 {
		return 0
	}
	return o.heights[i-1].height
}

// AppliedIndex returns the highest applied index
func (o *Overlay) AppliedIndex() uint64 {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.applied
}

// WaitFor blocks until index has been applied or ctx is done
func (o *Overlay) WaitFor(ctx context.Context, index uint64) error {
	for {
		o.mu.RLock()
		applied, advanced := o.applied, o.advanced
		o.mu.RUnlock()
		if applied >= index {
			return nil
		}
		select {
		case <-advanced:
		case <-ctx.Done():
			return errors.Wrapf(ctx.Err(), "overlay index %d not applied (applied %d)", index, applied)
		}
	}
}

// ViewAt returns the view as of index, which must already be applied. The view
// keeps what it can see until it is released.
func (o *Overlay) ViewAt(index uint64) (View, error) {
	// the write lock makes the horizon check and the registration one step, so
	// that no collection can run between them
	o.mu.Lock()
	defer o.mu.Unlock()
	if index > o.applied {
		return nil, errors.Errorf("overlay index %d not applied (applied %d)", index, o.applied)
	}
	if index != 0 && index < o.horizon {
		return nil, errors.Errorf("overlay index %d is below the horizon %d", index, o.horizon)
	}
	if index != 0 {
		// index 0 sees nothing, so nothing needs keeping for it
		o.active[index]++
	}
	return &overlayView{overlay: o, index: index}, nil
}

type overlayView struct {
	overlay  *Overlay
	index    uint64
	released sync.Once
}

func (v *overlayView) Release() {
	if v.index == 0 {
		return
	}
	v.released.Do(func() {
		o := v.overlay
		o.mu.Lock()
		defer o.mu.Unlock()
		if o.active[v.index]--; o.active[v.index] <= 0 {
			delete(o.active, v.index)
			// what was kept for this view may now go. A view kept only producers
			// resolved after its index and before the horizon, so a view at or
			// above the horizon (most views: the horizon trails the log) kept
			// nothing, and its release needs no scan of every resolved producer.
			if v.index < o.horizon {
				o.collectLocked()
			}
		}
	})
}

func (v *overlayView) Index() uint64 {
	return v.index
}

func (v *overlayView) Get(namespace, key string) (Entry, bool) {
	o := v.overlay
	o.mu.RLock()
	defer o.mu.RUnlock()
	for _, ver := range slices.Backward(o.versions[nsKey{namespace, key}]) {
		if ver.index > v.index {
			continue
		}
		if resolvedAt, ok := o.resolved[ver.producer]; ok && resolvedAt <= v.index {
			continue
		}
		return Entry{Value: append([]byte(nil), ver.value...), IsDelete: ver.isDelete, Producer: ver.producer}, true
	}
	return Entry{}, false
}
