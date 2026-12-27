/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
)

// orderingBroadcaster records broadcasts and says whether the channel's ordering
// service preserves the order of sequential broadcasts (Raft) or not (BFT)
type orderingBroadcaster struct {
	recordingBroadcaster
	preserves bool
}

func (b *orderingBroadcaster) PreservesOrder(string) bool { return b.preserves }

// TestBFTParentOrdering covers issue VL-07: on an ordering service that may
// reorder sequential broadcasts, the committed parent ordering holds a child
// until its parent has committed, so the child is never ordered first
func TestBFTParentOrdering(t *testing.T) {
	setup := func(t *testing.T, ordering string, preserves bool) (*sequencerFixture, *orderingBroadcaster, pendingTx, pendingTx) {
		f := newSequencerFixture(t, SequencerConfig{ParentOrdering: ordering})
		b := &orderingBroadcaster{preserves: preserves}
		f.seq.SetBroadcaster(b)
		parent, child := producerAndChild(t, f)
		require.NoError(t, confirm(f, parent.envelope))
		require.Equal(t, []string{parent.txID}, b.order())
		return f, b, parent, child
	}
	confirmAsync := func(f *sequencerFixture, envelope []byte) <-chan error {
		done := make(chan error, 1)
		go func() { done <- confirm(f, envelope) }()
		return done
	}

	t.Run("committed ordering on BFT waits for the parent's commit", func(t *testing.T) {
		f, b, parent, child := setup(t, ParentOrderingCommitted, false)
		done := confirmAsync(f, child.envelope)
		select {
		case err := <-done:
			t.Fatalf("the child was confirmed before its parent committed: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
		require.Equal(t, []string{parent.txID}, b.order(), "the child is held back")

		f.seq.resolveBlock(testChannel, 5, []txOutcome{{parent.txID, true}})
		require.NoError(t, <-done)
		require.Equal(t, []string{parent.txID, child.txID}, b.order())
	})

	t.Run("committed ordering on BFT fails the child of a parent that does not commit", func(t *testing.T) {
		f, b, parent, child := setup(t, ParentOrderingCommitted, false)
		done := confirmAsync(f, child.envelope)
		time.Sleep(50 * time.Millisecond)
		f.seq.resolveBlock(testChannel, 5, []txOutcome{{parent.txID, false}})
		err := <-done
		requireCode(t, err, codes.Aborted)
		require.Equal(t, []string{parent.txID}, b.order(), "the child is never broadcast")
	})

	t.Run("committed ordering does not delay a channel that preserves order", func(t *testing.T) {
		f, b, parent, child := setup(t, ParentOrderingCommitted, true)
		require.NoError(t, confirm(f, child.envelope))
		require.Equal(t, []string{parent.txID, child.txID}, b.order())
	})

	t.Run("acknowledged ordering, the default, does not wait on BFT", func(t *testing.T) {
		f, b, parent, child := setup(t, "", false)
		require.Equal(t, ParentOrderingAcknowledged, f.seq.parentOrdering)
		require.NoError(t, confirm(f, child.envelope))
		require.Equal(t, []string{parent.txID, child.txID}, b.order())
	})

	t.Run("a broadcaster that cannot tell is treated as reordering", func(t *testing.T) {
		f := newSequencerFixture(t, SequencerConfig{ParentOrdering: ParentOrderingCommitted})
		f.seq.SetBroadcaster(&recordingBroadcaster{})
		require.True(t, f.seq.waitsForParentCommits(testChannel))
	})

	t.Run("an unknown ordering is refused", func(t *testing.T) {
		_, err := NewSequencer(SequencerConfig{ParentOrdering: "eventually"}, nopACL{}, soakDeserializers{})
		require.ErrorContains(t, err, `ParentOrdering must be "acknowledged" or "committed"`)
		_, err = ConfigFromViper(viperFrom(t, "peer:\n  shardLog:\n    enabled: true\n    shards:\n      ch: [cc]\n    sequencer:\n      enabled: true\n    bftParentOrdering: eventually\n"))
		require.ErrorContains(t, err, "peer.shardLog.bftParentOrdering must be")
	})
}
