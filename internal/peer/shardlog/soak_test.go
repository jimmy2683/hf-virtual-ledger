/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"context"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"os"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	cb "github.com/hyperledger/fabric-protos-go-apiv2/common"
	mspproto "github.com/hyperledger/fabric-protos-go-apiv2/msp"
	pb "github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
	"github.com/hyperledger/fabric/core/ledger/speculative"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/hyperledger/fabric/msp"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/stretchr/testify/require"
)

// The soak test's stubs record nothing, so that only the shard log can grow.

type nopACL struct{}

func (nopACL) CheckACL(string, string, any) error { return nil }

type soakIdentity struct{ msp.Identity }

func (soakIdentity) Validate() error             { return nil }
func (soakIdentity) Verify([]byte, []byte) error { return nil }

func (soakIdentity) GetMSPIdentifier() string                        { return "Org1MSP" }
func (soakIdentity) SatisfiesPrincipal(*mspproto.MSPPrincipal) error { return nil }

type soakDeserializer struct{ msp.IdentityDeserializer }

func (soakDeserializer) DeserializeIdentity([]byte) (msp.Identity, error) {
	return soakIdentity{}, nil
}

type soakDeserializers struct{}

func (soakDeserializers) IdentityDeserializer(string) (msp.IdentityDeserializer, error) {
	return soakDeserializer{}, nil
}

func (soakDeserializers) CheckEndorsementPolicy(string, string, []*protoutil.SignedData) error {
	return nil
}

// soakBroadcaster commits every broadcast transaction in a block of its own: most
// are valid, some fail validation, and a few are lost by the ordering service
type soakBroadcaster struct {
	ledger *stubBlockLedger
}

func (b *soakBroadcaster) BroadcastInOrder(_ context.Context, _ string, env *cb.Envelope) error {
	payload, err := protoutil.UnmarshalPayload(env.GetPayload())
	if err != nil {
		return err
	}
	chdr, err := protoutil.UnmarshalChannelHeader(payload.GetHeader().GetChannelHeader())
	if err != nil {
		return err
	}
	h := fnv.New32a()
	h.Write([]byte(chdr.GetTxId()))
	switch fate := h.Sum32() % 20; {
	case fate == 0:
		// lost: no outcome ever arrives
	case fate <= 3:
		b.ledger.commit(testBlock(endorserTx(chdr.GetTxId(), pb.TxValidationCode_MVCC_READ_CONFLICT)))
	default:
		b.ledger.commit(testBlock(endorserTx(chdr.GetTxId(), pb.TxValidationCode_VALID)))
	}
	return nil
}

type soakSample struct {
	log     logSize
	a, b    speculative.Size
	elapsed time.Duration
}

// overlayOf returns the replica's current overlay; a snapshot or a new epoch
// replaces it while the test samples
func overlayOf(rs *replicaShard) *speculative.Overlay {
	rs.mu.RLock()
	defer rs.mu.RUnlock()
	return rs.overlay
}

func soakDuration(t *testing.T) time.Duration {
	if v := os.Getenv("VL_SOAK_DURATION"); v != "" {
		d, err := time.ParseDuration(v)
		require.NoError(t, err)
		return d
	}
	return 10 * time.Second
}

// TestSoak runs a compressed workload of reservations that are submitted,
// abandoned, invalid or lost, with short timeouts, and checks that what the
// sequencer and two replicas hold stays flat, and that a replica that joined from
// a snapshot serves the same views as one that replicated from the start.
// VL_SOAK_DURATION sets its length (default 10s).
func TestSoak(t *testing.T) {
	if testing.Short() {
		t.Skip("soak test")
	}
	duration := soakDuration(t)
	const retention = 300 * time.Millisecond
	seq, err := NewSequencer(SequencerConfig{
		Shards:              map[string][]string{testChannel: {testShard}},
		ParentWaitTimeout:   50 * time.Millisecond,
		BroadcastTimeout:    time.Second,
		ReservationTTL:      50 * time.Millisecond,
		CommitTimeout:       150 * time.Millisecond,
		ViewRetention:       retention,
		MaxLiveReservations: 1 << 20,
	}, nopACL{}, soakDeserializers{})
	require.NoError(t, err)
	ledger := newStubBlockLedger(1)
	ledger.keep = 1000
	ledgers := &stubLedgers{}
	ledgers.join(testChannel, ledger)
	seq.SetBroadcaster(&soakBroadcaster{ledger: ledger})
	l := seq.slots[shardKey{testChannel, testShard}].log

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go seq.Run(ctx, ledgers, 5*time.Millisecond)
	early, late := NewReplica(ledgers), NewReplica(ledgers)
	early.Track(testChannel, testShard)
	go early.Replicate(ctx, &LocalSource{Sequencer: seq}, testChannel, testShard, 5*time.Millisecond)

	keys := make([]string, 200)
	for i := range keys {
		keys[i] = fmt.Sprintf("acct%d", i)
	}
	start := time.Now()
	var samples []soakSample
	var mu sync.Mutex
	sampleOnce := func() {
		s := soakSample{log: l.size(), elapsed: time.Since(start)}
		if rs := early.shard(testChannel, testShard, false); rs != nil {
			s.a = overlayOf(rs).Size()
		}
		if rs := late.shard(testChannel, testShard, false); rs != nil {
			s.b = overlayOf(rs).Size()
		}
		mu.Lock()
		samples = append(samples, s)
		mu.Unlock()
	}

	var heapMiddle uint64
	lateStarted := false
	rng := rand.New(rand.NewPCG(1, 2))
	last := map[string]struct {
		txID, value string
	}{}
	reserved, confirmed, rejected := 0, 0, 0
	nextSample := time.Now()
	for n := 0; time.Since(start) < duration; n++ {
		if time.Now().After(nextSample) {
			sampleOnce()
			nextSample = time.Now().Add(100 * time.Millisecond)
		}
		if !lateStarted && time.Since(start) > duration*2/5 {
			lateStarted = true
			late.Track(testChannel, testShard)
			go late.Replicate(ctx, &LocalSource{Sequencer: seq}, testChannel, testShard, 5*time.Millisecond)
			runtime.GC()
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			heapMiddle = m.HeapAlloc
		}

		key := keys[rng.IntN(len(keys))]
		value := strconv.Itoa(n)
		parent, isChild := last[key]
		isChild = isChild && rng.IntN(5) == 0
		sp, spBytes := signedProposal(t, testChannel, testShard, fmt.Sprintf("client%d", n%50))
		respBytes := endorsedResponse(t, sp, 200, func(b *rwsetutil.RWSetBuilder) {
			if isChild {
				b.AddToSpecReadSet(testShard, key, parent.txID, valueHash(parent.value))
			} else {
				b.AddToReadSet(testShard, key, nil)
			}
			b.AddToWriteSet(testShard, key, []byte(value))
		})
		_, err := seq.Reserve(ctx, &shardlogpb.ReserveRequest{
			Channel: testChannel, Shard: testShard, Snapshot: l.position(),
			SignedProposal: spBytes, ProposalResponse: respBytes,
		})
		if err != nil {
			rejected++ // a conflict or a dropped parent: expected under this workload
			continue
		}
		reserved++
		txID := txIDOf(t, sp)
		last[key] = struct{ txID, value string }{txID, value}
		if rng.IntN(10) < 3 {
			continue // abandoned: it expires
		}
		if confirm(&sequencerFixture{seq: seq}, envelopeFor(t, sp, respBytes, fmt.Sprintf("client%d", n%50))) == nil {
			confirmed++
		}
	}

	// let everything resolve, then compare the replicas at the tail
	time.Sleep(2 * (retention + 150*time.Millisecond))
	require.Eventually(t, func() bool {
		tail := l.position().GetIndex()
		a, b := early.shard(testChannel, testShard, false), late.shard(testChannel, testShard, false)
		return a != nil && b != nil && overlayOf(a).AppliedIndex() == tail && overlayOf(b).AppliedIndex() == tail
	}, 10*time.Second, 10*time.Millisecond, "both replicas catch up")
	sampleOnce()
	cancel()
	a, b := early.shard(testChannel, testShard, false), late.shard(testChannel, testShard, false)
	requireSameViews(t, a, b, max(overlayOf(a).Horizon(), 1), overlayOf(a).AppliedIndex(), keys)

	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	t.Logf("%s: %d reserved, %d confirmed, %d rejected; log tail %d, horizon %d; heap %d KiB at 40%% and %d KiB at the end",
		duration, reserved, confirmed, rejected, l.position().GetIndex(), overlayOf(a).Horizon(), heapMiddle/1024, m.HeapAlloc/1024)

	// flat: the last third never holds much more than the middle third
	mu.Lock()
	defer mu.Unlock()
	third := len(samples) / 3
	require.Greater(t, third, 2, "enough samples")
	metrics := map[string]func(soakSample) int{
		"log entries":         func(s soakSample) int { return s.log.entries },
		"carried reserves":    func(s soakSample) int { return s.log.carried },
		"reservations":        func(s soakSample) int { return s.log.reserved },
		"pending":             func(s soakSample) int { return s.log.pending },
		"admission keys":      func(s soakSample) int { return s.log.lastWrite },
		"tail samples":        func(s soakSample) int { return s.log.samples },
		"overlay versions":    func(s soakSample) int { return s.a.Versions },
		"overlay producers":   func(s soakSample) int { return s.a.Producers },
		"overlay resolved":    func(s soakSample) int { return s.a.Resolved },
		"overlay heights":     func(s soakSample) int { return s.a.Heights },
		"restored versions":   func(s soakSample) int { return s.b.Versions },
		"restored producers":  func(s soakSample) int { return s.b.Producers },
		"restored resolved":   func(s soakSample) int { return s.b.Resolved },
		"restored heights":    func(s soakSample) int { return s.b.Heights },
		"overlay keys (<200)": func(s soakSample) int { return s.a.Keys },
	}
	for name, metric := range metrics {
		middle, end := 0, 0
		for _, s := range samples[third : 2*third] {
			middle = max(middle, metric(s))
		}
		for _, s := range samples[2*third:] {
			end = max(end, metric(s))
		}
		t.Logf("%-20s max %6d in the middle third, %6d in the last", name, middle, end)
		require.LessOrEqual(t, end, 2*middle+64, "%s grows", name)
	}
	require.Less(t, samples[len(samples)-1].log.reserved, reserved/4, "the sequencer forgets resolved reservations")
}
