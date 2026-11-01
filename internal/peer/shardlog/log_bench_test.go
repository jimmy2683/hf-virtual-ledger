/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"strconv"
	"testing"
	"time"
)

// BenchmarkReserveCriticalSection measures the part of a reservation that runs
// under the shard's mutex (admission check, append, bookkeeping), which bounds a
// shard's throughput however many cores verify signatures in parallel. Each
// reservation reads and writes two of 4096 keys, and is resolved soon after, as
// in the benchmark's transfers.
func BenchmarkReserveCriticalSection(b *testing.B) {
	l := newShardLog(7, 0)
	now := time.Unix(1000, 0)
	keys := make([]string, 4096)
	for i := range keys {
		keys[i] = "acct" + strconv.Itoa(i)
	}
	ids := make([]string, b.N)
	for i := range ids {
		ids[i] = "tx" + strconv.Itoa(i)
	}
	b.ResetTimer()
	for i := range b.N {
		k1, k2 := keys[(i*7)%len(keys)], keys[(i*13+1)%len(keys)]
		if _, err := l.reserve(l.position(), res(ids[i], []string{k1, k2}, writes(k1, k2)), now); err != nil {
			b.Fatal(err)
		}
		if i >= 100 && i%100 == 0 {
			// resolve a block of earlier reservations, as the outcome reader does
			outcomes := make([]txOutcome, 0, 100)
			for _, id := range ids[i-100 : i] {
				outcomes = append(outcomes, txOutcome{txID: id, valid: true})
			}
			l.resolveBlock(uint64(i), outcomes)
		}
		if i%10000 == 0 {
			l.advanceHorizon(now, 0)
		}
	}
}
