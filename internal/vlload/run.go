/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package vlload

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"github.com/pkg/errors"
)

var valid = peer.TxValidationCode_VALID.String()

// Config is one worker's part of a run
type Config struct {
	// Worker names this worker in the results; workers of one run must differ
	Worker string
	// Clients is the number of concurrent clients (closed loop: each sends its
	// next transfer when the last committed; open loop: the bound on transfers
	// in flight)
	Clients int
	// Rate, when positive, makes the load open loop: transfers start at this
	// many per second whatever the system's speed; zero means closed loop
	Rate float64
	// Hot is the number of accounts all workers share; fewer means more contention
	Hot int
	// Prefix names the accounts (Prefix0 ... Prefix<Hot-1>); the same on every worker
	Prefix string
	// Duration is the measured window; transfers still running at its end are
	// finished, but not counted as goodput
	Duration time.Duration
	// MaxAttempts bounds the attempts of one transfer; zero means
	// DefaultMaxAttempts
	MaxAttempts int
	// Seed makes the transfers reproducible; workers use different streams
	Seed uint64
	// StartAt, when set, is when the measured window starts on every worker
	StartAt time.Time
}

// Result is what one worker observed. Workers' results are merged by Merge.
type Result struct {
	Worker    string    `json:"worker"`
	Mode      string    `json:"mode"`
	Clients   int       `json:"clients"`
	Rate      float64   `json:"rate,omitempty"`
	Hot       int       `json:"hot"`
	Prefix    string    `json:"prefix"`
	Start     time.Time `json:"start"`
	DurationS float64   `json:"durationSeconds"`

	// Attempts counts every attempt by outcome: a validation code (VALID,
	// MVCC_READ_CONFLICT, SPECULATIVE_READ_CONFLICT, ...) or the failed stage
	// and gRPC code (endorse:Aborted is a reservation conflict)
	Attempts map[string]int `json:"attempts"`
	// Committed is the goodput count: transfers committed within the window
	Committed int `json:"committed"`
	// Late committed after the window; GaveUp hit MaxAttempts; Dropped (open
	// loop) found every client busy when due
	Late    int `json:"late"`
	GaveUp  int `json:"gaveUp"`
	Dropped int `json:"dropped,omitempty"`
	// PerClient is each client's goodput, for fairness
	PerClient []int `json:"perClient"`
	// OpMs is each committed transfer's latency from its first attempt, retries
	// included; TxMs the latency of the attempt that committed; EndorseMs every
	// endorsement that succeeded
	OpMs []float64 `json:"opMs"`
	// UnfinishedMs is, for every transfer that did not commit within the window,
	// the time from its first attempt until it gave up or the window ended (a lower
	// bound); with OpMs it gives latencies that do not leave unfinished transfers out
	UnfinishedMs []float64 `json:"unfinishedMs,omitempty"`
	TxMs         []float64 `json:"txMs"`
	EndorseMs    []float64 `json:"endorseMs"`
	// Timeline is the transfers committed in each second of the window
	Timeline []int `json:"timeline"`
	// Deltas is, per account, the sum of every committed transfer (late ones
	// too); Ambiguous lists transfers whose outcome is unknown
	Deltas    map[string]int64 `json:"deltas"`
	Ambiguous []Transfer       `json:"ambiguous,omitempty"`
}

// Run drives transfers through the clients (round robin) and returns what was observed
func Run(ctx context.Context, cfg Config, clients []*Client) (*Result, error) {
	if cfg.Clients <= 0 || cfg.Hot < 2 || cfg.Duration <= 0 || len(clients) == 0 {
		return nil, errors.New("a run needs clients, at least two hot accounts, a duration and a gateway")
	}
	if cfg.MaxAttempts == 0 {
		cfg.MaxAttempts = DefaultMaxAttempts
	}
	if !cfg.StartAt.IsZero() {
		select {
		case <-time.After(time.Until(cfg.StartAt)):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	r := &recorder{Result: Result{
		Worker: cfg.Worker, Mode: "closed", Clients: cfg.Clients, Rate: cfg.Rate, Hot: cfg.Hot, Prefix: cfg.Prefix,
		Attempts: map[string]int{}, PerClient: make([]int, cfg.Clients), Deltas: map[string]int64{},
		Timeline: make([]int, int(cfg.Duration.Seconds()+0.999)),
	}}
	if cfg.Rate > 0 {
		r.Mode = "open"
	}
	start := time.Now()
	r.Start = start
	deadline := start.Add(cfg.Duration)
	// transfers in flight at the deadline finish, bounded by a grace period
	runCtx, cancel := context.WithDeadline(ctx, deadline.Add(2*time.Minute))
	defer cancel()

	transferFor := func(rng *rand.Rand) *Transfer {
		a := rng.IntN(cfg.Hot)
		b := (a + 1 + rng.IntN(cfg.Hot-1)) % cfg.Hot
		return &Transfer{From: fmt.Sprintf("%s%d", cfg.Prefix, a), To: fmt.Sprintf("%s%d", cfg.Prefix, b), Amount: 1 + rng.Int64N(100)}
	}
	var wg sync.WaitGroup
	if cfg.Rate <= 0 {
		for i := range cfg.Clients {
			wg.Go(func() {
				c := clients[i%len(clients)]
				// one stream for the transfers, another for the retry jitter, so that
				// every system draws the same transfers whatever its retries
				rng := rand.New(rand.NewPCG(cfg.Seed, uint64(i)))
				jitter := rand.New(rand.NewPCG(cfg.Seed, uint64(i)|1<<32))
				for time.Now().Before(deadline) && runCtx.Err() == nil {
					r.transfer(runCtx, c, i, transferFor(rng), start, deadline, cfg.MaxAttempts, jitter)
				}
			})
		}
	} else {
		// open loop: a transfer is due every 1/Rate; it runs on a free client
		free := make(chan int, cfg.Clients)
		for i := range cfg.Clients {
			free <- i
		}
		rng := rand.New(rand.NewPCG(cfg.Seed, 0))
		interval := time.Duration(float64(time.Second) / cfg.Rate)
		for due := start; due.Before(deadline); due = due.Add(interval) {
			time.Sleep(time.Until(due))
			if runCtx.Err() != nil {
				break
			}
			select {
			case i := <-free:
				t, txRNG := transferFor(rng), rand.New(rand.NewPCG(cfg.Seed, rng.Uint64()))
				wg.Go(func() {
					r.transfer(runCtx, clients[i%len(clients)], i, t, start, deadline, cfg.MaxAttempts, txRNG)
					free <- i
				})
			default:
				r.mu.Lock()
				r.Dropped++
				r.mu.Unlock()
			}
		}
	}
	wg.Wait()
	r.DurationS = cfg.Duration.Seconds()
	return &r.Result, nil
}

type recorder struct {
	mu sync.Mutex
	Result
}

// transfer retries t until it commits, gives up, or the window ends
func (r *recorder) transfer(ctx context.Context, c *Client, client int, t *Transfer, start, deadline time.Time, maxAttempts int, rng *rand.Rand) {
	opStart := time.Now()
	for attempt := 1; ; attempt++ {
		outcome, tm := c.Attempt(ctx, t)
		now := time.Now()
		r.mu.Lock()
		r.Attempts[outcome]++
		if tm.Endorse > 0 {
			r.EndorseMs = append(r.EndorseMs, ms(tm.Endorse))
		}
		done := outcome == valid
		switch {
		case done && !now.After(deadline):
			r.Committed++
			r.PerClient[client]++
			r.OpMs = append(r.OpMs, ms(now.Sub(opStart)))
			r.TxMs = append(r.TxMs, ms(tm.Total))
			if s := int(now.Sub(start) / time.Second); s < len(r.Timeline) {
				r.Timeline[s]++
			}
		case done:
			r.Late++
			r.UnfinishedMs = append(r.UnfinishedMs, ms(deadline.Sub(opStart)))
		case ambiguous(outcome):
			r.Ambiguous = append(r.Ambiguous, *t)
		case attempt == maxAttempts:
			r.GaveUp++
			r.UnfinishedMs = append(r.UnfinishedMs, ms(earlier(now, deadline).Sub(opStart)))
		case now.After(deadline) || ctx.Err() != nil:
			r.UnfinishedMs = append(r.UnfinishedMs, ms(earlier(now, deadline).Sub(opStart)))
		}
		if done {
			r.Deltas[t.From] -= t.Amount
			r.Deltas[t.To] += t.Amount
		}
		r.mu.Unlock()
		if done || ambiguous(outcome) || attempt == maxAttempts || now.After(deadline) || ctx.Err() != nil {
			return
		}
		// a short jittered pause, so that clients that conflicted do not retry in step
		time.Sleep(time.Duration(1+rng.IntN(5*min(attempt, 4))) * time.Millisecond)
	}
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func earlier(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// DefaultMaxAttempts is how many attempts a transfer gets before it gives up, the
// same as in the integration benchmark (integration/vlbench)
const DefaultMaxAttempts = 50
