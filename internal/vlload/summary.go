/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package vlload

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sort"

	"github.com/pkg/errors"
)

// Summary is the merged view of a run's workers
type Summary struct {
	Workers   []string `json:"workers"`
	Mode      string   `json:"mode"`
	Clients   int      `json:"clients"`
	Hot       int      `json:"hot"`
	DurationS float64  `json:"durationSeconds"`

	Committed int     `json:"committed"`
	Goodput   float64 `json:"goodputPerSecond"`
	// AbortRate is the share of attempts that did not commit
	AbortRate float64 `json:"abortRate"`
	// AttemptsPerCommit is how many attempts (endorsements started) one committed
	// transfer cost
	AttemptsPerCommit float64        `json:"attemptsPerCommit"`
	Attempts          map[string]int `json:"attempts"`
	Late              int            `json:"late"`
	GaveUp            int            `json:"gaveUp"`
	Dropped           int            `json:"dropped"`
	Ambiguous         int            `json:"ambiguous"`
	// Fairness is Jain's index of the clients' goodput: 1 when every client
	// commits as much as every other, 1/n when one client commits everything
	Fairness float64            `json:"fairness"`
	OpMs     map[string]float64 `json:"opMs"`
	// OpMsAll counts, besides the committed transfers, those that gave up or were
	// unfinished when the window ended, until then (Result.UnfinishedMs)
	OpMsAll   map[string]float64 `json:"opMsAll"`
	TxMs      map[string]float64 `json:"txMs"`
	EndorseMs map[string]float64 `json:"endorseMs"`
	Timeline  []int              `json:"timeline"`
}

// Merge combines the results of the workers of one run
func Merge(results ...*Result) (*Summary, error) {
	if len(results) == 0 {
		return nil, errors.New("no results to merge")
	}
	first := results[0]
	s := &Summary{Mode: first.Mode, Hot: first.Hot, DurationS: first.DurationS, Attempts: map[string]int{}}
	var perClient []int
	var op, tx, endorse, unfinished []float64
	seen := map[string]bool{}
	for _, r := range results {
		if r.Prefix != first.Prefix || r.Hot != first.Hot || r.Mode != first.Mode {
			return nil, errors.Errorf("worker %s ran another workload (accounts %s×%d, %s loop) than %s", r.Worker, r.Prefix, r.Hot, r.Mode, first.Worker)
		}
		if seen[r.Worker] {
			return nil, errors.Errorf("worker %s appears twice", r.Worker)
		}
		seen[r.Worker] = true
		s.Workers = append(s.Workers, r.Worker)
		s.Clients += r.Clients
		s.Committed += r.Committed
		s.Late += r.Late
		s.GaveUp += r.GaveUp
		s.Dropped += r.Dropped
		s.Ambiguous += len(r.Ambiguous)
		s.DurationS = math.Max(s.DurationS, r.DurationS)
		for k, v := range r.Attempts {
			s.Attempts[k] += v
		}
		perClient = append(perClient, r.PerClient...)
		op, tx, endorse = append(op, r.OpMs...), append(tx, r.TxMs...), append(endorse, r.EndorseMs...)
		unfinished = append(unfinished, r.UnfinishedMs...)
		for i, n := range r.Timeline {
			if i >= len(s.Timeline) {
				s.Timeline = append(s.Timeline, 0)
			}
			s.Timeline[i] += n
		}
	}
	total := 0
	for _, n := range s.Attempts {
		total += n
	}
	if s.DurationS > 0 {
		s.Goodput = float64(s.Committed) / s.DurationS
	}
	if total > 0 {
		s.AbortRate = 1 - float64(s.Attempts[valid])/float64(total)
	}
	if committed := s.Attempts[valid]; committed > 0 {
		s.AttemptsPerCommit = float64(total) / float64(committed)
	}
	s.Fairness = Jain(perClient)
	s.OpMs, s.TxMs, s.EndorseMs = percentiles(op), percentiles(tx), percentiles(endorse)
	s.OpMsAll = percentiles(append(slices.Clone(op), unfinished...))
	return s, nil
}

// Jain returns Jain's fairness index of xs
func Jain(xs []int) float64 {
	var sum, squares float64
	for _, x := range xs {
		sum += float64(x)
		squares += float64(x) * float64(x)
	}
	if squares == 0 {
		return 0
	}
	return sum * sum / (float64(len(xs)) * squares)
}

func percentiles(samples []float64) map[string]float64 {
	if len(samples) == 0 {
		return nil
	}
	s := slices.Clone(samples)
	sort.Float64s(s)
	at := func(q float64) float64 { return s[int(math.Ceil(q*float64(len(s))))-1] }
	var sum float64
	for _, v := range s {
		sum += v
	}
	return map[string]float64{"p50": at(0.50), "p95": at(0.95), "p99": at(0.99), "max": s[len(s)-1], "mean": sum / float64(len(s))}
}

// InitialBalance is the balance of an account the bank chaincode never wrote
const InitialBalance = 1_000_000_000_000

// Report is what Verify found
type Report struct {
	// Peers maps each gateway to whether its state matched the first one's
	Peers map[string]bool `json:"peers"`
	// Conserved is true when the hot accounts hold exactly their initial total
	Conserved bool `json:"conserved"`
	// Matched counts accounts whose balance equals the committed transfers;
	// Unverifiable are touched by a transfer of unknown outcome
	Matched      int      `json:"matched"`
	Mismatched   []string `json:"mismatched,omitempty"`
	Unverifiable []string `json:"unverifiable,omitempty"`
	OK           bool     `json:"ok"`
}

// Verify reads the hot accounts through every gateway and checks that every
// peer holds the same state, that money is conserved, and that each account's
// balance is exactly what the workers' committed transfers make it. It assumes
// the accounts were fresh (never written) when the run started.
func Verify(ctx context.Context, results []*Result, gateways map[string]*Client) (*Report, error) {
	if len(results) == 0 || len(gateways) == 0 {
		return nil, errors.New("verify needs results and gateways")
	}
	hot, prefix := results[0].Hot, results[0].Prefix
	accounts := make([]string, hot)
	for i := range accounts {
		accounts[i] = fmt.Sprintf("%s%d", prefix, i)
	}
	deltas, unsure := map[string]int64{}, map[string]bool{}
	for _, r := range results {
		for a, d := range r.Deltas {
			deltas[a] += d
		}
		for _, t := range r.Ambiguous {
			unsure[t.From], unsure[t.To] = true, true
		}
	}
	names := make([]string, 0, len(gateways))
	for name := range gateways {
		names = append(names, name)
	}
	sort.Strings(names)
	rep := &Report{Peers: map[string]bool{}}
	var reference map[string]int64
	for _, name := range names {
		balances, err := gateways[name].Balances(ctx, accounts)
		if err != nil {
			return nil, errors.WithMessagef(err, "reading balances through %s", name)
		}
		if reference == nil {
			reference = balances
		}
		rep.Peers[name] = maps(balances, reference)
	}
	var sum int64
	for _, a := range accounts {
		sum += reference[a]
		switch {
		case unsure[a]:
			rep.Unverifiable = append(rep.Unverifiable, a)
		case reference[a] == InitialBalance+deltas[a]:
			rep.Matched++
		default:
			rep.Mismatched = append(rep.Mismatched, a)
		}
	}
	rep.Conserved = sum == int64(hot)*InitialBalance
	rep.OK = rep.Conserved && len(rep.Mismatched) == 0
	for _, same := range rep.Peers {
		rep.OK = rep.OK && same
	}
	return rep, nil
}

func maps(a, b map[string]int64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}
