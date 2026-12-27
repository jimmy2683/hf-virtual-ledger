/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import "github.com/hyperledger/fabric-lib-go/common/metrics"

var retainedBytesOpts = metrics.GaugeOpts{
	Namespace:    "shardlog",
	Name:         "retained_bytes",
	Help:         "The bytes a shard log holds in reservation entries and reservation states (bounded by peer.shardLog.maxRetainedBytes).",
	LabelNames:   []string{"channel", "shard"},
	StatsdFormat: "%{#fqname}.%{channel}.%{shard}",
}

// Metrics are the shard log's metrics
type Metrics struct {
	RetainedBytes metrics.Gauge
}

// NewMetrics returns the shard log's metrics, or nil without a provider
func NewMetrics(p metrics.Provider) *Metrics {
	if p == nil {
		return nil
	}
	return &Metrics{RetainedBytes: p.NewGauge(retainedBytesOpts)}
}
