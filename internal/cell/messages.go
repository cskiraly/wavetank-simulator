// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

import (
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/report"
)

// MessagePlan is a cell's message schedule: the publisher of each message and the gap.
type MessagePlan struct {
	Pubs   []int
	Gap    time.Duration
	Node   int // the fixed publisher, 0 unless SEGMENT_PUBLISHER names a node
	Rotate bool
}

// MessageSummary is one message's headline, kept for the cell's closing line.
type MessageSummary struct {
	P50, P90, P99 time.Duration // -1: censored
	RxPerNode     int
}

// MessagesLine is the cell's closing line (report.MessagesLine).
func MessagesLine(p MessagePlan, sums []MessageSummary) string {
	rs := make([]report.MessageSummary, len(sums))
	for i, s := range sums {
		rs[i] = report.MessageSummary{P50: s.P50, P90: s.P90, P99: s.P99, RxPerNode: s.RxPerNode}
	}
	return report.MessagesLine(report.MessagePlan{Pubs: p.Pubs, Gap: p.Gap, Rotate: p.Rotate}, rs)
}
