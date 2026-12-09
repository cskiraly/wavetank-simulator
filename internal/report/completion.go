// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package report

import (
	"fmt"
	"math"
	"sort"
	"time"
)

// CompletionStats summarises per-node completion under right-censoring. times holds the durations of the nodes that completed; population
// is every non-publisher node, so censored nodes rank above every finite time. A quantile
// is reported only when it is actually reached — never computed over completers alone —
// and the rate is against the experiment deadline, not the harness timeout. max is
// deliberately absent: it is undefined under censoring.
func CompletionStats(times []time.Duration, population int, deadline time.Duration) string {
	sorted := append([]time.Duration(nil), times...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	atDeadline := 0
	for _, d := range sorted {
		if d <= deadline {
			atDeadline++
		}
	}
	q := func(p float64) string {
		idx := int(math.Ceil(p*float64(population))) - 1
		if idx >= 0 && idx < len(sorted) {
			return sorted[idx].Round(time.Millisecond).String()
		}
		return "cens"
	}
	return fmt.Sprintf("p50 %s p90 %s p99 %s rate@%v %d/%d",
		q(0.50), q(0.90), q(0.99), deadline, atDeadline, population)
}
