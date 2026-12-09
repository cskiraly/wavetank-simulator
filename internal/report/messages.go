// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package report

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
)

// MessagePlan is a multi-message cell's plan: each message's publisher, the gap between messages, and whether the
// publisher rotates.
type MessagePlan struct {
	Pubs   []int
	Gap    time.Duration
	Rotate bool
}

// MessageSummary is one message's headline: its completion quantiles (a negative one is censored) and the payload
// bytes a node received.
type MessageSummary struct {
	P50, P90, P99 time.Duration
	RxPerNode     int
}

// MessagesLine is a multi-message cell's closing line: message 1 (cold) apart, then the median and range of
// messages 2..M, each quantile taken per message first. sums has one summary per message.
func MessagesLine(p MessagePlan, sums []MessageSummary) string {
	mode := "fixed"
	if p.Rotate {
		mode = "rotate"
	}
	ms := func(d time.Duration) string {
		if d < 0 {
			return "cens"
		}
		return strconv.FormatInt(d.Milliseconds(), 10)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "messages: M=%d gap %v publisher %s %v; cold (1): p50 %s p90 %s p99 %s ms rx/node %dB",
		len(p.Pubs), p.Gap, mode, p.Pubs, ms(sums[0].P50), ms(sums[0].P90), ms(sums[0].P99), sums[0].RxPerNode)
	warm := sums[1:]
	if len(warm) == 0 {
		return b.String()
	}
	stat := func(get func(MessageSummary) time.Duration) string {
		var xs []time.Duration
		for _, s := range warm {
			x := get(s)
			if x < 0 {
				x = time.Duration(math.MaxInt64) // censored ranks last
			}
			xs = append(xs, x)
		}
		sort.Slice(xs, func(i, j int) bool { return xs[i] < xs[j] })
		f := func(d time.Duration) string {
			if d == time.Duration(math.MaxInt64) {
				return "cens"
			}
			return ms(d)
		}
		return fmt.Sprintf("%s [%s..%s]", f(xs[len(xs)/2]), f(xs[0]), f(xs[len(xs)-1]))
	}
	var rx []int
	for _, s := range warm {
		rx = append(rx, s.RxPerNode)
	}
	sort.Ints(rx)
	fmt.Fprintf(&b, "; warm (2..%d) median [min..max]: p50 %s p90 %s p99 %s ms rx/node %dB",
		len(p.Pubs), stat(func(s MessageSummary) time.Duration { return s.P50 }),
		stat(func(s MessageSummary) time.Duration { return s.P90 }),
		stat(func(s MessageSummary) time.Duration { return s.P99 }), rx[len(rx)/2])
	return b.String()
}
