// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package report

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/golden"
)

// TestWireFormLine feeds WireFormLine the values of TestReportGoldenWireForm's cases (report_golden_test.go), so
// its golden is that test's, byte for byte.
func TestWireFormLine(t *testing.T) {
	cases := []struct {
		name string
		w    WireForm
	}{
		{"zero", WireForm{}},
		{"whole", WireForm{Msgs: 1, Need: 1, Unit: 0, Total: 131072, IDBytes: 20}},
		{"group", WireForm{Msgs: 12, Need: 8, Unit: 16384, Total: 196608, IDBytes: 36}},
		{"wide", WireForm{Msgs: 4096, Need: 2048, Unit: 1 << 20, Total: 1 << 32, IDBytes: 0}},
	}
	var b strings.Builder
	for _, c := range cases {
		fmt.Fprintf(&b, "%s: %s\n", c.name, WireFormLine(c.w))
	}
	golden.Check(t, "", "wireform", b.String())
}

// TestMessagesLine feeds MessagesLine the plans and summaries of TestReportGoldenMessages's cases
// (report_golden_test.go), so its golden is that test's, byte for byte.
func TestMessagesLine(t *testing.T) {
	sum := func(p50, p90, p99 int64, rx int) MessageSummary {
		return MessageSummary{P50: time.Duration(p50), P90: time.Duration(p90), P99: time.Duration(p99), RxPerNode: rx}
	}
	cases := []struct {
		name string
		p    MessagePlan
		sums []MessageSummary
	}{
		{"cold", MessagePlan{Pubs: []int{0}}, []MessageSummary{sum(120e6, 250e6, 400e6, 131072)}},
		{"fixed", MessagePlan{Pubs: []int{3, 3, 3}, Gap: 500 * time.Millisecond},
			[]MessageSummary{sum(130e6, 260e6, -1, 140000), sum(90e6, 180e6, 300e6, 132000), sum(95e6, -1, -1, 131500)}},
		{"rotate", MessagePlan{Pubs: []int{0, 25, 50, 75, 100}, Gap: 12 * time.Second, Rotate: true},
			[]MessageSummary{sum(800e3, 1500e3, 2e6, 9000), sum(110e6, 220e6, -1, 135000), sum(105e6, -1, -1, 134000),
				sum(100e6, 200e6, 330e6, 133000), sum(-1, -1, -1, 0)}},
	}
	var b strings.Builder
	for _, c := range cases {
		fmt.Fprintf(&b, "%s: %s\n", c.name, MessagesLine(c.p, c.sums))
	}
	golden.Check(t, "", "messages", b.String())
}
