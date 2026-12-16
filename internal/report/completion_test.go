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

// TestCompletionStats feeds CompletionStats the cases of TestReportGoldenCompletion (report_golden_test.go), so its
// golden is that test's, byte for byte.
func TestCompletionStats(t *testing.T) {
	ms := time.Millisecond
	us := time.Microsecond
	upTo := func(n int, step time.Duration) []time.Duration {
		out := make([]time.Duration, n)
		for i := range out {
			out[i] = time.Duration(i+1) * step
		}
		return out
	}
	cases := []struct {
		name       string
		times      []time.Duration
		population int
		deadline   time.Duration
	}{
		{"empty", nil, 0, 4 * time.Second},
		{"none done", nil, 5, 4 * time.Second},
		{"one within", []time.Duration{120 * ms}, 1, 4 * time.Second},
		{"one after", []time.Duration{5 * time.Second}, 1, 4 * time.Second},
		{"all of 100", upTo(100, ms), 100, 1500 * ms},
		{"950 of 1000", upTo(950, 2*ms), 1000, 2 * time.Second},
		{"unordered, at the deadline", []time.Duration{900 * ms, 300 * ms, time.Second, 1001 * ms, 50 * ms}, 6,
			time.Second},
		{"rounding", []time.Duration{1500 * us, 2499 * us, 2500 * us, 499 * us, 1*time.Hour + 500*us}, 5, 0},
		{"half at 1.5ms", []time.Duration{1500 * us}, 1, time.Second},
		{"half at 2.5ms", []time.Duration{2500 * us}, 1, time.Second},
		{"below half", []time.Duration{499 * us}, 1, time.Second},
	}
	var b strings.Builder
	for _, c := range cases {
		in := append([]time.Duration(nil), c.times...)
		fmt.Fprintf(&b, "%s: %s\n", c.name, CompletionStats(c.times, c.population, c.deadline))
		for i := range in {
			if in[i] != c.times[i] {
				t.Fatalf("%s: the times changed order: %v, was %v", c.name, c.times, in)
			}
		}
	}
	golden.Check(t, "", "completion", b.String())
}
