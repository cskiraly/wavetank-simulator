// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package shadow_test

// The in-process harness's answer for the Shadow known-answer cell: one whole message over one
// link, the cell's payload and links, so the Shadow run has an exact number to agree with rather
// than an arithmetic estimate. SHADOW_KNOWN_ANSWER=1 runs it; the SEGMENT_* variables select the
// payload size and the uplink as in every other cell.

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
)

func TestShadowKnownAnswer(t *testing.T) {
	if scenario.Getenv("SHADOW_KNOWN_ANSWER") == "" {
		t.Skip("SHADOW_KNOWN_ANSWER=1 prints the harness's one-link whole-message completion")
	}
	qc := cell.ConfigFromEnv(t)
	rate := cell.EnvMbps("SEGMENT_UP_MBPS", network.DefaultRate)
	for _, oneWay := range []time.Duration{network.DefaultLatency} {
		synctest.Test(t, func(t *testing.T) {
			complete, firstFwd, drops := cell.RunLineAtLatency(t, 1, qc.Whole, nil, oneWay, false)
			wire := time.Duration(float64(qc.Whole.Total*8) / float64(rate) * float64(time.Second))
			t.Logf("known answer: whole %d B over one link at %d Mbps, %v one-way: complete %v (wire %v + latency %v = %v), first forward %v, drops %d",
				qc.Whole.Total, rate/1_000_000, oneWay, complete.Round(time.Microsecond),
				wire.Round(time.Microsecond), oneWay, (wire + oneWay).Round(time.Microsecond), firstFwd, drops)
		})
	}
}
