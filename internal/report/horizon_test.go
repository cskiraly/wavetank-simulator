// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package report

import (
	"strings"
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/golden"
)

// TestHorizonLines pins HorizonLines on the cases the six-node snapshot of TestReportGoldenHorizon
// (report_golden_test.go, whose golden was written before the move) does not reach: a population of one node, no
// arrivals read and no duplicate joined (each share "-"), every optional line present, and the cross-check's lines.
func TestHorizonLines(t *testing.T) {
	h := Horizon{AtMs: 1200,
		Pops: []HorizonPop{
			{Name: "solo", N: 1, Bytes: HorizonBytes{Done: 1, RxPerNode: 65536, CtrlPerNode: 512, PostPerNode: 100},
				Dups:   &HorizonDups{SetLen: 1, Segments: 4},
				Cancel: &HorizonCancel{Events: 2},
				Codel:  &HorizonCodel{Dropped: 0, Enqueued: 7},
				Requests: HorizonRequests{Asked: 1, Answered: 1, Pushes: 3, AsksPerID: 1, ServiceP50: 12.9e6,
					ServiceP90: 12.9e6, ServiceP99: 12.9e6, TopShareP50: 1, AnswerersP50: 1},
				Outbound: HorizonOutbound{Single: true, PeakP50: 2047, BlockedP50: 0.9e6, BusiestP50: 0.9e6},
				Repair:   &HorizonRepair{Frames: 3, DataPerNode: 49152},
				XCheck:   "push 4 answer 1"},
			{Name: "many", N: 3, Bytes: HorizonBytes{Done: 2, RxPerNode: 1 << 20, CtrlPerNode: 4096, Dups: 9, PostPerNode: 7},
				Dups: &HorizonDups{Events: 9, Counter: 10, SetLen: 3, Segments: 32, Arrivals: 9, Off: [5]int{1, 2, 3, 2, 1},
					Want: [6]int{4, 1, 1, 1, 1, 1}, OffP50: 150e6, OffP90: 499.9e6},
				Cancel: &HorizonCancel{Events: 9, Joined: 3, Failed: 1, Blind: 1, Signal: 1, HaveP50: 1e6, HaveP90: 2e6,
					FlightP50: 3e6, FlightP90: 4e6, GapP50: 5e6, GapP90: 6e6},
				Requests: HorizonRequests{Asked: 10, Answered: 7, Overtaken: 1, Open: 1, Abandoned: 1, DroppedAsks: 2,
					Pushes: 30, AnsweredDups: 2, AgeP50: 250e6, AsksPerID: 1.25, ServiceP50: 40e6, ServiceP90: 90e6,
					ServiceP99: 180e6, TopShareP50: 0.5, AnswerersP50: 2.5},
				Outbound: HorizonOutbound{PeakP50: 1 << 20, PeakP90: 3 << 20, BlockedP50: 10e6, BlockedP90: 30e6,
					BusiestP50: 8e6}},
		},
		PubOutbound: HorizonOutbound{Single: true, PeakP50: 4 << 20, BlockedP50: 1.5e9, BusiestP50: 1e9},
		PubXCheck:   "push 40 answer 0",
		SourcePulls: HorizonSourcePulls{Asks: 5, Answered: 4, First: 3, Later: 1, Overtaken: 1, Askers: 4, MeshAskers: 2},
	}
	golden.Check(t, "", "horizon", strings.Join(HorizonLines(h), "\n")+"\n")
}
