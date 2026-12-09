// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package report

import (
	"fmt"
	"strings"
)

// XCheck is one population's cross-check line (the horizon's xcheck lines), on plain values. The counters: the
// frames its nodes pushed and answered, the asks they wrote and the ids those named, the IHAVE and IDONTWANT bitmaps
// and ids they announced, and the duplicates and frames they received. The invariants: the nodes whose frames went
// out to more peers than their push degree, and those frames; the asks for an id sent within the pull window of the
// one before it; the duplicates whose sender popped them after the receiver's HAVE had reached it; and the frames
// the injected nodes wrote under a fault knob. Then the most writes of one frame by a relay, the duplicates popped
// at the instant the HAVE arrived, the pull window in ms, and the ask ids the nodes received, all and from their
// mesh peers. Source is set when the population is the publisher alone, and LateGap when a late duplicate was read.
type XCheck struct {
	Push, Answer, Ask, IWantIDs                      int64
	HaveIHave, IHaveIDs, HaveIDontWant, IDontWantIDs int64
	Dup, Rx                                          int64
	InvBudget, InvBudgetFrames, InvOverlap           int
	InvLate, InvFault                                int
	PushMax, LateSame                                int
	AskWindowMs                                      int64
	AsksIn, AsksInMesh                               int64
	Source                                           *XCheckSource
	LateGap                                          *XCheckLateGap
}

// XCheckTimeline is one kind of the source's writes, in ms after the publish: how many, and the first, the median
// and the last of them (-1 each when there are none).
type XCheckTimeline struct {
	N                      int
	FirstMs, P50Ms, LastMs int64
}

// XCheckSource is the source's timeline: its IHAVE writes, its pushes and its answers, and the asks it received, by
// whether they were their asker's first ask for the id.
type XCheckSource struct {
	IHave, Push, Answer  XCheckTimeline
	AsksFirst, AsksRetry int
}

// XCheckLateGap is the late duplicates' gaps, the pop less the HAVE's arrival, in ms: the median and the largest.
type XCheckLateGap struct {
	P50Ms, MaxMs float64
}

// XCheckLine is the cross-check line: the counters, the invariants, the window's readings and the asks received, each
// group after a "|", then the source's timeline and the late gaps when they are set.
func XCheckLine(x XCheck) string {
	// The hose's window (inv_window, peak, w), the dispatch-time cancel (cancel) and the HAVE path's counts
	// (revoked_all, asks_held_dropped_all, stale_asks_dropped_all) were the simulator's earlier pubsub fork's, which
	// no router here has: they print as the zeros the carried arms always printed, so the move's comparison reads
	// the same line. push and answer are the derived split (the instruments' UploadStat): split=derived says so.
	f := []string{
		fmt.Sprintf("push=%d", x.Push), fmt.Sprintf("answer=%d", x.Answer), "split=derived", "cancel=0",
		fmt.Sprintf("ask=%d", x.Ask), fmt.Sprintf("iwant_ids=%d", x.IWantIDs),
		fmt.Sprintf("have_ihave=%d", x.HaveIHave), fmt.Sprintf("ihave_ids=%d", x.IHaveIDs),
		fmt.Sprintf("have_idontwant=%d", x.HaveIDontWant), fmt.Sprintf("idontwant_ids=%d", x.IDontWantIDs),
		fmt.Sprintf("dup=%d", x.Dup), fmt.Sprintf("rx=%d", x.Rx),
		"|",
		fmt.Sprintf("inv_budget=%d", x.InvBudget), fmt.Sprintf("inv_budget_frames=%d", x.InvBudgetFrames),
		"inv_window=0", fmt.Sprintf("inv_overlap=%d", x.InvOverlap),
		fmt.Sprintf("inv_late=%d", x.InvLate), fmt.Sprintf("inv_fault=%d", x.InvFault),
		"|",
		fmt.Sprintf("push_max=%d", x.PushMax), "peak=0", "w=0",
		fmt.Sprintf("late_same=%d", x.LateSame), fmt.Sprintf("ask_window_ms=%d", x.AskWindowMs),
		"revoked_all=0", "asks_held_dropped_all=0", "stale_asks_dropped_all=0",
	}
	f = append(f, "|", fmt.Sprintf("asks_in=%d", x.AsksIn), fmt.Sprintf("asks_in_mesh=%d", x.AsksInMesh))
	if s := x.Source; s != nil {
		for _, k := range []struct {
			name string
			tl   XCheckTimeline
		}{{"ihave", s.IHave}, {"push", s.Push}, {"answer", s.Answer}} {
			f = append(f, fmt.Sprintf("%s_n=%d", k.name, k.tl.N), fmt.Sprintf("%s_first_ms=%d", k.name, k.tl.FirstMs),
				fmt.Sprintf("%s_p50_ms=%d", k.name, k.tl.P50Ms), fmt.Sprintf("%s_last_ms=%d", k.name, k.tl.LastMs))
		}
		f = append(f, fmt.Sprintf("asks_first=%d", s.AsksFirst), fmt.Sprintf("asks_retry=%d", s.AsksRetry))
	}
	if g := x.LateGap; g != nil {
		f = append(f, fmt.Sprintf("late_gap_p50_ms=%.0f", g.P50Ms), fmt.Sprintf("late_gap_max_ms=%.0f", g.MaxMs))
	}
	return strings.Join(f, " ")
}
