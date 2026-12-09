// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

// The cross-check with the specification's toy, at the horizon: each node's counters (XCheckNode, read by xcTake
// within Take) and the line per population and for the publisher (xcheckLine, in report.XCheckLine's format), with the
// invariants the specification's rules imply, each a count that must be zero. The toy prints the same line from its
// own counters, so a reader can set the two side by side.

import (
	"sort"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/report"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
)

// xcTake reads every node's cross-check counters at the horizon. It runs within Take, after Take has read
// the request ledgers and the duplicates.
func (h *Horizon) xcTake(r HorizonReads, tracers []*trace.RecordingTracer) {
	n := len(tracers)
	h.XC = make([]XCheckNode, n)
	for i := range tracers {
		if i >= len(r.Ins) {
			break
		}
		in := r.Ins[i]
		x := &h.XC[i]
		x.Up = in.Upload()
		deg := 0
		if h.Degree != nil {
			deg = h.Degree(i)
		}
		for _, c := range in.PushPerFrame() {
			x.PushMax = max(x.PushMax, int(c))
			if deg > 0 && int(c) > deg {
				x.OverBudget++
			}
		}
		x.RxFrames, _ = tracers[i].RecvFrames()
		if l := h.Ledgers[i]; l != nil && h.AskWindow > 0 {
			for _, r := range l.Records {
				for k := 1; k < len(r.Asks); k++ {
					a := r.Asks[k]
					open := r.Arrived.IsZero() || r.Arrived.After(a.At)
					if open && a.At.Sub(r.Asks[k-1].At) < h.AskWindow-time.Millisecond {
						x.Overlap++
					}
				}
			}
		}
		x.AsksIn, x.AsksInMesh = in.AsksReceived()
		x.IHaveAt, x.PushAt, x.AnsAt = in.UploadTimes()
	}
	// The asks to the publisher, first or later, from the askers' request ledgers.
	if h.Pub < len(r.IDs) {
		pubID := r.IDs[h.Pub]
		for i, l := range h.Ledgers {
			if i == h.Pub || l == nil {
				continue
			}
			for _, r := range l.Records {
				for k, a := range r.Asks {
					if a.Peer != pubID {
						continue
					}
					if k == 0 {
						h.AskFirst++
					} else {
						h.AskRetry++
					}
				}
			}
		}
	}
}

// msAfter is the first, median and last of ts in ms after start, -1 each when ts is empty.
func msAfter(ts []time.Time, start time.Time) (first, p50, last int64) {
	if len(ts) == 0 {
		return -1, -1, -1
	}
	d := make([]int64, len(ts))
	for i, t := range ts {
		d[i] = t.Sub(start).Milliseconds()
	}
	sort.Slice(d, func(a, b int) bool { return d[a] < d[b] })
	return d[0], d[len(d)/2], d[len(d)-1]
}

// XCheckNode is one node's cross-check reading at the horizon.
type XCheckNode struct {
	Up                     trace.UploadStat
	PushMax, OverBudget    int
	RxFrames, Overlap      int
	AsksIn, AsksInMesh     int64
	IHaveAt, PushAt, AnsAt []time.Time
}

// xcheckLine computes the set's counters and invariants for its line (report.XCheckLine). Faults count only
// the injected set's nodes, under the knobs that make each a violation.
func (h *Horizon) xcheckLine(set []int) string {
	if len(h.XC) == 0 {
		return ""
	}
	var push, ans, ihaveIDs, ihaveBits, iwantIDs, asks, idwIDs, idwBits, dups, rx int64
	var budgetNodes, overFrames, pushMax, overlap, late, lateSame, fault int
	var lateGaps []float64
	var asksIn, asksInMesh int64
	silent := scenario.Getenv("SEGMENT_FAIL_RELAY_SILENCE") != ""
	mute := scenario.Getenv("SEGMENT_FAIL_MUTE") != ""
	slowWithhold := scenario.Getenv("SEGMENT_FAIL_WITHHOLD_SLOW_MS") != ""
	for _, i := range set {
		if i >= len(h.XC) {
			continue
		}
		x := h.XC[i]
		u := x.Up
		push += u.PushFrames
		ans += u.AnswerFrames
		ihaveIDs += u.IHaveIDs
		ihaveBits += u.IHaveBitmaps
		iwantIDs += u.IWantIDs
		asks += u.IWantAsks
		idwIDs += u.IDontWantIDs
		idwBits += u.IDontWantBitmaps
		dups += int64(h.Dups[i])
		rx += int64(x.RxFrames)
		if i != h.Pub {
			pushMax = max(pushMax, x.PushMax)
			if x.OverBudget > 0 {
				budgetNodes++
				overFrames += x.OverBudget
			}
		}
		overlap += x.Overlap
		asksIn += x.AsksIn
		asksInMesh += x.AsksInMesh
		late += h.DupStats[i].FailedStrict
		for _, g := range h.DupStats[i].LateGap {
			lateGaps = append(lateGaps, float64(g.Milliseconds()))
		}
		lateSame += h.DupStats[i].Failed - h.DupStats[i].FailedStrict
		if h.Attacker[i] {
			if silent {
				fault += int(u.PushFrames + u.AnswerFrames)
			} else if !slowWithhold {
				fault += int(u.AnswerFrames)
			}
			if mute {
				fault += int(u.IHaveBitmaps + u.IDontWantIDs)
			}
		}
	}
	out := report.XCheck{Push: push, Answer: ans, Ask: asks, IWantIDs: iwantIDs, HaveIHave: ihaveBits,
		IHaveIDs: ihaveIDs, HaveIDontWant: idwBits, IDontWantIDs: idwIDs, Dup: dups, Rx: rx,
		InvBudget: budgetNodes, InvBudgetFrames: overFrames, InvOverlap: overlap, InvLate: late, InvFault: fault,
		PushMax: pushMax, LateSame: lateSame, AskWindowMs: h.AskWindow.Milliseconds(),
		AsksIn: asksIn, AsksInMesh: asksInMesh}
	if len(set) == 1 && set[0] == h.Pub && set[0] < len(h.XC) {
		// The source's timeline, ms after publish: its IHAVE writes, its pushes, its answers; and
		// the asks it received, by whether they were their asker's first ask for the id.
		x := h.XC[set[0]]
		timeline := func(ts []time.Time) report.XCheckTimeline {
			first, p50, last := msAfter(ts, h.StartAt)
			return report.XCheckTimeline{N: len(ts), FirstMs: first, P50Ms: p50, LastMs: last}
		}
		out.Source = &report.XCheckSource{IHave: timeline(x.IHaveAt), Push: timeline(x.PushAt),
			Answer: timeline(x.AnsAt), AsksFirst: h.AskFirst, AsksRetry: h.AskRetry}
	}
	if len(lateGaps) > 0 {
		sort.Float64s(lateGaps)
		out.LateGap = &report.XCheckLateGap{P50Ms: report.Quantile(lateGaps, 0.5), MaxMs: lateGaps[len(lateGaps)-1]}
	}
	return report.XCheckLine(out)
}
