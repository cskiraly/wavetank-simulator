// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package report

import "fmt"

// Ms is a duration given in nanoseconds as a float, printed in whole milliseconds, truncated toward zero: the
// horizon's unit, which its quantiles (taken over float64 nanoseconds) are printed in.
func Ms(v float64) string { return fmt.Sprintf("%dms", int64(v/1e6)) }

// Quantile is the nearest-rank p-quantile of a sorted slice, 0 for an empty one: the horizon's quantiles, which Ms
// prints when they are times.
func Quantile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(float64(len(sorted)-1)*p + 0.5)
	return sorted[i]
}

// Horizon is a diffusion cell's horizon snapshot as its lines print it: per population (in report order, the
// empty ones left out) its bytes, duplicates, requests and outbound queues, then the publisher's queues alone and
// the pulls the publisher answered. AtMs is the horizon, in milliseconds after the publish.
type Horizon struct {
	AtMs        int64
	Pops        []HorizonPop
	PubOutbound HorizonOutbound
	PubXCheck   string // the cross-check's line for the publisher; empty for none
	SourcePulls HorizonSourcePulls
}

// HorizonPop is one population of the horizon. Dups and Cancel are nil when no frame was delivered by the
// horizon, Codel when the snapshot read no enqueued packet on the population's links, and Repair when no rebuilt
// chunk was written to it.
type HorizonPop struct {
	Name     string
	N        int
	Bytes    HorizonBytes
	Dups     *HorizonDups
	Cancel   *HorizonCancel
	Codel    *HorizonCodel
	Requests HorizonRequests
	Outbound HorizonOutbound
	Repair   *HorizonRepair
	XCheck   string // the cross-check's line for the population; empty for none
}

// HorizonBytes is a population's bytes at the horizon: how many of its nodes had completed, payload and control
// bytes received per node, its duplicate count, and the payload received after completion per completed node.
type HorizonBytes struct {
	Done, RxPerNode, CtrlPerNode, Dups, PostPerNode int
}

// HorizonDups is a population's duplicate arrivals: the events against the tracers' counter, over K frames
// (Segments) and N nodes (SetLen); Arrivals is the arrivals read against a first delivery, Off their count in
// each offset bucket behind the first copy (<50, 50-100, 100-200, 200-500, >=500 ms) and Want in each bucket of
// the receiver's remaining want set (complete, <=1/8, 1/8-1/4, 1/4-1/2, 1/2-3/4, >3/4 of K); OffP50 and OffP90
// are the offsets' quantiles in nanoseconds.
type HorizonDups struct {
	Events, Counter, SetLen, Segments, Arrivals int
	Off                                         [5]int
	Want                                        [6]int
	OffP50, OffP90                              float64
}

// HorizonCancel is the sender's side of a population's duplicates, with the quantiles of the have-signal delay,
// the pop-to-arrival flight and the signal class's gap, in nanoseconds.
type HorizonCancel struct {
	Events, Joined, Failed, Blind, Signal, Pull int
	HaveP50, HaveP90, FlightP50, FlightP90      float64
	GapP50, GapP90                              float64
}

// HorizonCodel is CoDel's drops on a population's access links, against the packets enqueued.
type HorizonCodel struct {
	Dropped, Enqueued int
}

// HorizonRequests is a population's request ledgers: the ids asked and how each was resolved, the asks the peers'
// full queues dropped, the plain pushes, asks per id and answered duplicates, the open asks' age and the answers'
// service time (nanoseconds), and per node the top answerer's share and the number of answerers.
type HorizonRequests struct {
	Asked, Answered, Overtaken, Open, Abandoned, DroppedAsks, Pushes, AnsweredDups   int
	AgeP50, AsksPerID, ServiceP50, ServiceP90, ServiceP99, TopShareP50, AnswerersP50 float64
}

// HorizonOutbound is the outbound queues of a set of nodes, in bytes and nanoseconds: per node the peak queued to
// a peer, the writer's time blocked over all peers and with its busiest peer. Single is a set of one node, whose
// line prints its values without quantiles.
type HorizonOutbound struct {
	Single                                               bool
	PeakP50, PeakP90, BlockedP50, BlockedP90, BusiestP50 float64
}

// HorizonRepair is the rebuilt chunks written to a population and their data bytes per node of it.
type HorizonRepair struct {
	Frames, DataPerNode int64
}

// HorizonSourcePulls is the pulls the publisher answered: the asks to it, the ids it answered (as the asker's
// first ask or after another announcer), those overtaken or unanswered, and the askers, and those in its mesh.
type HorizonSourcePulls struct {
	Asks, Answered, First, Later, Overtaken, Askers, MeshAskers int
}

// HorizonLines is the horizon's lines.
func HorizonLines(h Horizon) []string {
	var out []string
	for _, p := range h.Pops {
		tag := fmt.Sprintf("@%dms [%s %d]", h.AtMs, p.Name, p.N)
		b := p.Bytes
		out = append(out, fmt.Sprintf("bytes%s: completed %d/%d rx/node %dB ctrl rx/node %dB dups %d post-completion rx/node %dB",
			tag, b.Done, p.N, b.RxPerNode, b.CtrlPerNode, b.Dups, b.PostPerNode))
		if p.Dups != nil {
			out = append(out, "dups"+tag+": "+dupLine(*p.Dups))
		}
		if p.Cancel != nil {
			out = append(out, "cancel"+tag+": "+cancelLine(*p.Cancel))
		}
		if c := p.Codel; c != nil {
			out = append(out, fmt.Sprintf("codel%s: dropped %d of %d packets (%.3f%%), %.1f drops/node",
				tag, c.Dropped, c.Enqueued, 100*float64(c.Dropped)/float64(c.Enqueued),
				float64(c.Dropped)/float64(p.N)))
		}
		r := p.Requests
		out = append(out, fmt.Sprintf("requests%s: ids asked %d answered %d overtaken %d open %d (age p50 %s) abandoned %d dropped-asks %d pushes %d; asks/id %.2f answered-dups %d; service p50 %s p90 %s p99 %s; top answerer p50 %.2f answerers p50 %.0f",
			tag, r.Asked, r.Answered, r.Overtaken, r.Open, Ms(r.AgeP50), r.Abandoned, r.DroppedAsks, r.Pushes,
			r.AsksPerID, r.AnsweredDups, Ms(r.ServiceP50), Ms(r.ServiceP90), Ms(r.ServiceP99),
			r.TopShareP50, r.AnswerersP50))
		out = append(out, "outbound"+tag+": "+outboundLine(p.Outbound))
		if p.Repair != nil {
			out = append(out, "repair"+tag+": "+fmt.Sprintf("rebuilt chunks written to these nodes %d, data/node %dB",
				p.Repair.Frames, p.Repair.DataPerNode))
		}
		if p.XCheck != "" {
			out = append(out, "xcheck"+tag+": "+p.XCheck)
		}
	}
	out = append(out, fmt.Sprintf("outbound@%dms [publisher]: %s", h.AtMs, outboundLine(h.PubOutbound)))
	if h.PubXCheck != "" {
		out = append(out, fmt.Sprintf("xcheck@%dms [publisher]: %s", h.AtMs, h.PubXCheck))
	}
	s := h.SourcePulls
	out = append(out, fmt.Sprintf("source-pulls@%dms: %s", h.AtMs, fmt.Sprintf(
		"asks to the publisher %d, ids it answered %d (first ask %d, after another announcer %d), overtaken or unanswered %d; askers %d, in its mesh %d",
		s.Asks, s.Answered, s.First, s.Later, s.Overtaken, s.Askers, s.MeshAskers)))
	return out
}

// dupLine is a population's duplicate arrivals; the want-set shares are taken over the arrivals too.
func dupLine(d HorizonDups) string {
	pct := func(c int) string {
		if d.Arrivals == 0 {
			return "-"
		}
		return fmt.Sprintf("%.0f%%", 100*float64(c)/float64(d.Arrivals))
	}
	copies := 1 + float64(d.Events)/float64(d.SetLen*d.Segments)
	return fmt.Sprintf("events %d (counter %d) copies/frame %.2f over K=%d; behind first <50ms %s 50-100 %s 100-200 %s 200-500 %s >=500 %s, p50 %s p90 %s; want-set at arrival >3/4 %s 1/2-3/4 %s 1/4-1/2 %s 1/8-1/4 %s <=1/8 %s complete %s",
		d.Events, d.Counter, copies, d.Segments, pct(d.Off[0]), pct(d.Off[1]), pct(d.Off[2]), pct(d.Off[3]), pct(d.Off[4]),
		Ms(d.OffP50), Ms(d.OffP90),
		pct(d.Want[5]), pct(d.Want[4]), pct(d.Want[3]), pct(d.Want[2]), pct(d.Want[1]), pct(d.Want[0]))
}

// cancelLine is the sender's side of a population's duplicates.
func cancelLine(c HorizonCancel) string {
	pct := func(k, n int) string {
		if n == 0 {
			return "-"
		}
		return fmt.Sprintf("%.0f%%", 100*float64(k)/float64(n))
	}
	return fmt.Sprintf("dups %d joined %s: failed %s blind %s signal %s pull %s; have-signal delay p50 %s p90 %s; pop-to-arrival p50 %s p90 %s; signal-class pop behind first p50 %s p90 %s",
		c.Events, pct(c.Joined, c.Events), pct(c.Failed, c.Joined), pct(c.Blind, c.Joined), pct(c.Signal, c.Joined),
		pct(c.Pull, c.Joined), Ms(c.HaveP50), Ms(c.HaveP90), Ms(c.FlightP50), Ms(c.FlightP90), Ms(c.GapP50), Ms(c.GapP90))
}

// outboundLine is a set's outbound queues. The dispatch-time counts (cancelled, HAVEs attached, reordered,
// projected) were the simulator's earlier pubsub fork's, which no router here has: they print as the zeros the
// carried arms always printed, so the move's comparison reads the same line.
func outboundLine(o HorizonOutbound) string {
	if o.Single {
		return fmt.Sprintf("peak queued/peer %dKB; writer blocked %s, busiest peer %s",
			int(o.PeakP50)>>10, Ms(o.BlockedP50), Ms(o.BusiestP50))
	}
	return fmt.Sprintf("peak queued/peer p50 %dKB p90 %dKB; writer blocked/node p50 %s p90 %s, busiest peer p50 %s; cancelled at dispatch 0, HAVEs attached 0, reordered 0, projected 0",
		int(o.PeakP50)>>10, int(o.PeakP90)>>10, Ms(o.BlockedP50), Ms(o.BlockedP90), Ms(o.BusiestP50))
}
