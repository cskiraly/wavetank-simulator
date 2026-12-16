// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

import (
	"math"
	"sort"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/report"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
)

// DiffusionStats holds the metrics the driver aggregates from the tracers. The union of every
// variant's fields; each variant's report reads the subset it prints.
type DiffusionStats struct {
	// Virtual time spent before the measured publish, which every figure excludes:
	// TPeer connections up, TMesh gossipsub meshes settled, TPre warm-up and pre-publish hooks.
	TPeer, TMesh, TPre           time.Duration
	N, Completed                 int
	Virt, Wall                   time.Duration
	CompTimes                    []time.Duration
	Drops, Dups                  int
	RxBytes, TxBytes             int
	LinkRx                       int // bytes the downlinks took in less their drops, all protocols, publish to completion
	SocketRx                     int // what the downlinks handed the sockets over the same interval (link rx counts at the queue's intake)
	IDontWantSent, IDontWantRecv int
	CtrlRx                       int
	PublisherTx                  int
	MeshSlots                    int
	MeshSummary                  string
	PubControl                   trace.ControlCounts
	Deadline                     time.Duration
	// The partial-message traffic of the segment study's partial-messages variant. Union
	// fields, summed for every variant and harmlessly zero for its shared-topic and
	// topic-per-segment variants, which never move partial-message RPCs.
	PartialRx, PartialTx       int // partial-message PAYLOAD bytes received / sent, all nodes
	PartialRPCs, PartialTxRPCs int // partial-message RPCs received / sent, all nodes
	// Bitmap signalling, counted apart from the payload above. This is the partial path's
	// analogue of CtrlRx: it is what makes a bitmap variant's signalling cost comparable with an
	// IHAVE/IWANT variant's, where the control bytes have always been reported separately and
	// excluded from the copies figure. Summed into the payload it put the two families on
	// different bases and hid the partial-messages variant's signalling inside its copies.
	PartialMetaRx, PartialMetaTx int
	// The raw event log and the publish instant, for reports that need per-message shapes
	// (e.g. per-segment diffusion spread) rather than the aggregates above. Read under each
	// tracer's Mu.
	Tracers            []*trace.RecordingTracer
	StartAt            time.Time
	PartialPublisherTx int // partial-message bytes sent by node 0
	// The observation Horizon: every node read at the deadline after publish, on the happy
	// path and the censored one alike (Horizon). CompAt is each node's completion
	// (zero: not by the harness timeout) and RxAtComp the payload bytes it had received then,
	// so what arrived afterwards is post-completion traffic.
	Horizon  *Horizon
	CompAt   []time.Duration
	RxAtComp []int
	// RepairLate is the block's repair writes taken at the horizon, with SEGMENT_REPAIR_LATE;
	// nil without it.
	RepairLate *RepairLate
	// RepairPops is the block's pops of rebuilt chunks taken at the horizon, with SEGMENT_REPAIR_LATE.
	RepairPops []RepairPop
	// Pub is the message's publisher; Msg and Msgs place it in a multi-message cell (1 of 1
	// otherwise).
	Pub, Msg, Msgs int
	// The completion gate by class, for a variant whose faulty nodes are reported apart from it:
	// the honest completions the gate waits for, the faulty ones it waits
	// for only until the horizon, and the line naming each node still incomplete when the wait
	// ended (empty when the variant names no classes and the wait did not time out).
	HonestDone, FaultyDone int
	CompletionLine         string
}

// CompletionLineOf is the completion gate's line by class, at the end of the wait: the honest
// nodes the gate waited for, the faulty ones reported apart, and every node still incomplete then
// (the publisher and spoofers aside), by class and what it lacks, the first 20 named. incomplete names a
// node's class and what it lacks, as the variant classes its nodes.
func CompletionLineOf(incomplete func(i int) string, faulty, spoofers map[int]bool, s DiffusionStats, faultyNeed, honestNeed int) string {
	var names []string
	more := 0
	for i := range s.N {
		if i == s.Pub || spoofers[i] || s.CompAt[i] > 0 {
			continue
		}
		if len(names) == 20 {
			more++
			continue
		}
		names = append(names, report.IncompleteNode(i, incomplete(i)))
	}
	return report.CompletionLine(report.Completion{HonestDone: s.HonestDone, HonestNeed: honestNeed,
		FaultyDone: s.FaultyDone, FaultyNeed: faultyNeed, Incomplete: names, More: more})
}

// AggregateTracers sums the per-node tracer counters into stats. It computes the union of every
// variant's fields; harmless extras (e.g. TxBytes or MeshSlots for a variant that ignores them)
// cost only the addition.
func AggregateTracers(tracers []*trace.RecordingTracer, s *DiffusionStats) {
	t := trace.Sum(tracers, s.Pub)
	s.Drops += t.Drops
	s.Dups += t.Dups
	s.RxBytes += t.RxBytes
	s.TxBytes += t.TxBytes
	s.IDontWantSent += t.IDontWantSent
	s.IDontWantRecv += t.IDontWantRecv
	s.CtrlRx += t.CtrlRx
	s.MeshSlots += t.MeshSlots
	s.PartialRx += t.PartialRx
	s.PartialTx += t.PartialTx
	s.PartialRPCs += t.PartialRPCs
	s.PartialTxRPCs += t.PartialTxRPCs
	s.PartialMetaRx += t.PartialMetaRx
	s.PartialMetaTx += t.PartialMetaTx
	s.PubControl = t.PubControl
	s.PublisherTx = t.PublisherTx
	s.PartialPublisherTx = t.PartialPublisherTx
}

// Summarise is a message's summary for the cell's closing line (MessagesLine): its completion times' 50th, 90th
// and 99th percentiles by nearest rank over every receiver, -1 where that rank is none (a cell of one node) or falls
// among the nodes that never completed, and the payload bytes each node received on average, on either path. It
// sorts a copy of s.CompTimes and leaves the caller's order as it is.
func Summarise(s DiffusionStats) MessageSummary {
	sorted := append([]time.Duration(nil), s.CompTimes...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	q := func(p float64) time.Duration {
		// Nearest rank over every receiver, as report.CompletionStats: censored nodes rank last.
		idx := int(math.Ceil(p*float64(s.N-1))) - 1
		if idx >= 0 && idx < len(sorted) {
			return sorted[idx]
		}
		return -1
	}
	// Payload bytes on either path: the partial-messages variant carries them in partial messages,
	// the shared-topic and topic-per-segment variants never do.
	return MessageSummary{P50: q(0.5), P90: q(0.9), P99: q(0.99), RxPerNode: (s.RxBytes + s.PartialRx) / s.N}
}
