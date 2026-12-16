// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

import (
	"slices"
	"sync"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/report"
	"github.com/libp2p/go-libp2p/core/peer"
)

// RepairWrite is one rebuilt chunk written to a peer, at a time.
type RepairWrite struct {
	To peer.ID
	At time.Time
}

// RepairLate is a block's repair writes, each by its receiver's node index and its time since the
// block's publish; a receiver that is not a node of the network has index -1.
type RepairLate struct {
	To []int
	At []time.Duration
}

// ResolveRepairWrites places each write of a block's log (writes, in the order they were made) by its
// receiver among ids (the network's hosts, by node) and its time since start.
func ResolveRepairWrites(writes []RepairWrite, ids []peer.ID, start time.Time) *RepairLate {
	idx := make(map[peer.ID]int, len(ids))
	for i, id := range ids {
		idx[id] = i
	}
	r := &RepairLate{}
	for _, w := range writes {
		j, ok := idx[w.To]
		if !ok {
			j = -1
		}
		r.To = append(r.To, j)
		r.At = append(r.At, w.At.Sub(start))
	}
	return r
}

// Line sets each write against its receiver's completion (compAt, since the publish; zero: none by the
// harness's timeout): written after the receiver completed, or so long before it, and the writes to the
// publisher or to a receiver that never completed apart.
func (r *RepairLate) Line(compAt []time.Duration, pub int) string {
	edges := []time.Duration{50 * time.Millisecond, 100 * time.Millisecond, 200 * time.Millisecond}
	var after, toPub, never, other int
	before := make([]int, len(edges)+1)
	for k, j := range r.To {
		switch {
		case j < 0 || j >= len(compAt):
			other++
		case j == pub:
			toPub++
		case compAt[j] <= 0:
			never++
		default:
			lead := compAt[j] - r.At[k]
			if lead <= 0 {
				after++
				continue
			}
			b := len(edges)
			for e, edge := range edges {
				if lead <= edge {
					b = e
					break
				}
			}
			before[b]++
		}
	}
	return report.RepairLateLine(report.RepairLate{Written: len(r.To), After: after, Before: [4]int(before),
		ToPub: toPub, Never: never, Other: other})
}

// RepairPopKept and the others are a pop's fate: the chunk stays in the batch for the write (kept), or it is dropped
// because the peer came to hold it (cancelled), because the peer reaches its threshold without it (projected), or
// because it was written to the peer before (RepairPopSentOnce), which only seacast-go's writer does
// (WriterConfig.SendOnce). No arm writes that fate to this log yet: the WOOF arm, the one with SendOnce, runs under
// SMSG_SG_KINDS, which refuses SEGMENT_REPAIR_LATE; its slot line counts its sources' sent-once pops instead.
const (
	RepairPopKept = iota
	RepairPopCancelled
	RepairPopProjected
	RepairPopSentOnce
	RepairPopFates
)

// RepairPop is N rebuilt chunks popped from a peer queue with one Fate, after waiting there for Waited.
type RepairPop struct {
	Fate, N int
	Waited  time.Duration
}

// RepairPopLine is a block's pops of rebuilt chunks by fate, each with the chunks' wait in the queue: its
// mean and its 50th, 90th and 99th percentiles (report.RepairPopLine, which names the sent-once fate only when it
// happened).
func RepairPopLine(pops []RepairPop) string {
	var waits [RepairPopFates][]time.Duration
	total := 0
	for _, p := range pops {
		for range p.N {
			waits[p.Fate] = append(waits[p.Fate], p.Waited)
		}
		total += p.N
	}
	var fates [RepairPopFates]report.RepairPopFate
	for f, w := range waits {
		fates[f].N = len(w)
		if len(w) == 0 {
			continue
		}
		slices.Sort(w)
		var sum time.Duration
		for _, d := range w {
			sum += d
		}
		q := func(p float64) time.Duration { return w[min(len(w)-1, int(p*float64(len(w))))] }
		fates[f].Mean, fates[f].P50, fates[f].P90, fates[f].P99 = sum/time.Duration(len(w)), q(0.5), q(0.9), q(0.99)
	}
	return report.RepairPopLine(report.RepairPops{Total: total, Kept: fates[RepairPopKept],
		Cancelled: fates[RepairPopCancelled], Projected: fates[RepairPopProjected], SentOnce: fates[RepairPopSentOnce]})
}

// With SEGMENT_REPAIR_LATE set, each rebuilt chunk a node writes (§4.6's push_rebuilt) is logged with
// its receiver and the time of the write, through seacast-go's Written observer (MarkRepair). (In the
// simulator's Prysm checkout the old pubsub fork's v2 path wrote to it too, through WithRepairWritten;
// old SEACAST isn't in Wavetank.) At the horizon the block's log is taken, and RepairLate.Line
// sets each write against its receiver's completion. Measurement only.

var repairWrites struct {
	mu sync.Mutex
	w  []RepairWrite
}

// NoteRepairWrite logs n rebuilt chunks written to peer to at at. Any goroutine.
func NoteRepairWrite(to peer.ID, n int, at time.Time) {
	repairWrites.mu.Lock()
	defer repairWrites.mu.Unlock()
	for range n {
		repairWrites.w = append(repairWrites.w, RepairWrite{To: to, At: at})
	}
}

// TakeRepairWrites returns the log and empties it.
func TakeRepairWrites() []RepairWrite {
	repairWrites.mu.Lock()
	defer repairWrites.mu.Unlock()
	w := repairWrites.w
	repairWrites.w = nil
	return w
}

// With SEGMENT_REPAIR_LATE set, each pop of a rebuilt chunk from a peer queue is logged too, with what the
// pop did with it and how long it waited in the queue, through seacast-go's writer's Popped (filter_entry's).
// (The old pubsub fork's v2 path wrote to it too, through WithRepairPopped.)

var repairPops struct {
	mu sync.Mutex
	p  []RepairPop
}

// NoteRepairPop logs n rebuilt chunks popped with fate after waiting. Any goroutine.
func NoteRepairPop(fate, n int, waited time.Duration) {
	repairPops.mu.Lock()
	defer repairPops.mu.Unlock()
	repairPops.p = append(repairPops.p, RepairPop{Fate: fate, N: n, Waited: waited})
}

// TakeRepairPops returns the pop log and empties it.
func TakeRepairPops() []RepairPop {
	repairPops.mu.Lock()
	defer repairPops.mu.Unlock()
	p := repairPops.p
	repairPops.p = nil
	return p
}
