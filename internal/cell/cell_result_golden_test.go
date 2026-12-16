// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell_test

// The per-message result's pieces in internal/cell that no other golden pins: the repair log's lines and its
// placement of each write, and a message's summary for the cell's closing line. This test prints, on fixed inputs
// only: a block's repair writes set against their receivers' completions (cell.RepairLate.Line), on writes that take
// every branch, with each lead class's edges; a log written through cell.NoteRepairWrite and placed by
// cell.ResolveRepairWrites, with a receiver that is not a host; the pops of rebuilt chunks by fate
// (cell.RepairPopLine), with and without the sent-once fate, with one wait and with many; and cell.Summarise on
// completed, censored and small cells and on partial-message bytes. cell.CompletionLineOf is pinned by
// TestReportGoldenCell and cell.AggregateTracers by TestTraceGoldenSum, so this test leaves them out.
// It compares the result with testdata/cell/result.golden, byte for byte. It was written before these pieces moved
// out of the harness, and it pins what they gave before the move.
//
// go test -run '^TestCellGolden' ./internal/cell -update-goldens writes the file afresh.

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/golden"
	"github.com/libp2p/go-libp2p/core/peer"
)

func TestCellGoldenResult(t *testing.T) {
	var b strings.Builder
	ms := time.Millisecond
	us := time.Microsecond

	// A block's repair writes against its receivers' completions. Node 0 publishes and node 2 never completes; the
	// others complete at these times after the publish.
	compAt := []time.Duration{0, 100 * ms, 0, 300 * ms, 1000 * ms, 50 * ms, 250 * ms, 500 * ms}
	writes := []struct {
		to int
		at time.Duration
	}{
		{-1, 10 * ms},      // to no node
		{8, 10 * ms},       // past compAt, so to no node either
		{0, 20 * ms},       // to the publisher
		{2, 30 * ms},       // to a receiver that never completed
		{1, 150 * ms},      // after its receiver completed
		{1, 100 * ms},      // at its receiver's completion: lead 0
		{5, 50*ms - 1},     // lead 1ns
		{3, 250 * ms},      // lead 50ms exactly
		{3, 250*ms - 1},    // lead just past 50ms
		{4, 900 * ms},      // lead 100ms exactly
		{4, 900*ms - 1},    // lead just past 100ms
		{7, 300 * ms},      // lead 200ms exactly
		{7, 300*ms - 1},    // lead just past 200ms
		{6, 0},             // lead 250ms
		{4, 0},             // lead 1s
		{3, 300*ms + 1*us}, // 1us after its receiver completed
	}
	r := &cell.RepairLate{}
	for _, w := range writes {
		r.To = append(r.To, w.to)
		r.At = append(r.At, w.at)
	}
	fmt.Fprintf(&b, "repairlate, publisher 0: %s\n", r.Line(compAt, 0))
	fmt.Fprintf(&b, "repairlate, publisher 3: %s\n", r.Line(compAt, 3))
	fmt.Fprintf(&b, "repairlate, no completions known: %s\n", r.Line(nil, 0))
	fmt.Fprintf(&b, "repairlate, no writes: %s\n", (&cell.RepairLate{}).Line(compAt, 0))

	// A log written through cell.NoteRepairWrite and placed among the hosts. Whatever an earlier test left is taken first.
	cell.TakeRepairWrites()
	ids := []peer.ID{"node-a", "node-b", "node-c"}
	start := time.Unix(1_700_000_000, 0)
	cell.NoteRepairWrite("node-b", 2, start.Add(40*ms))
	cell.NoteRepairWrite("node-x", 1, start.Add(60*ms)) // not a host
	cell.NoteRepairWrite("node-a", 1, start.Add(-5*ms)) // before the publish
	cell.NoteRepairWrite("node-c", 0, start.Add(70*ms)) // no chunk, so no entry
	cell.NoteRepairWrite("node-c", 1, start.Add(90*ms))
	rl := cell.ResolveRepairWrites(cell.TakeRepairWrites(), ids, start)
	fmt.Fprintf(&b, "resolved: to %v at %v\n", rl.To, rl.At)
	fmt.Fprintf(&b, "resolved, line: %s\n", rl.Line([]time.Duration{0, 80 * ms, 0}, 0))
	if left := cell.TakeRepairWrites(); len(left) != 0 {
		t.Errorf("the log holds %d writes after it was resolved, want none", len(left))
	}

	// The pops of rebuilt chunks by fate.
	var many []cell.RepairPop
	for i := range 100 {
		many = append(many, cell.RepairPop{Fate: cell.RepairPopKept, N: 1, Waited: time.Duration((i*37)%100) * 100 * us})
	}
	for i := range 7 {
		many = append(many, cell.RepairPop{Fate: cell.RepairPopSentOnce, N: 1, Waited: time.Duration(i) * 3 * ms})
	}
	many = append(many, cell.RepairPop{Fate: cell.RepairPopCancelled, N: 4, Waited: 12 * ms})
	for _, c := range []struct {
		name string
		p    []cell.RepairPop
	}{
		{"none", nil},
		{"one kept, no wait", []cell.RepairPop{{Fate: cell.RepairPopKept, N: 1}}},
		{"every fate but sent once", []cell.RepairPop{{Fate: cell.RepairPopKept, N: 3, Waited: 1250 * us},
			{Fate: cell.RepairPopCancelled, N: 1, Waited: 7 * ms}, {Fate: cell.RepairPopCancelled, N: 2, Waited: 2 * ms},
			{Fate: cell.RepairPopProjected, N: 1, Waited: 33*ms + 350*us}}},
		{"sent once too", []cell.RepairPop{{Fate: cell.RepairPopKept, N: 1, Waited: 4 * ms},
			{Fate: cell.RepairPopSentOnce, N: 2}}},
		{"an entry of no chunk", []cell.RepairPop{{Fate: cell.RepairPopProjected, N: 0, Waited: 5 * ms}}},
		{"many waits", many},
	} {
		fmt.Fprintf(&b, "repairpop, %s: %s\n", c.name, cell.RepairPopLine(c.p))
	}

	// A message's summary: the nearest rank over every receiver, censored nodes ranked last.
	down := make([]time.Duration, 99)
	for i := range down {
		down[i] = time.Duration(99-i) * ms
	}
	for _, c := range []struct {
		name string
		s    cell.DiffusionStats
	}{
		{"all 4 receivers of 5", cell.DiffusionStats{N: 5, CompTimes: []time.Duration{40 * ms, 10 * ms, 30 * ms, 20 * ms},
			RxBytes: 5000}},
		{"2 receivers of 5, censored", cell.DiffusionStats{N: 5, CompTimes: []time.Duration{25 * ms, 15 * ms}, RxBytes: 4999}},
		{"the 1 receiver of 2", cell.DiffusionStats{N: 2, CompTimes: []time.Duration{9 * ms}, RxBytes: 3}},
		{"none of 2", cell.DiffusionStats{N: 2}},
		{"a cell of 1", cell.DiffusionStats{N: 1, RxBytes: 7}},
		{"partial-message bytes", cell.DiffusionStats{N: 4, CompTimes: []time.Duration{3 * ms, 1 * ms, 2 * ms},
			RxBytes: 1000, PartialRx: 337}},
		{"99 receivers of 100", cell.DiffusionStats{N: 100, CompTimes: down, RxBytes: 100 * 131072}},
	} {
		before := fmt.Sprint(c.s.CompTimes)
		m := cell.Summarise(c.s)
		fmt.Fprintf(&b, "summarise, %s: p50 %v p90 %v p99 %v rx/node %d\n", c.name, m.P50, m.P90, m.P99, m.RxPerNode)
		if after := fmt.Sprint(c.s.CompTimes); after != before {
			t.Errorf("summarise reordered the completion times of %q: %s, was %s", c.name, after, before)
		}
	}
	golden.Check(t, "cell", "result", b.String())
}
