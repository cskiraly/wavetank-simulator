// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package report

import (
	"fmt"
	"time"
)

// RepairLate is a block's rebuilt chunks written to peers, each set against its receiver's completion: written after
// the receiver completed, or before it by at most 50 ms, 50-100 ms, 100-200 ms or more (Before, in that order), and
// apart from those, the writes to the publisher, to a receiver that never completed and to no node.
type RepairLate struct {
	Written, After      int
	Before              [4]int
	ToPub, Never, Other int
}

// RepairLateLine is the repairlate line.
func RepairLateLine(r RepairLate) string {
	return fmt.Sprintf("repairlate: rebuilt chunks written %d; after the receiver completed %d; before it by at most 50ms %d, "+
		"50-100ms %d, 100-200ms %d, more %d; to the publisher %d, to a receiver never completed %d, to no node %d",
		r.Written, r.After, r.Before[0], r.Before[1], r.Before[2], r.Before[3], r.ToPub, r.Never, r.Other)
}

// RepairPopFate is the rebuilt chunks popped from peer queues with one fate: how many, and their wait in the queue,
// its mean and its 50th, 90th and 99th percentiles.
type RepairPopFate struct {
	N                   int
	Mean, P50, P90, P99 time.Duration
}

// RepairPops is a block's pops of rebuilt chunks, in all and by fate.
type RepairPops struct {
	Total                                int
	Kept, Cancelled, Projected, SentOnce RepairPopFate
}

// RepairPopLine is the repairpop line, with the waits in ms. The sent-once fate is named only when it happened, so
// that a line without it reads as before.
func RepairPopLine(p RepairPops) string {
	ms := func(d time.Duration) string { return fmt.Sprintf("%.1f", float64(d)/float64(time.Millisecond)) }
	out := fmt.Sprintf("repairpop: rebuilt chunks popped %d", p.Total)
	for _, f := range []struct {
		name   string
		fate   RepairPopFate
		ifSeen bool
	}{{"kept", p.Kept, false}, {"cancelled", p.Cancelled, false}, {"projected", p.Projected, false},
		{"sent once", p.SentOnce, true}} {
		if f.ifSeen && f.fate.N == 0 {
			continue
		}
		out += fmt.Sprintf("; %s %d", f.name, f.fate.N)
		if f.fate.N == 0 {
			continue
		}
		out += fmt.Sprintf(" (waited ms: mean %s, p50 %s, p90 %s, p99 %s)", ms(f.fate.Mean), ms(f.fate.P50),
			ms(f.fate.P90), ms(f.fate.P99))
	}
	return out
}
