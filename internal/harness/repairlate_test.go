// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package harness

import (
	"sync"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/libp2p/go-libp2p/core/peer"
)

// With SEGMENT_REPAIR_LATE set, each rebuilt chunk a node writes (§4.6's push_rebuilt) is logged with
// its receiver and the time of the write, through seacast-go's Written observer (MarkRepair). (In the
// simulator's Prysm checkout the old pubsub fork's v2 path wrote to it too, through WithRepairWritten;
// old SEACAST isn't in Wavetank.) At the horizon the block's log is taken, and cell.RepairLate.Line
// sets each write against its receiver's completion. Measurement only.

var repairWrites struct {
	mu sync.Mutex
	w  []cell.RepairWrite
}

// noteRepairWrite logs n rebuilt chunks written to peer to at at. Any goroutine.
func noteRepairWrite(to peer.ID, n int, at time.Time) {
	repairWrites.mu.Lock()
	defer repairWrites.mu.Unlock()
	for range n {
		repairWrites.w = append(repairWrites.w, cell.RepairWrite{To: to, At: at})
	}
}

// takeRepairWrites returns the log and empties it.
func takeRepairWrites() []cell.RepairWrite {
	repairWrites.mu.Lock()
	defer repairWrites.mu.Unlock()
	w := repairWrites.w
	repairWrites.w = nil
	return w
}

// With SEGMENT_REPAIR_LATE set, each pop of a rebuilt chunk from a peer queue is logged too, with what the
// pop did with it and how long it waited in the queue, through seacast-go's writer's Popped (filter_entry's).
// (The old pubsub fork's v2 path wrote to it too, through WithRepairPopped.)

// armPopFate is the arm's fate as the log's.
func armPopFate(f seacast.PopFate) int {
	switch f {
	case seacast.PopCancelled:
		return cell.RepairPopCancelled
	case seacast.PopProjected:
		return cell.RepairPopProjected
	case seacast.PopSentOnce:
		return cell.RepairPopSentOnce
	default:
		return cell.RepairPopKept
	}
}

var repairPops struct {
	mu sync.Mutex
	p  []cell.RepairPop
}

// noteRepairPop logs n rebuilt chunks popped with fate after waiting. Any goroutine.
func noteRepairPop(fate, n int, waited time.Duration) {
	repairPops.mu.Lock()
	defer repairPops.mu.Unlock()
	repairPops.p = append(repairPops.p, cell.RepairPop{Fate: fate, N: n, Waited: waited})
}

// takeRepairPops returns the pop log and empties it.
func takeRepairPops() []cell.RepairPop {
	repairPops.mu.Lock()
	defer repairPops.mu.Unlock()
	p := repairPops.p
	repairPops.p = nil
	return p
}
