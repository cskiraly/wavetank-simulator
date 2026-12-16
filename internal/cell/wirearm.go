// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

import (
	"github.com/cskiraly/wavetank-simulator/internal/diag"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
)

// WireArm is one encoded message set ready to publish, plus the sizes the model needs. The arm builders build
// the payload cells' arms (arms.go); DasBuild builds the DAS cell's.
type WireArm struct {
	Name  string
	Msgs  [][]byte
	Known map[trace.Digest]int
	Total int // summed encoded bytes actually put on the wire
	Max   int // largest single message, the marginal-hop cost
	// Need is how many distinct messages complete a node: len(Msgs) for plain arms, K for a
	// Reed-Solomon coded arm whose Msgs carry K systematic plus parity segments.
	Need int
}

// CompleteAt returns the arm's completion threshold.
func (a WireArm) CompleteAt() int {
	if a.Need > 0 {
		return a.Need
	}
	return len(a.Msgs)
}

// IDs is the router's message id for each of the arm's messages, in index order: diag.SegmentIDs with the id function
// every node of the cell installs (MsgIDFn).
func (a WireArm) IDs() []string { return diag.SegmentIDs(a.Msgs, MsgIDFn()) }
