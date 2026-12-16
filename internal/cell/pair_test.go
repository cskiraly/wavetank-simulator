// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell_test

// The pair cell's counting rule's known answer. The pair cell itself, with its knobs, is cell's
// (internal/cell/pair.go).

import (
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
)

// TestJointDone is the counting rule's known answer at Ka = Kb = 4 (K = 8).
func TestJointDone(t *testing.T) {
	p := &cell.Pair{Ka: 4, K: 8, Uep: 2}
	for _, c := range []struct {
		name           string
		sa, sb, pa, pj int
		sys, a, whole  bool
	}{
		{"all of a's systematic frames", 4, 0, 0, 0, true, true, false},
		{"a's window: 2 systematic + 2 own parity", 2, 0, 2, 0, false, true, false},
		{"joint parity does not decode a alone", 3, 0, 0, 3, false, false, false},
		{"whole from joint parity", 3, 2, 0, 3, false, true, true},
		{"b short: joint parity must cover b", 4, 1, 2, 1, true, true, false},
		{"b covered by joint parity", 2, 2, 2, 2, false, true, true},
		{"8 frames but a's window over-full does not decode b", 4, 2, 2, 0, true, true, false},
	} {
		sys, a, whole := p.JointDone(c.sa, c.sb, c.pa, c.pj)
		if sys != c.sys || a != c.a || whole != c.whole {
			t.Errorf("%s: sys %v a %v whole %v, want %v %v %v", c.name, sys, a, whole, c.sys, c.a, c.whole)
		}
	}
}
