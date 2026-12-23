// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

// These tests check sgagg.go's code; the helpers here serve only them.

import (
	"bytes"
	"errors"
	"reflect"
	"testing"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/wire"
)

// aggHeld is the rule's held states of gs, in order.
func aggHeld(r *smallSGAggRule, gs ...seacast.GroupID) []bool {
	out := make([]bool, len(gs))
	for i, g := range gs {
		out[i] = r.held(g)
	}
	return out
}

func aggGroup(i int) seacast.GroupID {
	return seacast.NewGroupID(smallSGTypeAggregate, [32]byte{0xa9, byte(i)}, 0) // lint:ignore uintcast -- a small test index.
}

// TestSmallSGAggregateRule is the known-answer test of the rule in three scenarios, on vote sets, every group of one
// slot and committee.
//   - the most votes are forwarded: {0}, {1}, {0,1}, {0,1} give held [false, true] after two, [true, true, false, true]
//     after four;
//   - none takes the place of one that passed: {0}, {1}, then the first passes: [false, true];
//   - a covered one is never forwarded: {0,1}, {0}, {0,1}, {0,2}, each ranked and settled in turn, are forwarded
//     [true, false, false, true]; once {0,1} passed, {0} and {0,1} are covered and {0,1,2} is not.
func TestSmallSGAggregateRule(t *testing.T) {
	one := func(int) int { return 0 }
	t.Run("most votes", func(t *testing.T) {
		r := newSmallSGAggRule(one, &smallSGAggStats{})
		sets := [][]uint64{*voteSet(0), *voteSet(1), *voteSet(0, 1), *voteSet(0, 1)}
		gs := []seacast.GroupID{aggGroup(0), aggGroup(1), aggGroup(2), aggGroup(3)}
		r.open(gs[0], 0, sets[0])
		r.open(gs[1], 1, sets[1])
		if got := aggHeld(r, gs[:2]...); !reflect.DeepEqual(got, []bool{false, true}) {
			t.Fatalf("held after two %v, want [false true]", got)
		}
		r.open(gs[2], 2, sets[2])
		r.open(gs[3], 3, sets[3])
		if got := aggHeld(r, gs...); !reflect.DeepEqual(got, []bool{true, true, false, true}) {
			t.Fatalf("held after four %v, want [true true false true]", got)
		}
		if n := r.stats.heldAtRank.Load(); n != 2 {
			t.Errorf("held at rank %d, want 2 (the second and the fourth)", n)
		}
	})
	t.Run("none takes the place of one that passed", func(t *testing.T) {
		r := newSmallSGAggRule(one, &smallSGAggStats{})
		first, other := aggGroup(0), aggGroup(1)
		r.open(first, 0, *voteSet(0))
		r.open(other, 1, *voteSet(1))
		r.settle(first)
		if got := aggHeld(r, first, other); !reflect.DeepEqual(got, []bool{false, true}) {
			t.Fatalf("held %v, want [false true]", got)
		}
	})
	t.Run("covered never forwarded", func(t *testing.T) {
		st := &smallSGAggStats{}
		r := newSmallSGAggRule(one, st)
		var forwarded, atRank []bool
		for i, set := range [][]uint64{*voteSet(0, 1), *voteSet(0), *voteSet(0, 1), *voteSet(0, 2)} {
			g := aggGroup(i)
			r.open(g, i, set)
			atRank = append(atRank, r.held(g))
			r.settle(g)
			forwarded = append(forwarded, !r.held(g))
			if i == 0 {
				for _, c := range []struct {
					set     []uint64
					covered bool
				}{{*voteSet(0), true}, {*voteSet(0, 1), true}, {*voteSet(0, 1, 2), false}} {
					if got := r.covered(0, c.set); got != c.covered {
						t.Errorf("covered(%b) %v, want %v", c.set[0], got, c.covered)
					}
				}
			}
		}
		if !reflect.DeepEqual(forwarded, []bool{true, false, false, true}) {
			t.Fatalf("forwarded %v, want [true false false true]", forwarded)
		}
		// Added after a mutation of rank passed the test: the covered ones are held from their rank, before their level 2.
		if !reflect.DeepEqual(atRank, []bool{false, true, true, false}) {
			t.Fatalf("held at rank %v, want [false true true false]", atRank)
		}
		if a, b := st.settledHeld.Load(), st.letGo.Load(); a != 2 || b != 0 {
			t.Errorf("settled held %d, let go %d; want 2 and 0", a, b)
		}
	})
	t.Run("no hold", func(t *testing.T) { // SMSG_SG_AGG_RULE=off: the groups that "covered never forwarded" holds go out
		st := &smallSGAggStats{}
		r := newSmallSGAggRule(one, st)
		r.noHold = true
		for i, set := range [][]uint64{*voteSet(0, 1), *voteSet(0), *voteSet(0, 1), *voteSet(0, 2)} {
			g := aggGroup(i)
			r.open(g, i, set)
			if r.held(g) {
				t.Fatalf("group %d held at its rank", i)
			}
			r.settle(g)
			if r.held(g) {
				t.Fatalf("group %d held after its level 2", i)
			}
		}
		if n, h, s, l := st.ranked.Load(), st.heldAtRank.Load(), st.settledHeld.Load(), st.letGo.Load(); n != 4 || h != 0 || s != 0 || l != 0 {
			t.Errorf("ranked %d, held at rank %d, settled held %d, let go %d; want 4, 0, 0, 0", n, h, s, l)
		}
	})
}

// TestSmallSGAggregateType is the known-answer test of the type's own part:
//   - a held group's write is skipped and its offer refused; a group with no record is written and offered;
//   - the first write of a group to a peer carries the claim, the second none; after Told none either; after Linked the
//     claim again;
//   - Read with an attachment of another length is a violation; with the claim or none it gives the chunk back, and
//     ranks the group;
//   - a node's own aggregate is never held, even when a later group of its committee has more votes.
func TestSmallSGAggregateType(t *testing.T) {
	sets := map[int]*[]uint64{0: voteSet(0), 1: voteSet(1), 2: voteSet(0, 1)}
	g0, g1, g2 := aggGroup(0), aggGroup(1), aggGroup(2)
	groupOf := map[seacast.GroupID]int{g0: 0, g1: 1, g2: 2}
	st := &smallSGAggStats{}
	a := newSmallSGAggregate(newSmallSGAggRule(func(int) int { return 0 }, st), groupOf, func(k int) *[]uint64 { return sets[k] })
	chunk := func(g seacast.GroupID) seacast.Chunk {
		return seacast.Chunk{Group: g, Index: 3, Context: bytes.Repeat([]byte{1}, wire.PayloadContextLen),
			Header: bytes.Repeat([]byte{2}, wire.DescriptorLen), Proof: bytes.Repeat([]byte{3}, 64), Data: bytes.Repeat([]byte{4}, 100)}
	}
	if !a.Offerable(g0) {
		t.Fatal("a group with no record is refused an offer")
	}
	att, pieces, ok := a.Write("P", chunk(g0))
	if !ok || len(att) != smallSGClaimLen {
		t.Fatalf("first write to P: ok %v, attachment %d B; want the claim of %d B", ok, len(att), smallSGClaimLen)
	}
	if att2, _, ok := a.Write("P", chunk(g0)); !ok || len(att2) != 0 {
		t.Fatalf("second write to P: ok %v, attachment %d B; want none", ok, len(att2))
	}
	a.Told(g1, "Q")
	if att3, _, ok := a.Write("Q", chunk(g1)); !ok || len(att3) != 0 {
		t.Fatalf("write to Q after Told: ok %v, attachment %d B; want none", ok, len(att3))
	}
	a.Linked("P")
	if att4, _, ok := a.Write("P", chunk(g0)); !ok || len(att4) != smallSGClaimLen {
		t.Fatalf("write to P after Linked: ok %v, attachment %d B; want the claim", ok, len(att4))
	}
	if n := st.claims.Load(); n != 2 {
		t.Errorf("claims written %d, want 2", n)
	}
	if _, _, err := a.Read("P", g0, []byte{1, 2, 3, 4, 5}, pieces); !errors.Is(err, wire.ErrViolation) {
		t.Errorf("Read with a 5-byte attachment: %v, want a violation", err)
	}
	// g0 ({0}) is ranked first and is the primary; g1 ({1}) comes next and is held.
	for _, g := range []seacast.GroupID{g0, g1} {
		_, pieces, _ := a.smallSGPayloadLike.Write("", chunk(g))
		var att []byte
		if g == g0 {
			att = smallSGClaim
		}
		c, admit, err := a.Read("P", g, att, pieces)
		if err != nil || !admit || c.Group != g {
			t.Fatalf("Read of %v: %v, admit %v, group %v", g, err, admit, c.Group)
		}
	}
	if n := st.ranked.Load(); n != 2 {
		t.Errorf("ranked %d, want 2", n)
	}
	if _, _, ok := a.Write("R", chunk(g1)); ok {
		t.Error("a held group's write was not skipped")
	}
	if a.Offerable(g1) {
		t.Error("a held group's offer was not refused")
	}
	if a, b := st.writesSkipped.Load(), st.offersRefused.Load(); a != 1 || b != 1 {
		t.Errorf("writes skipped %d, offers refused %d; want 1 and 1", a, b)
	}
	// Another node published g2's committee's aggregate {0} itself; a later {0,1} would displace a primary, but not
	// its own.
	own := newSmallSGAggRule(func(int) int { return 0 }, &smallSGAggStats{})
	own.own(g0, 0, *sets[0])
	own.open(g2, 2, *sets[2])
	if own.held(g0) {
		t.Error("the node's own aggregate is held")
	}
}
