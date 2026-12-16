// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

// These tests check stagger.go's code; the helpers here serve only them.

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/trace"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// newStaggerCase is the constructed case of TestStaggeredAggregators and TestSmallVoteCover: four
// nodes, one slot of eight one-frame messages. Votes 0 and 2 are on subnet 0 (committee 0's), 1 and
// 3 on subnet 1; aggregates 4 and 5 are committee 0's positions 0 and 1 at nodes 2 and 3, 6 and 7
// committee 1's. Node 3, committee 0's position 1, holds votes 0, 2 and 1 by 3.3 s; it collects
// until 5.4 s. Every node is a member of every topic.
func newStaggerCase(slot time.Time) (*smallWorkload, *smallRecords) {
	ms := time.Millisecond
	at := func(d time.Duration) int64 { return slot.Add(d).UnixNano() }
	st := smallStagger{positions: 2, collect: 4800 * ms, step: 600 * ms, skip: true, subset: true}
	all := [][]bool{{true, true, true, true}, {true, true, true, true}}
	w := &smallWorkload{perSlot: 8, votes: 4, pub: []int{0, 1, 0, 1, 2, 3, 2, 3}, subnet: []int{0, 1, 0, 1, 0, 0, 0, 0},
		kind: []int{0, 0, 0, 0, 1, 1, 1, 1}, offset: make([]time.Duration, 8), class: []string{"x", "x", "x", "x"},
		index: map[trace.Digest]int32{}, frameMsg: make([]int32, 8), msgs: make([][][]byte, 8), need: []int{1, 1, 1, 1, 1, 1, 1, 1}, frames: 8,
		kinds: []smallKind{{spec: smallKindSpec{name: "votes", topics: 2, count: 2}, member: all},
			{spec: smallKindSpec{name: "agg", topics: 1, count: 4, at: 7200 * ms, cutoff: 12000 * ms, stagger: st}, first: 4, member: all[:1]}}}
	for k := range 8 {
		f := []byte(fmt.Sprintf("message %d", k))
		w.msgs[k], w.index[trace.DigestOf(f)], w.frameMsg[k] = [][]byte{f}, int32(k), int32(k) // lint:ignore uintcast -- k < 8.
	}
	rec := &smallRecords{arr: make([][]atomic.Int64, 4), pub: make([]atomic.Int64, 8), aggSet: make([]atomic.Pointer[[]uint64], 8),
		skipped: make([]atomic.Bool, 8)}
	for i := range rec.arr {
		rec.arr[i] = make([]atomic.Int64, 8)
	}
	rec.arr[3][0].Store(at(3100 * ms))
	rec.arr[3][2].Store(at(3200 * ms))
	rec.arr[3][1].Store(at(3300 * ms))
	return w, rec
}

// voteSet is the vote set of the given votes (bit j for vote j), as smallVoteSet makes one.
func voteSet(votes ...int) *[]uint64 {
	s := make([]uint64, 1)
	for _, j := range votes {
		s[0] |= 1 << j
	}
	return &s
}

// TestSmallVoteCover is smallVoteCover's known answer, on newStaggerCase: three votes over two
// committees, one of them unheld at node 1 and one past the cutoff at node 2; and a committee's
// aggregate does not cover another committee's votes. (Until the cleanup it was the second half of
// TestSubsetAtDecode, whose first half checked SMSG_SEG_IGNORE=decode, which Wavetank refuses.)
func TestSmallVoteCover(t *testing.T) {
	ms := time.Millisecond
	slot := time.Unix(1000, 0)
	at := func(d time.Duration) int64 { return slot.Add(d).UnixNano() }
	// Sent: 4 (vote 0) by node 2 at 7.2 s, 5 (votes 0 and 2) by node 3 at 7.8 s, 6 (vote 1) by node
	// 2 at 7.2 s; 7 skipped. Node 1 holds 5 only (it ignored 4 under gossip validation).
	w, rec := newStaggerCase(slot)
	rec.aggSet[4].Store(voteSet(0))
	rec.aggSet[5].Store(voteSet(0, 2))
	rec.aggSet[6].Store(voteSet(1))
	rec.skipped[7].Store(true)
	rec.pub[4].Store(at(7200 * ms))
	rec.pub[5].Store(at(7800 * ms))
	rec.pub[6].Store(at(7200 * ms))
	rec.arr[0][4].Store(at(7300 * ms))
	rec.arr[0][5].Store(at(7900 * ms))
	rec.arr[0][6].Store(at(7400 * ms))
	rec.arr[1][5].Store(at(8000 * ms))
	rec.arr[2][5].Store(at(13000 * ms))
	rec.arr[3][6].Store(at(7500 * ms))
	cutoff := at(12000 * ms)
	// Vote 0 (first released 7.2 s): nodes 0-3 at 100, 800, 0 and 600 ms; vote 2 (7.8 s): 100, 200,
	// 5200 (past the cutoff) and 0; vote 1 (7.2 s): 200, unheld, 0 and 300.
	pairs, by, line := smallVoteCover(w, rec, 4, 8, 4, cutoff, func(int) bool { return true })
	want := "3 votes in the sent aggregates, 12 (node, vote) pairs; held from the vote's first release p50 200ms p90 5200ms p99 censored max censored; by the cutoff 10/12 (0.8333); not held at the slot's end 1"
	if pairs != 12 || by != 10 || line != want {
		t.Errorf("votes: %d pairs, %d by the cutoff, line\n  %s\nwant 12, 10 and\n  %s", pairs, by, line, want)
	}
	p01, b01, _ := smallVoteCover(w, rec, 4, 8, 4, cutoff, func(i int) bool { return i < 2 })
	p23, b23, _ := smallVoteCover(w, rec, 4, 8, 4, cutoff, func(i int) bool { return i >= 2 })
	if p01 != 6 || b01 != 5 || p23 != 6 || b23 != 5 {
		t.Errorf("votes by node set: nodes 0-1 %d pairs %d by, nodes 2-3 %d and %d; want 6, 5, 6, 5", p01, b01, p23, b23)
	}
	// Committee 1's aggregate carrying vote 0 (a committee without simulated votes takes another's):
	// node 1 holds vote 0 by committee 0's aggregate 5 only, so committee 1's vote 0 stays unheld there.
	rec.aggSet[6].Store(voteSet(0))
	if _, _, line := smallVoteCover(w, rec, 6, 8, 4, cutoff, func(i int) bool { return i == 1 }); !strings.HasSuffix(line, "not held at the slot's end 1") {
		t.Errorf("a committee's votes by another committee's aggregate: %s; want vote 0 unheld at node 1", line)
	}
}

// TestStaggeredAggregators is the plan's known answer for the staggered aggregators (BG=pqspec, step
// 4): the four positions' collection ends and releases under pq's constants, should_broadcast_aggregate
// on constructed cases, and the subset rule. Two committees of two positions over four votes: votes 0
// and 2 on subnet 0 (committee 0's), 1 and 3 on subnet 1; aggregates 4 and 5 are committee 0's
// positions 0 and 1 at nodes 2 and 3, 6 and 7 committee 1's.
func TestStaggeredAggregators(t *testing.T) {
	ms := time.Millisecond
	pq := smallStagger{positions: 4, collect: 4800 * ms, step: 600 * ms}
	for p, want := range [][2]time.Duration{{4800 * ms, 7200 * ms}, {5400 * ms, 7800 * ms}, {6000 * ms, 8400 * ms}, {6600 * ms, 9000 * ms}} {
		if c, r := pq.times(7200*ms, p); c != want[0] || r != want[1] {
			t.Errorf("position %d: collects until %v, releases at %v; want %v and %v", p, c, r, want[0], want[1])
		}
	}

	slot := time.Unix(1000, 0)
	at := func(d time.Duration) int64 { return slot.Add(d).UnixNano() }
	newCase := func() (*smallWorkload, *smallRecords) { return newStaggerCase(slot) }
	set := voteSet
	for _, c := range []struct {
		name  string
		setup func(w *smallWorkload, rec *smallRecords)
		send  bool
		votes int
	}{
		{"position 0's aggregate, held, has the same votes: skip", func(_ *smallWorkload, rec *smallRecords) {
			rec.aggSet[4].Store(set(0, 2))
			rec.arr[3][4].Store(at(7300 * ms))
		}, false, 2},
		{"position 0's has one vote fewer: send", func(_ *smallWorkload, rec *smallRecords) {
			rec.aggSet[4].Store(set(0))
			rec.arr[3][4].Store(at(7300 * ms))
		}, true, 2},
		{"position 0's covers but is not held: send", func(_ *smallWorkload, rec *smallRecords) {
			rec.aggSet[4].Store(set(0, 2))
		}, true, 2},
		{"another committee's covers every vote and is held: send", func(_ *smallWorkload, rec *smallRecords) {
			rec.aggSet[6].Store(set(0, 1, 2, 3))
			rec.arr[3][6].Store(at(7300 * ms))
		}, true, 2},
		{"a vote held after the collection's end is not collected: skip", func(_ *smallWorkload, rec *smallRecords) {
			rec.arr[3][2].Store(at(5401 * ms))
			rec.aggSet[4].Store(set(0))
			rec.arr[3][4].Store(at(7300 * ms))
		}, false, 1},
		{"a vote the aggregator published is collected", func(w *smallWorkload, rec *smallRecords) {
			w.pub[2] = 3
			rec.arr[3][2].Store(0)
			rec.aggSet[4].Store(set(0))
			rec.arr[3][4].Store(at(7300 * ms))
		}, true, 2},
	} {
		w, rec := newCase()
		c.setup(w, rec)
		if got := smallAggregate(t, w, rec, 5, slot); got != c.send || rec.skipped[5].Load() == c.send {
			t.Errorf("%s: send %v (skipped %v), want send %v", c.name, got, rec.skipped[5].Load(), c.send)
		}
		if c.send {
			if s := rec.aggSet[5].Load(); s == nil || setCount(*s) != c.votes {
				t.Errorf("%s: the kept set %v, want %d votes", c.name, s, c.votes)
			}
		} else if s := smallVoteSet(w, rec, 3, 0, 0, at(5400*ms)); setCount(s) != c.votes {
			t.Errorf("%s: %d votes collected, want %d", c.name, setCount(s), c.votes)
		}
	}

	// The subset rule at node 1: it accepts committee 0's position 1 (votes 0 and 2), then ignores
	// position 0 with a subset or the same votes, and accepts committee 1's aggregate.
	w, rec := newCase()
	rec.aggSet[5].Store(set(0, 2))
	rec.aggSet[6].Store(set(1))
	r := newSmallSubsetRules(w, rec, 4)[1]
	msg := func(k int) *pubsub.Message { return &pubsub.Message{Message: &pubsubpb.Message{Data: w.msgs[k][0]}} }
	for _, c := range []struct {
		k    int
		set  *[]uint64
		want pubsub.ValidationResult
	}{
		{5, nil, pubsub.ValidationAccept},
		{4, set(0), pubsub.ValidationIgnore},
		{4, set(0, 2), pubsub.ValidationIgnore},
		{4, set(0, 2, 3), pubsub.ValidationAccept},
		{6, nil, pubsub.ValidationAccept},
	} {
		if c.set != nil {
			rec.aggSet[c.k].Store(c.set)
		}
		if got := r.validate(context.Background(), "", msg(c.k)); got != c.want {
			t.Errorf("subset rule, aggregate %d with %d votes: %v, want %v", c.k, setCount(*rec.aggSet[c.k].Load()), got, c.want)
		}
	}
	if got := r.ignored.Load(); got != 2 {
		t.Errorf("subset rule: %d ignores, want 2", got)
	}
}
