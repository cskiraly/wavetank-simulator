// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

// This test checks order.go's code.

import (
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/arm/seacastgo"
	"github.com/libp2p/go-libp2p/core/peer"
)

// TestSmallOrder is the known-answer test of SMSG_ORDER's record: add marks a copy of an index the node read before
// as a duplicate; markOf hands a writer's writes of a chunk to its reader oldest first, then none; smallOrderRead
// counts a pair's arrivals, duplicates, senders and writes to the K-th distinct frame and no further, its times from
// the release at the 1st, 2nd and K-th, and the arrival record's lag; and line and dump read a slot's pairs of a
// message and a member but the publisher.
func TestSmallOrder(t *testing.T) {
	w := &smallWorkload{kinds: []smallKind{{spec: smallKindSpec{name: "votes"}},
		{spec: smallKindSpec{name: "block"}, member: [][]bool{{true, true, true}}}},
		msgs: make([][][]byte, 1), kind: []int{1}, subnet: []int{0}, need: []int{3}, pub: []int{0}, perSlot: 1}
	o := newSmallOrder(w, map[string]bool{"block": true}, 3)
	if !o.on[1] || o.on[0] {
		t.Fatalf("on %v, want the block (kind 1) only", o.on)
	}
	o.add(1, 0, 3, "a", orderPending)
	o.add(1, 0, 3, "b", orderPending)
	o.add(1, 0, 70, "b", orderPending) // an index in the second word of the bits
	if l := o.log[1][0]; len(l) != 3 || l[0].dup || !l[1].dup || l[2].dup {
		t.Errorf("node 1's log %+v: want the second read of index 3 a duplicate, the others not", l)
	}
	o.wrote(2, 1, 0, 3, seacastgo.WritePush)
	o.wrote(2, 1, 0, 3, seacastgo.WriteAnswer)
	if a, b, c := o.markOf(2, 1, 0, 3), o.markOf(2, 1, 0, 3), o.markOf(2, 1, 0, 3); a != seacastgo.WritePush ||
		b != seacastgo.WriteAnswer || c != orderUnmatched {
		t.Errorf("markOf: %d, %d, %d; want push, answer, unmatched", a, b, c)
	}

	log := []smallArrival{
		{at: 1100, from: "A", index: 5, mark: seacastgo.WritePush},
		{at: 1200, from: "A", index: 5, dup: true, mark: seacastgo.WritePush},
		{at: 1300, from: "B", index: 0, mark: seacastgo.WriteAnswer},
		{at: 1500, from: "B", index: 7, mark: orderUnmatched},      // the K-th (K = 3)
		{at: 1600, from: "C", index: 2, mark: seacastgo.WritePush}, // after the K-th: not counted
	}
	p := smallOrderRead(log, 1000, 1550, 3)
	want := smallOrderPair{got: true, arrivals: 4, dups: 1, senders: 2, topFrom: 2, at: [5]time.Duration{100, 300, -1, -1, 500},
		toArr: 50, hasArr: true, firstIndex: 5}
	want.marks[seacastgo.WritePush], want.marks[seacastgo.WriteAnswer], want.marks[seacastgo.WriteKinds] = 1, 1, 1
	want.lastMarks = want.marks // the last 4 of 3: all of them
	want.markAt[seacastgo.WritePush] = []time.Duration{100}
	want.markAt[seacastgo.WriteAnswer] = []time.Duration{300}
	want.markAt[seacastgo.WriteKinds] = []time.Duration{500}
	if !reflect.DeepEqual(p, want) {
		t.Errorf("smallOrderRead:\n got %+v\nwant %+v", p, want)
	}
	p = smallOrderRead(log, 1000, 0, 5)
	if p.got || p.arrivals != 5 || p.dups != 1 || p.senders != 3 || p.at[4] != -1 || p.hasArr || p.at[2] != 600 {
		t.Errorf("K = 5, not reached: %+v; want 5 arrivals, 1 duplicate, 3 senders, the 4th at 600, no K-th", p)
	}
	fork := smallOrderRead([]smallArrival{{at: 1100, from: "A", index: 1, mark: orderNoMark}}, 1000, 0, 1)
	if fork.marks != ([seacastgo.WriteKinds + 1]int{}) || !fork.got || fork.at[4] != 100 || fork.at[0] != -1 {
		t.Errorf("a fork frame: %+v; want no write counted, the K-th (K = 1) at 100 and no 1st step", fork)
	}

	// line: node 0 published; node 1 reads indices 3, 3 again and 70 (K = 3: no K-th); node 2 reads 0, 1, 2 from
	// node 1, by push, answer, push.
	rec := &smallRecords{arr: make([][]atomic.Int64, 3), pub: make([]atomic.Int64, 1), skipped: make([]atomic.Bool, 1)}
	for i := range rec.arr {
		rec.arr[i] = make([]atomic.Int64, 1)
	}
	ms := func(n int64) int64 { return n * int64(time.Millisecond) }
	o2 := newSmallOrder(w, map[string]bool{"block": true}, 3)
	o2.log[1][0] = []smallArrival{{at: ms(1100), from: "n2", index: 3, mark: orderPending},
		{at: ms(1150), from: "n0", index: 3, dup: true, mark: orderPending}, {at: ms(1200), from: "n0", index: 70, mark: orderPending}}
	o2.log[2][0] = []smallArrival{{at: ms(1100), from: "n1", index: 0, mark: orderPending},
		{at: ms(1200), from: "n1", index: 1, mark: orderPending}, {at: ms(1400), from: "n1", index: 2, mark: orderPending}}
	o2.log[0][0] = []smallArrival{{at: ms(1000), from: "n0", index: 9, mark: orderNoMark}} // the publisher's: left out of line
	for j, m := range []int8{seacastgo.WritePush, seacastgo.WriteAnswer, seacastgo.WritePush} {
		o2.wrote(1, 2, 0, int32(j), m) // lint:ignore uintcast -- j is below 3.
	}
	rec.pub[0].Store(ms(1000))
	rec.arr[2][0].Store(ms(1400))
	ids := map[peer.ID]int{"n0": 0, "n1": 1, "n2": 2}
	idx := func(p peer.ID) int {
		if j, ok := ids[p]; ok {
			return j
		}
		return -1
	}
	got := o2.line(w, rec, 0, func(int) string { return "seacast-go" }, idx)
	for _, s := range []string{"kind block (seacast-go): 2 pairs, 1 without the K-th (K = 3)", "arrivals p50 3 p90 3 max 3",
		"of them duplicates p50 0", "senders of the K p50 1", "the most of the K from one sender p50 3",
		"1: p50 100ms p90 100ms, 2: p50 200ms p90 200ms, K-th: p50 400ms p90 400ms",
		"the arrival record after the K-th p50 0ms p90 0ms (0 pairs before it)",
		"the K by write: push 2, answer 1, repair 0, other 0, unmatched 0; the last 4 of the K: push 2, answer 1",
		"pushes p50 100ms p90 400ms, answers p50 200ms p90 200ms, repairs none",
		"first arrivals: 2 distinct indices, index 0 at 1 pairs, data indices (below K) at 1 of 2"} {
		if !strings.Contains(got, s) {
			t.Errorf("line %q lacks %q", got, s)
		}
	}
	w.kinds[1].member[0][1] = false // node 1 outside the message's topic: its pair is left out
	if got := o2.line(w, rec, 0, func(int) string { return "seacast-go" }, idx); !strings.Contains(got, "1 pairs, 0 without the K-th") {
		t.Errorf("node 1 not a member: line %q, want 1 pair, 0 without the K-th", got)
	}
	w.kinds[1].member[0][1] = true
	path := t.TempDir() + "/order.tsv"
	if err := o2.dump(path, w, rec, 0, idx); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	want7 := []string{"1\t0\tblock\t0\t0\t0\t9\t0\t0\t-\t1\t1\t3", "1\t0\tblock\t1\t0\t100000\t3\t2\t0\tunmatched\t0\t1\t3",
		"1\t0\tblock\t1\t1\t150000\t3\t0\t1\tunmatched\t0\t1\t3", "1\t0\tblock\t1\t2\t200000\t70\t0\t0\tunmatched\t0\t1\t3",
		"1\t0\tblock\t2\t0\t100000\t0\t1\t0\tpush\t0\t1\t3", "1\t0\tblock\t2\t1\t200000\t1\t1\t0\tanswer\t0\t1\t3",
		"1\t0\tblock\t2\t2\t400000\t2\t1\t0\tpush\t0\t1\t3"}
	if !reflect.DeepEqual(lines, want7) {
		t.Errorf("dump:\n got %q\nwant %q", lines, want7)
	}
}
