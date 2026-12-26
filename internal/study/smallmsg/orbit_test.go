// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

// These tests check orbit.go: the weighted draw of publishers, the slots a kind is sent in, the proposers' streams,
// the vote rules and the nodes' lines.

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
)

func TestSmallMix(t *testing.T) {
	for _, bad := range []string{"", "a", "a=", "a=0", "=1", "a=1,a=2", "a=1,,b=2", "a=1.5"} {
		if _, err := parseSmallMix(bad); err == nil {
			t.Errorf("mix %q parses", bad)
		}
	}
	mix, err := parseSmallMix("pools=2016,vps=192,upper=32,mid=32,home=32")
	if err != nil {
		t.Fatal(err)
	}
	tiers := []cell.LinkTier{{Name: "pools", Count: 100}, {Name: "vps", Count: 600}, {Name: "upper", Count: 100}, {Name: "mid", Count: 100}, {Name: "home", Count: 100}}
	rng := rand.New(rand.NewPCG(1, 2))
	const draws = 230400
	got := make([]int, 5)
	perNode := make([]int, 1000)
	for range draws {
		i := drawSmallMix(mix, tiers, rng)
		perNode[i]++
		got[cell.TierOf(tiers)[i]]++
	}
	for c, want := range []int{201600, 19200, 3200, 3200, 3200} {
		if d := got[c] - want; d*d > 25*want { // five standard deviations of a Poisson count
			t.Errorf("tier %s: %d of %d draws, want about %d", tiers[c].Name, got[c], draws, want)
		}
	}
	for i, k := range perNode {
		if k == 0 {
			t.Errorf("node %d is never drawn", i)
		}
	}
}

func TestSmallSlotsFields(t *testing.T) {
	for _, c := range []struct {
		slots, bytes string
		ok           bool
	}{{"1,5", "5:2326324", true}, {"", "2:7", true}, {"1", "", true}, {"0", "", false}, {"1,1", "", false}, {"1,x", "", false},
		{"1,5", "2:7", false}, {"", "0:7", false}, {"", "2:0", false}, {"", "2", false}} {
		kv := map[string]string{"other": "x"}
		if c.slots != "" {
			kv["slots"] = c.slots
		}
		if c.bytes != "" {
			kv["slotbytes"] = c.bytes
		}
		slots, sizes, err := smallSlotsFromFields(kv)
		if (err == nil) != c.ok {
			t.Errorf("%+v: error %v", c, err)
		}
		if err == nil && (len(kv) != 1 || (slots == nil) != (c.slots == "") || (sizes == nil) != (c.bytes == "")) {
			t.Errorf("%+v: slots %v, sizes %v, fields left %v", c, slots, sizes, kv)
		}
	}
	k := smallKindSpec{bytes: 100, slotBytes: map[int]int{5: 7}}
	if a, b := k.bytesIn(0), k.bytesIn(4); a != 100 || b != 7 {
		t.Errorf("slot 1's messages have %d B and slot 5's %d, want 100 and 7", a, b)
	}
}

// TestSmallProposerStreams: with streams of their own, the pools' proposers are the ones they have alone.
func TestSmallProposerStreams(t *testing.T) {
	draw := func(tiers ...string) map[string][]int {
		all := rand.New(rand.NewPCG(1024, 0x5a11_0005))
		streams := smallProposerStreams(t, tiers, 1024, all)
		out := map[string][]int{}
		for range 8 {
			for _, name := range tiers {
				out[name] = append(out[name], streams[name].IntN(100))
			}
		}
		return out
	}
	alone := fmt.Sprint(draw("pools")["pools"])
	if got := fmt.Sprint(draw("home", "pools")["pools"]); got == alone {
		t.Error("one stream for both tiers draws the pools' proposers as they are alone")
	}
	t.Setenv("SMSG_PROPOSER_OWN", "1")
	both := draw("home", "pools")
	if got := fmt.Sprint(both["pools"]); got != alone {
		t.Errorf("the pools' proposers %v, alone %v", got, alone)
	}
	if fmt.Sprint(both["home"]) == alone {
		t.Error("the home tier draws from the pools' stream")
	}
}

// lineTB is a cell.TB that keeps the lines a report logs and the errors it raises.
type lineTB struct {
	cell.TB
	lines, errs []string
}

func (l *lineTB) Helper()                        {}
func (l *lineTB) Logf(format string, a ...any)   { l.lines = append(l.lines, fmt.Sprintf(format, a...)) }
func (l *lineTB) Errorf(format string, a ...any) { l.errs = append(l.errs, fmt.Sprintf(format, a...)) }

// TestSmallSlotsReport: a kind sent in slot 2 alone, of its own size there, passes; an arrival of a missed kind, a
// message missing and another size are errors; a covered aggregate is not missing.
func TestSmallSlotsReport(t *testing.T) {
	fixture := func() (*smallWorkload, *smallRecords) {
		w := &smallWorkload{perSlot: 2, size: []int{10, 10, 40, 40}, kinds: []smallKind{{},
			{spec: smallKindSpec{name: "block", topics: 1, count: 2, bytes: 10, slots: map[int]bool{2: true}, slotBytes: map[int]int{2: 40}}}}}
		rec := &smallRecords{pub: make([]atomic.Int64, 4), skipped: make([]atomic.Bool, 4), arr: [][]atomic.Int64{make([]atomic.Int64, 4), make([]atomic.Int64, 4)}}
		rec.pub[2].Store(1)
		rec.pub[3].Store(1)
		rec.arr[1][2].Store(5)
		return w, rec
	}
	read := func(w *smallWorkload, rec *smallRecords, s int) ([]string, []string) {
		l := &lineTB{TB: t}
		smallSlotsReport(l, w, rec, nil, s, s*w.perSlot, 2, time.Unix(12, 0))
		return l.lines, l.errs
	}
	w, rec := fixture()
	for s, want := range []string{"        kind block, slots=: 0 messages of 10 B sent in slot 1, 0 arrivals", "        kind block, slots=: 2 messages of 40 B sent in slot 2, 1 arrivals"} {
		if lines, errs := read(w, rec, s); len(errs) != 0 || len(lines) != 1 || lines[0] != want {
			t.Errorf("slot %d: %q, errors %q; want %q", s+1, lines, errs, want)
		}
	}
	rec.arr[0][1].Store(3)
	if _, errs := read(w, rec, 0); len(errs) != 1 {
		t.Errorf("an arrival of a missed kind: errors %q, want one", errs)
	}
	w, rec = fixture()
	rec.pub[3].Store(0)
	rec.skipped[3].Store(true)
	if _, errs := read(w, rec, 1); len(errs) != 1 {
		t.Errorf("a message missing: errors %q, want one", errs)
	}
	w.kinds[1].spec.stagger.positions = 2
	if _, errs := read(w, rec, 1); len(errs) != 0 {
		t.Errorf("a covered aggregate: errors %q, want none", errs)
	}
	w, rec = fixture()
	w.size[3] = 10
	if _, errs := read(w, rec, 1); len(errs) != 1 {
		t.Errorf("another size: errors %q, want one", errs)
	}
}

// TestSmallVoteGate: a voter with the block before the deadline votes as it arrives, one without it at the
// deadline; a vote for the block waits at a node until its block, and a vote without it doesn't.
func TestSmallVoteGate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		data := [][]byte{[]byte("vote a"), []byte("vote b"), []byte("block")}
		w := &smallWorkload{perSlot: 3, votes: 2, kind: []int{0, 0, 1}, pub: []int{0, 1, 2}, msgs: make([][][]byte, 3), index: map[trace.Digest]int32{}, frameMsg: []int32{0, 1, 2},
			kinds: []smallKind{{spec: smallKindSpec{name: "votes"}, all: true}, {spec: smallKindSpec{name: "block", topics: 1, count: 1}, all: true, first: 2}}}
		for f, d := range data {
			w.index[trace.DigestOf(d)] = int32(f) // lint:ignore uintcast -- three frames.
		}
		t.Setenv("SMSG_VOTE_RULES", "arrival,hold")
		g := newSmallVoteGate(t, w, smallConfig{slots: 1, verify: time.Microsecond}, 4)
		for i := range 4 {
			g.open(i)
		}
		start := time.Now()
		due := start.Add(3 * time.Second)
		left := make([]time.Duration, 2)
		var wg sync.WaitGroup
		for k := range 2 {
			wg.Go(func() {
				at, ok := g.leave(t.Context(), k, due)
				if !ok {
					t.Error("the wait ended early")
				}
				left[k] = at.Sub(start)
			})
		}
		time.Sleep(time.Second)
		g.has(0, 2)
		g.has(0, 2) // a second arrival changes nothing
		g.has(1, 0) // a vote is no block
		wg.Wait()
		if left[0] != time.Second || left[1] != 3*time.Second || !g.forBlock[0].Load() || g.forBlock[1].Load() {
			t.Errorf("the votes left after %v, for the block %t and %t; want 1s and 3s, true and false", left, g.forBlock[0].Load(), g.forBlock[1].Load())
		}
		next := func(context.Context, peer.ID, *pubsub.Message) pubsub.ValidationResult {
			return pubsub.ValidationAccept
		}
		took := func(ctx context.Context, from peer.ID, d []byte) (time.Duration, pubsub.ValidationResult) {
			t0 := time.Now()
			r := g.validator(3, "me", next)(ctx, from, smallTestMessage(d))
			return time.Since(t0), r
		}
		if d, r := took(t.Context(), "other", data[1]); d != 0 || r != pubsub.ValidationAccept {
			t.Errorf("a vote without the block: result %v after %v, want accept at once", r, d)
		}
		if d, r := took(t.Context(), "me", data[0]); d != 0 || r != pubsub.ValidationAccept {
			t.Errorf("the node's own vote: result %v after %v, want accept at once", r, d)
		}
		short, cancel := context.WithTimeout(t.Context(), time.Second)
		if d, r := took(short, "other", data[0]); d != time.Second || r != pubsub.ValidationIgnore {
			t.Errorf("a held vote as pubsub closes: result %v after %v, want ignore after 1s", r, d)
		}
		cancel()
		wg.Go(func() {
			time.Sleep(700 * time.Millisecond)
			g.has(3, 2)
		})
		if d, r := took(t.Context(), "other", data[0]); d != 700*time.Millisecond || r != pubsub.ValidationAccept {
			t.Errorf("a held vote: result %v after %v, want accept after 700ms", r, d)
		}
		wg.Wait()
		if d, _ := took(t.Context(), "other", data[0]); d != 0 || len(g.waits[3]) != 1 || g.waits[3][0] != 700*time.Millisecond {
			t.Errorf("with the block: held %v; the waits recorded %v, want one of 700ms", d, g.waits[3])
		}
	})
}

// TestSmallAfterBlock: a kind with after=block leaves at its own time when its publisher has the block by then,
// else when the block arrives, and not at all once the slot has ended.
func TestSmallAfterBlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := &smallWorkload{perSlot: 3, kind: []int{1, 2, 2}, pub: []int{2, 0, 1}, kinds: []smallKind{{}, {}, {}}}
		g := &smallVoteGate{w: w, kind: 1, seen: make([][]chan struct{}, 3), closed: make([][]atomic.Bool, 3)}
		for i := range 3 {
			g.closed[i] = make([]atomic.Bool, 1)
			g.open(i)
		}
		start := time.Now()
		left := make([]time.Duration, 3)
		var wg sync.WaitGroup
		for k := 1; k < 3; k++ {
			wg.Go(func() {
				at, ok := g.after(t.Context(), k, start.Add(time.Second), start.Add(12*time.Second))
				if !ok || !time.Now().Equal(at) {
					t.Errorf("message %d: %t at %v, returned %v", k, ok, time.Now(), at)
				}
				left[k] = at.Sub(start)
			})
		}
		time.Sleep(400 * time.Millisecond)
		g.has(0, 0)
		time.Sleep(time.Second)
		g.has(1, 0)
		wg.Wait()
		if left[1] != time.Second || left[2] != 1400*time.Millisecond {
			t.Errorf("the messages left after %v and %v, want 1s and 1.4s", left[1], left[2])
		}
		w.pub[1] = 2 // a publisher that never gets the block
		if _, ok := g.after(t.Context(), 1, start.Add(time.Second), start.Add(12*time.Second)); ok || time.Since(start) != 12*time.Second {
			t.Errorf("without the block: left %t after %v, want not to leave, at the slot's end, 12s", ok, time.Since(start))
		}
		late := time.Now() // the next slot, whose publisher gets the block a second after the slot's end
		w.pub[1] = 2
		time.AfterFunc(13*time.Second, func() { g.has(2, 0) })
		if _, ok := g.after(t.Context(), 1, late.Add(time.Second), late.Add(12*time.Second)); ok || time.Since(late) != 12*time.Second {
			t.Errorf("with the block after the slot's end: left %t after %v, want not to leave, at the slot's end, 12s", ok, time.Since(late))
		}
		time.Sleep(2 * time.Second)
	})
}

// TestSmallAfterBlockAtSlotEnd: a block that arrives exactly at the slot's end is too late, whichever of the two the
// runtime takes first.
func TestSmallAfterBlockAtSlotEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const slots = 64 // the select's choice is random: each slot is one draw
		w := &smallWorkload{perSlot: 2, kind: make([]int, 2*slots), pub: make([]int, 2*slots), kinds: []smallKind{{}, {}, {}}}
		g := &smallVoteGate{w: w, kind: 1, seen: make([][]chan struct{}, 1), closed: [][]atomic.Bool{make([]atomic.Bool, slots)}}
		g.open(0)
		for s := range slots {
			start := time.Now()
			end := start.Add(12 * time.Second)
			time.AfterFunc(12*time.Second, func() { close(g.seen[0][s]) })
			if at, ok := g.after(t.Context(), 2*s+1, start.Add(time.Second), end); ok {
				t.Fatalf("slot %d: left at %v with a block that arrived at the slot's end", s+1, at.Sub(start))
			}
			time.Sleep(time.Second)
		}
	})
}

// TestSmallIgnoredLine: a slot's count is what was added in it.
func TestSmallIgnoredLine(t *testing.T) {
	got := smallIgnoredLine(pubsub.ControlLimitStat{IHaveRPCs: 3, IDontWantRPCs: 1}, pubsub.ControlLimitStat{IHaveRPCs: 10, IDontWantRPCs: 1, IDontWantIDs: 4})
	if want := "limits this slot, all nodes: RPCs with an IHAVE ignored 7, with an IDONTWANT ignored 0, IDONTWANT ids past the limit of an RPC 4"; got != want {
		t.Errorf("the line is %q, want %q", got, want)
	}
}

func smallTestMessage(d []byte) *pubsub.Message {
	return &pubsub.Message{Message: &pubsubpb.Message{Data: d}}
}

// TestSmallVoteGateReport: the slot's lines, on two votes for the block and one left at the deadline without it, and
// the errors at a vote that left at another time and at a delivery before the block.
func TestSmallVoteGateReport(t *testing.T) {
	at := func(ms int64) int64 { return ms * int64(time.Millisecond) }
	fixture := func() (*smallVoteGate, *smallRecords) {
		w := &smallWorkload{perSlot: 4, votes: 3, kind: []int{0, 0, 0, 1}, pub: []int{0, 1, 2, 0}, offset: make([]time.Duration, 4), subnet: make([]int, 4),
			class: []string{"home", "home", "home"}, classes: []string{"home"},
			kinds: []smallKind{{spec: smallKindSpec{name: "votes"}, member: [][]bool{{true, true, true}}, all: true},
				{spec: smallKindSpec{name: "block", topics: 1, count: 1}, member: [][]bool{{true, true, true}}, all: true, first: 3}}}
		g := &smallVoteGate{w: w, hold: true, kind: 1, closed: [][]atomic.Bool{make([]atomic.Bool, 1)}, forBlock: make([]atomic.Bool, 4), mu: make([]sync.Mutex, 3),
			waits: [][]time.Duration{nil, {200 * time.Millisecond}, nil}}
		rec := &smallRecords{pub: make([]atomic.Int64, 4), arr: make([][]atomic.Int64, 3)}
		for i := range rec.arr {
			rec.arr[i] = make([]atomic.Int64, 4)
		}
		// Node 0 releases the block at 0 ms (1 ns, since 0 is "not yet"), node 1 has it at 1000 ms, node 2 never.
		rec.pub[3].Store(1)
		rec.arr[1][3].Store(at(1000))
		rec.pub[0].Store(1)
		rec.pub[1].Store(at(1000))
		rec.pub[2].Store(at(3000))
		g.forBlock[0].Store(true)
		g.forBlock[1].Store(true)
		rec.arr[1][0].Store(at(1000))
		rec.arr[0][1].Store(at(1100))
		rec.arr[0][2].Store(at(3100))
		rec.arr[1][2].Store(at(5100))
		return g, rec
	}
	read := func(g *smallVoteGate, rec *smallRecords) ([]string, []string) {
		l := &lineTB{TB: t}
		g.report(l, rec, nil, 0, 0, time.Unix(0, 0), 12*time.Second, 3*time.Second, 5*time.Second, 3)
		return l.lines, l.errs
	}
	g, rec := fixture()
	lines, errs := read(g, rec)
	want := []string{
		"        vote rules: 2 votes left on the block's arrival, 1 at 3s without it; at another time 0; delivered at a node before the block 0",
		"        votes held for the block [home]: 1 at 1 nodes, for p50 200ms p99 200ms max 200ms",
		"        votes from the slot's start, all home: 6 pairs; for the slot's block 2 of 4 by 5s, for an older one 1 of 2; p50 3100ms p90 censored p99 censored max censored; undelivered at the slot's end 2",
	}
	if len(errs) != 0 || !slices.Equal(lines, want) {
		t.Errorf("errors %q, lines\n%s\nwant\n%s", errs, strings.Join(lines, "\n"), strings.Join(want, "\n"))
	}
	g, rec = fixture()
	rec.pub[1].Store(at(1001))
	if _, errs := read(g, rec); len(errs) != 1 {
		t.Errorf("a vote left at another time: errors %q, want one", errs)
	}
	g, rec = fixture()
	rec.arr[2][0].Store(at(500))
	if _, errs := read(g, rec); len(errs) != 1 {
		t.Errorf("a vote delivered before the block: errors %q, want one", errs)
	}
}

// TestSmallAfterBlockReport: a payload that left when its publisher had the block, one whose publisher never had it, which is
// no error, and the errors at one that left without the block or stayed with it.
func TestSmallAfterBlockReport(t *testing.T) {
	sec := int64(time.Second)
	const wrong = "slot 1: a message of kind payload left at another time than after=block's"
	for name, c := range map[string]struct {
		block, left int64 // when the publisher had the block and when the payload left, 0 for never
		line, err   string
	}{
		"after the block":            {4 * sec, 4 * sec, "        kind payload left 4000ms after the slot's start (after=block)", ""},
		"at its own time":            {sec / 2, sec, "        kind payload left 1000ms after the slot's start (after=block)", ""},
		"never had the block":        {0, 0, "        kind payload not sent: its publisher didn't have the block by the slot's end (after=block)", ""},
		"left without the block":     {0, sec, "", wrong},
		"stayed, but had the block":  {4 * sec, 0, "", wrong},
		"just before the slot's end": {12*sec - 1, 12*sec - 1, "        kind payload left 12000ms after the slot's start (after=block)", ""},
		"at the slot's end":          {12 * sec, 0, "        kind payload not sent: its publisher didn't have the block by the slot's end (after=block)", ""},
		"left at the slot's end":     {12 * sec, 12 * sec, "", wrong},
	} {
		all := [][]bool{{true, true}}
		w := &smallWorkload{perSlot: 2, kind: []int{1, 2}, pub: []int{0, 1}, offset: []time.Duration{0, time.Second}, subnet: make([]int, 2),
			class: []string{"home", "dc"}, classes: []string{"dc", "home"}, kinds: []smallKind{{spec: smallKindSpec{name: "votes"}, member: all, all: true},
				{spec: smallKindSpec{name: "block", topics: 1, count: 1}, member: all, all: true},
				{spec: smallKindSpec{name: "payload", topics: 1, count: 1, after: true}, member: all, all: true, first: 1}}}
		g := &smallVoteGate{w: w, kind: 1, closed: [][]atomic.Bool{make([]atomic.Bool, 1), make([]atomic.Bool, 1)}, forBlock: make([]atomic.Bool, 2),
			mu: make([]sync.Mutex, 2), waits: make([][]time.Duration, 2)}
		rec := &smallRecords{pub: make([]atomic.Int64, 2), arr: [][]atomic.Int64{make([]atomic.Int64, 2), make([]atomic.Int64, 2)}, skipped: make([]atomic.Bool, 2)}
		rec.pub[0].Store(1)
		rec.arr[1][0].Store(c.block)
		rec.pub[1].Store(c.left)
		l := &lineTB{TB: t}
		g.report(l, rec, nil, 0, 0, time.Unix(0, 0), 12*time.Second, 3*time.Second, 5*time.Second, 2)
		if got := strings.Join(l.errs, "|"); got != c.err {
			t.Errorf("%s: errors %q, want %q", name, got, c.err)
		}
		if c.line != "" && !slices.Contains(l.lines, c.line) {
			t.Errorf("%s: lines %q, want %q among them", name, l.lines, c.line)
		}
		// With slots= as well, a payload that wasn't sent is missing only when its publisher had the block before the
		// slot's end. One that left at a wrong time is the error above.
		w.kinds[2].spec.slots, w.size = map[int]bool{1: true}, make([]int, 2)
		l = &lineTB{TB: t}
		smallSlotsReport(l, w, rec, g, 0, 0, 2, time.Unix(12, 0))
		if got, want := len(l.errs) != 0, c.left == 0 && c.block != 0 && c.block < 12*sec; got != want {
			t.Errorf("%s: slots= reports %q, want an error: %t", name, l.errs, want)
		}
		own := []*smallTracer{{rxKind: make([]atomic.Int64, 3)}, {rxKind: make([]atomic.Int64, 3)}}
		l = &lineTB{TB: t}
		smallNodeLines(l, w, rec, own, nil, 0, time.Unix(0, 0), make([]uint64, 2), make([]uint64, 2))
		const row = "        nodes [all dc] payload, not released, ms after the slot's start (p its publisher, x never): x"
		if got := slices.Contains(l.lines, row); got != (c.left == 0) {
			t.Errorf("%s: the row %q is there: %t, lines %q", name, row, got, l.lines)
		}
	}
}

// TestSmallNodeLines: one figure a node in the nodes' order, and the block's row only when it was sent.
func TestSmallNodeLines(t *testing.T) {
	all := [][]bool{{true, true, true}}
	w := &smallWorkload{perSlot: 2, pub: []int{0, 1}, class: []string{"dc", "home", "home"}, classes: []string{"dc", "home"},
		kinds: []smallKind{{spec: smallKindSpec{name: "votes", topics: 1, count: 1}, member: all, all: true},
			{spec: smallKindSpec{name: "block", topics: 1, count: 1}, member: all, all: true, first: 1}}}
	rec := &smallRecords{pub: make([]atomic.Int64, 2), arr: make([][]atomic.Int64, 3)}
	own := make([]*smallTracer, 3)
	for i := range own {
		rec.arr[i] = make([]atomic.Int64, 2)
		own[i] = &smallTracer{rxKind: make([]atomic.Int64, 2)}
		own[i].rxKind[1].Store(int64(10 * i))
	}
	read := func() []string {
		l := &lineTB{TB: t}
		smallNodeLines(l, w, rec, own, nil, 0, time.Unix(0, 0), []uint64{1, 1, 1}, []uint64{5, 6, 7})
		return l.lines
	}
	missed := []string{
		"        nodes [all dc] link bytes: 4",
		"        nodes [all dc] votes bytes received, mean of 1: 0",
		"        nodes [all dc] block bytes received, mean of 1: 0",
		"        nodes [all home] link bytes: 5 6",
		"        nodes [all home] votes bytes received, mean of 2: 0",
		"        nodes [all home] block bytes received, mean of 2: 15",
	}
	if got := read(); !slices.Equal(got, missed) {
		t.Errorf("without a block:\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(missed, "\n"))
	}
	rec.pub[1].Store(int64(7 * time.Millisecond))
	rec.arr[0][1].Store(int64(90 * time.Millisecond))
	const row = "block, released at 7 ms, ms after the slot's start (p its publisher, x never):"
	want := slices.Insert(slices.Clone(missed), 3, "        nodes [all dc] "+row+" 90")
	want = append(want, "        nodes [all home] "+row+" p x")
	if got := read(); !slices.Equal(got, want) {
		t.Errorf("with a block:\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// TestSmallVoteRulesRefused: the vote rules refuse a cell whose block is no single whole message to every node, a
// spread, votes on seacast-go, a deadline drop, and a hold without a validator.
func TestSmallVoteRulesRefused(t *testing.T) {
	kinds := func(change func(*smallKind)) []smallKind {
		b := smallKind{spec: smallKindSpec{name: "block", topics: 1, count: 1}, all: true}
		change(&b)
		return []smallKind{{spec: smallKindSpec{name: "votes"}, all: true}, b}
	}
	same := func(*smallKind) {}
	for name, c := range map[string]struct {
		rules, expire string
		kinds         []smallKind
		cfg           smallConfig
		ok            bool
	}{
		"arrival":               {"arrival", "", kinds(same), smallConfig{}, true},
		"hold with a validator": {"arrival,hold", "", kinds(same), smallConfig{verify: 1}, true},
		"hold without one":      {"arrival,hold", "", kinds(same), smallConfig{}, false},
		"another rule":          {"hold", "", kinds(same), smallConfig{verify: 1}, false},
		"no block":              {"arrival", "", kinds(same)[:1], smallConfig{}, false},
		"two blocks a slot":     {"arrival", "", kinds(func(b *smallKind) { b.spec.count = 2 }), smallConfig{}, false},
		"a block for some":      {"arrival", "", kinds(func(b *smallKind) { b.all = false }), smallConfig{}, false},
		"a block in chunks":     {"arrival", "", kinds(func(b *smallKind) { b.sg = true }), smallConfig{}, false},
		"a spread":              {"arrival", "", kinds(same), smallConfig{spread: 1}, false},
		"a deadline drop":       {"arrival", "votes:12000", kinds(same), smallConfig{}, false},
		"votes on seacast-go":   {"arrival", "", append([]smallKind{{sg: true}}, kinds(same)[1]), smallConfig{}, false},
	} {
		t.Setenv("SMSG_VOTE_RULES", c.rules)
		t.Setenv("SMSG_EXPIRE", c.expire)
		if ok := !stopsCell(func(tb cell.TB) { newSmallVoteGate(tb, &smallWorkload{kinds: c.kinds}, c.cfg, 1) }); ok != c.ok {
			t.Errorf("%s: accepted %t, want %t", name, ok, c.ok)
		}
	}
}

// stopTB is a cell.TB whose Fatal and Fatalf stop the function under stopsCell.
type stopTB struct{ cell.TB }

type stopped struct{}

func (stopTB) Helper()               {}
func (stopTB) Logf(string, ...any)   {}
func (stopTB) Fatal(...any)          { panic(stopped{}) }
func (stopTB) Fatalf(string, ...any) { panic(stopped{}) }

// stopsCell says whether f stops its cell.
func stopsCell(f func(cell.TB)) (stops bool) {
	defer func() {
		if r := recover(); r != nil {
			if _, stops = r.(stopped); !stops {
				panic(r)
			}
		}
	}()
	f(stopTB{})
	return false
}
