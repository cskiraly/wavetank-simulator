// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

// These tests check cutoff.go: the cut-off nodes, the slots' start on the heartbeats' grid, and the nodes' heartbeats.

import (
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/libp2p/go-libp2p/core/peer"
)

func TestSmallStartGrid(t *testing.T) {
	hb := gossipsub.MeshParams().HeartbeatInterval
	at := time.Unix(0, 1000*int64(hb))
	if got := smallStartGridWait(t, at.Add(time.Millisecond)); got != 0 {
		t.Fatalf("waits %v without the setting, want 0", got)
	}
	t.Setenv("SMSG_START_GRID", "1")
	for _, late := range []time.Duration{0, time.Nanosecond, 100 * time.Millisecond, hb - time.Nanosecond, hb} {
		now := at.Add(late)
		wait := smallStartGridWait(t, now)
		if wait < 0 || wait >= hb || now.Add(wait).UnixNano()%int64(hb) != 0 {
			t.Errorf("%v past the grid: waits %v", late, wait)
		}
	}
}

// TestSmallBeats: a node's next heartbeat is its start plus its phase, modulo the interval, before and after it, and
// unknown in lockstep.
func TestSmallBeats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newSmallBeats(3)
		b.note(2, 7)
		phase := network.HeartbeatPhase(2, 7, b.every)
		for late, want := range map[time.Duration]time.Duration{0: phase, phase: 0, phase + time.Millisecond: b.every - time.Millisecond, 5*b.every + phase - 1e7: 1e7} {
			if got := b.next(2, time.Now().Add(late)); got != smallMs(want) {
				t.Errorf("%v after the start: %s, want %s", late, got, smallMs(want))
			}
		}
	})
	t.Setenv("SEGMENT_HEARTBEAT_PHASE", "lockstep")
	b := newSmallBeats(3)
	b.note(2, 7)
	if got := b.next(2, time.Now()); got != "unknown" {
		t.Errorf("in lockstep: %s, want unknown", got)
	}
}

// TestSmallSwitches: a knob that is 1 or unset refuses any other value.
func TestSmallSwitches(t *testing.T) {
	for _, name := range []string{"SMSG_START_GRID", "SMSG_NODE_LINES", "SMSG_PROPOSER_OWN"} {
		for v, ok := range map[string]bool{"": true, "1": true, "0": false, "yes": false} {
			t.Setenv(name, v)
			if got := !stopsCell(func(tb cell.TB) { smallSwitch(tb, name) }); got != ok {
				t.Errorf("%s=%q: accepted %t, want %t", name, v, got, ok)
			}
		}
	}
}

func TestSmallCutOff(t *testing.T) {
	class := make([]string, 0, 800)
	for range 100 {
		class = append(class, "a")
	}
	for range 695 {
		class = append(class, "b")
	}
	class = append(class, "c", "c", "c")
	count := func(is []bool) map[string]int {
		n := map[string]int{}
		for i, x := range is {
			if x {
				n[class[i]]++
			}
		}
		return n
	}
	one := smallCutOff(class, []string{"a", "b", "c", "none"}, 10, 1024)
	if n := count(one); n["a"] != 10 || n["b"] != 70 || n["c"] != 1 {
		t.Fatalf("cut off %v, want 10, 70 and 1", n)
	}
	same, differ := smallCutOff(class, []string{"a", "b", "c", "none"}, 10, 1024), 0
	other := smallCutOff(class, []string{"a", "b", "c", "none"}, 10, 2048)
	for i := range one {
		if one[i] != same[i] {
			t.Fatal("a seed must cut off the same nodes every time")
		}
		if one[i] != other[i] {
			differ++
		}
	}
	if differ == 0 {
		t.Fatal("another seed must cut off other nodes")
	}
}

// TestSmallCutReport: a vote of node 0 to one cut-off node and two others, one of them late, on the lines of each
// group and of a kind's others together.
func TestSmallCutReport(t *testing.T) {
	all := [][]bool{{true, true, true, true}}
	w := smallWorkload{perSlot: 2, votes: 1, kind: []int{0, 1}, subnet: []int{0, 0}, pub: []int{0, 0}, class: []string{"dc", "home", "home", "home"},
		classes: []string{"dc", "home"}, kinds: []smallKind{{spec: smallKindSpec{name: "votes", topics: 1, count: 1}, member: all, all: true},
			{spec: smallKindSpec{name: "block", topics: 1, count: 1, cutoff: 3 * time.Second}, member: all, all: true, first: 1}}}
	rec := &smallRecords{pub: make([]atomic.Int64, 2), skipped: make([]atomic.Bool, 2), arr: make([][]atomic.Int64, 4)}
	for i := range rec.arr {
		rec.arr[i] = make([]atomic.Int64, 2)
	}
	at := func(ms int64) int64 { return ms * int64(time.Millisecond) }
	for k := range 2 {
		rec.pub[k].Store(at(1000))
		rec.arr[2][k].Store(at(1100))
		rec.arr[3][k].Store(at(4000))
	}
	c := &smallCut{is: []bool{false, true, false, false}}
	c.ids.Store(&map[peer.ID]bool{"a": true})
	c.withheld.Store(8)
	read := func() ([]string, []string) {
		l := &lineTB{TB: t}
		c.report(l, w, rec, 0, time.Unix(0, 0), 5*time.Second, 4)
		return l.lines, l.errs
	}
	const cens = ": 1 pairs; from release p50 censored p90 censored p99 censored max censored; by the cutoff 0/1 (0.0000); undelivered at the slot's end 1"
	want := []string{
		"        cut-off nodes: pushes withheld (cell so far) 8",
		"        cut-off home, votes" + cens,
		"        cut-off home, kind block" + cens,
		"        other home, votes: 2 pairs; from release p50 100ms p90 3000ms p99 3000ms max 3000ms; by the cutoff 2/2 (1.0000); undelivered at the slot's end 0",
		"        other home, kind block: 2 pairs; from release p50 100ms p90 3000ms p99 3000ms max 3000ms; by the cutoff 1/2 (0.5000); undelivered at the slot's end 0",
		"        other nodes, kind block: 2 pairs; from release p50 100ms p90 3000ms p99 3000ms max 3000ms; by the cutoff 1/2 (0.5000); undelivered at the slot's end 0",
	}
	if lines, errs := read(); len(errs) != 0 || !slices.Equal(lines, want) {
		t.Errorf("errors %q, lines\n%s\nwant\n%s", errs, strings.Join(lines, "\n"), strings.Join(want, "\n"))
	}
	c.ids.Store(&map[peer.ID]bool{})
	if _, errs := read(); len(errs) != 1 {
		t.Errorf("a cut-off node's ID missing: errors %q, want one", errs)
	}
}

// TestSmallNodesPct: a share of the nodes is 1 to 50 percent, in a cell with every kind on gossipsub.
func TestSmallNodesPct(t *testing.T) {
	const knob = "SMSG_CUTOFF_PCT"
	read := func(v string, sg bool) (pct int, ok bool) {
		t.Setenv(knob, v)
		w := &smallWorkload{kinds: []smallKind{{}, {sg: sg}}}
		return pct, !stopsCell(func(tb cell.TB) { pct = smallNodesPct(tb, w, knob) })
	}
	for v, want := range map[string]int{"": 0, "1": 1, "10": 10, "50": 50} {
		if pct, ok := read(v, false); !ok || pct != want {
			t.Errorf("%q: %d, accepted %t; want %d", v, pct, ok, want)
		}
	}
	for _, v := range []string{"0", "51", "-1", "x", "1.5"} {
		if _, ok := read(v, false); ok {
			t.Errorf("%q is accepted", v)
		}
	}
	if _, ok := read("10", true); ok {
		t.Error("a cell with a kind on seacast-go is accepted")
	}
}
