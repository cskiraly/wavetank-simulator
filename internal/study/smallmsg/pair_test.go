// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

// These tests check pair.go's digests and SMSG_BG's slots= field.

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
	"github.com/marcopolo/simnet"
)

// pairFixture is a small workload whose publishers, releases, topics and member rows all differ, so that a swap of two
// fields or two rows shows in the digests; its kind has a release, a cutoff, a publishers' rule and a slots= mask, for
// the schedule's digest.
func pairFixture() *smallWorkload {
	return &smallWorkload{
		class:  []string{"pools", "vps", "home"},
		pub:    []int{2, 0, 1},
		offset: []time.Duration{5, 7, 11},
		subnet: []int{0, 1, 0},
		kind:   []int{0, 0, 1},
		kinds: []smallKind{{spec: smallKindSpec{name: "votes", topics: 2, count: 3, bytes: 10, at: 3 * time.Second,
			cutoff: 5 * time.Second, pubs: "uniform", slots: map[int]bool{4: true, 2: true}},
			member: [][]bool{{true, false, true}, {false, true, true}}}},
	}
}

// pairEdges has two edges of one A in reverse B order, so that the sort's second key shows.
var pairEdges = []network.Edge{{A: 0, B: 2}, {A: 0, B: 1}, {A: 1, B: 2}}

// pairNet stands for a network's part. smallPairDigests hashes the list as given and never parses it, so any integers
// serve; these follow 1fff254's order (a 12 s slot, 4 slots, 25 ms, then two link blocks), not smallPairNet's since
// 0fb5df7 (the link blocks before the latency). TestSmallPairNet checks smallPairNet's own order.
var pairNet = []int64{12e9, 4, 25e6, 1, 1e9, 2e9, 2, 50e6, 25e6}

func TestSmallPairDigests(t *testing.T) {
	w := pairFixture()
	all := func(es []network.Edge, w *smallWorkload, net []int64) string {
		g, c, d, sc, nw := smallPairDigests(es, w, net)
		return strings.Join([]string{g, c, d, sc, nw}, " ")
	}
	one := all(pairEdges, w, pairNet)
	// The edges' order does not matter, and the cut of a message is not hashed.
	if two := all([]network.Edge{{A: 1, B: 2}, {A: 0, B: 1}, {A: 0, B: 2}}, w, pairNet); two != one {
		t.Fatalf("the digests depend on the edges' order: %s against %s", one, two)
	}
	w.msgs = [][][]byte{{{1}}, {{2}, {3}}, {{4}}}
	if two := all(pairEdges, w, pairNet); two != one {
		t.Fatalf("the digests depend on the messages' cut: %s against %s", one, two)
	}
	g1, c1, d1, s1, n1 := smallPairDigests(pairEdges, w, pairNet)
	// A different publisher, release, topic, member row, size or kind changes the draws' digest.
	for name, change := range map[string]func(*smallWorkload){
		"a different publisher":           func(w *smallWorkload) { w.pub[2] = 0 },
		"publishers and releases swapped": func(w *smallWorkload) { w.pub, w.offset = []int{5, 7, 11}, []time.Duration{2, 0, 1} },
		"a different topic":               func(w *smallWorkload) { w.subnet[1] = 0 },
		"a different member":              func(w *smallWorkload) { w.kinds[0].member[0][1] = true },
		"the member rows swapped":         func(w *smallWorkload) { m := w.kinds[0].member; m[0], m[1] = m[1], m[0] },
		"a different kind size":           func(w *smallWorkload) { w.kinds[0].spec.bytes = 11 },
		"a slot's own size":               func(w *smallWorkload) { w.kinds[0].spec.slotBytes = map[int]int{2: 11} },
		"topics and count swapped":        func(w *smallWorkload) { k := &w.kinds[0].spec; k.topics, k.count = k.count, k.topics },
		"a message of another kind":       func(w *smallWorkload) { w.kind[2] = 0 },
	} {
		x := pairFixture()
		change(x)
		if _, _, d, sc, _ := smallPairDigests(pairEdges, x, pairNet); d == d1 || sc != s1 {
			t.Errorf("%s: draws %s (was %s), schedule %s (was %s); want the draws' changed and the schedule's not", name, d, d1, sc, s1)
		}
	}
	// A different slots= mask, release, cutoff or publishers' rule changes the schedule's digest and leaves the draws'.
	for name, change := range map[string]func(*smallKindSpec){
		"a slots= mask of one slot fewer": func(k *smallKindSpec) { delete(k.slots, 4) },
		"another slots= mask":             func(k *smallKindSpec) { k.slots = map[int]bool{3: true, 4: true} },
		"no slots= mask":                  func(k *smallKindSpec) { k.slots = nil },
		"a release":                       func(k *smallKindSpec) { k.at = time.Second },
		"a cutoff":                        func(k *smallKindSpec) { k.cutoff = 6 * time.Second },
		"release and cutoff swapped":      func(k *smallKindSpec) { k.at, k.cutoff = k.cutoff, k.at },
		"a publishers' rule":              func(k *smallKindSpec) { k.pubs = "tier:pools" },
		"after=block":                     func(k *smallKindSpec) { k.after = true },
	} {
		x := pairFixture()
		change(&x.kinds[0].spec)
		if _, _, d, sc, _ := smallPairDigests(pairEdges, x, pairNet); sc == s1 || d != d1 {
			t.Errorf("%s: schedule %s (was %s), draws %s (was %s); want the schedule's changed and the draws' not", name, sc, s1, d, d1)
		}
	}
	ruled := pairFixture()
	ruled.voteRules = "arrival"
	if _, _, d, sc, _ := smallPairDigests(pairEdges, ruled, pairNet); sc == s1 || d != d1 {
		t.Errorf("vote rules: schedule %s (was %s), draws %s (was %s); want the schedule's changed and the draws' not", sc, s1, d, d1)
	}
	// Each value of the network's part, and the blocks' order, changes the network's digest.
	for i := range pairNet {
		m := slices.Clone(pairNet)
		m[i]++
		if _, _, _, _, nw := smallPairDigests(pairEdges, w, m); nw == n1 {
			t.Errorf("network value %d left the network's digest unchanged", i)
		}
	}
	swapped := append(slices.Clone(pairNet[:3]), append(slices.Clone(pairNet[6:]), pairNet[3:6]...)...)
	if _, _, _, _, nw := smallPairDigests(pairEdges, w, swapped); nw == n1 {
		t.Error("the link blocks swapped left the network's digest unchanged")
	}
	if g, _, _, _, _ := smallPairDigests([]network.Edge{{A: 0, B: 2}, {A: 0, B: 1}, {A: 0, B: 3}}, w, pairNet); g == g1 {
		t.Error("a different edge left the graph's digest unchanged")
	}
	x := pairFixture()
	x.class[1] = "home"
	if _, c, _, _, _ := smallPairDigests(pairEdges, x, pairNet); c == c1 {
		t.Error("a different class left the tiers' digest unchanged")
	}
}

// TestSmallPairNet: the network's part lists the slot, the slots and each link block, then the static latency, or
// under the geography every ordered pair's delay, then SEGMENT_TIER_DELAY's bytes.
func TestSmallPairNet(t *testing.T) {
	cfg := smallConfig{slot: 12 * time.Second, slots: 4}
	links := []simlibp2p.NodeLinkSettingsAndCount{{Count: 3, LinkSettings: simnet.NodeBiDiLinkSettings{
		Uplink: simnet.LinkSettings{BitsPerSecond: 50e6}, Downlink: simnet.LinkSettings{BitsPerSecond: 25e6}}}}
	t.Setenv("SEGMENT_LATENCY_MODEL", "")
	t.Setenv("SEGMENT_TIER_DELAY", "")
	if got, want := smallPairNet(t, cfg, 3, 25*time.Millisecond, links), []int64{12e9, 4, 3, 50e6, 25e6, 0, 25e6}; !slices.Equal(got, want) {
		t.Errorf("static: %v, want %v", got, want)
	}
	t.Setenv("SEGMENT_TIER_DELAY", "h:4")
	if got := smallPairNet(t, cfg, 3, 25*time.Millisecond, links); !slices.Equal(got[7:], []int64{'h', ':', '4'}) {
		t.Errorf("tier delay: %v, want the spec's bytes after the latency", got)
	}
	t.Setenv("SEGMENT_TIER_DELAY", "")
	t.Setenv("SEGMENT_LATENCY_MODEL", "geo")
	got := smallPairNet(t, cfg, 3, 25*time.Millisecond, links)
	_, _, pair := network.GeoLatencyPair(t, cell.MeshGraphSeed(t), 3)
	want := []int64{12e9, 4, 3, 50e6, 25e6, 1}
	for i := range 3 {
		for j := range 3 {
			if i != j {
				want = append(want, int64(pair(i, j)))
			}
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("geo: %v, want %v", got, want)
	}
}

// TestSmallPairDigestsKnown pins the digests of pairFixture over pairEdges and pairNet, so that a change of the hashing
// shows here: the small-messages harness's smallPairDigests (Prysm 84a916899e, smallpair_test.go) hashes the same
// way, and a Wavetank cell's line is compared with a harness cell's.
func TestSmallPairDigestsKnown(t *testing.T) {
	g, c, d, sc, nw := smallPairDigests(pairEdges, pairFixture(), pairNet)
	if got, want := strings.Join([]string{g, c, d, sc, nw}, " "), wantPairKnown; got != want {
		t.Fatalf("digests %s, want %s", got, want)
	}
}

// wantPairKnown is TestSmallPairDigestsKnown's answer, computed independently of pair.go with Python's hashlib from
// the hashing rule in smallPairDigests's comment (each integer as 8 big-endian bytes, the edges sorted by A then B,
// each name followed by a zero byte in the tiers' and the schedule's digests, each member as one byte, row by row, the
// slots= mask as its length and then its slots in order).
const wantPairKnown = "c21af466c90a1457 b901a52e76e44818 9bde8b097224203c fc40839026e884ed 44f52a5c096ec111"

// TestSmallBGSlots: slots= names the slots a background kind is sent in; without it, every slot.
func TestSmallBGSlots(t *testing.T) {
	t.Setenv("SMSG_BG", "block topics=1 count=1 bytes=100 at=0 cutoff=3000 pubs=proposer:pools members=all slots=2,4;"+
		"ptc topics=1 count=32 bytes=10 at=9000 cutoff=12000 pubs=uniform members=all")
	bg := smallBGFromEnv(t, 12*time.Second)
	if len(bg) != 2 {
		t.Fatalf("%d kinds, want 2", len(bg))
	}
	if got := bg[0].slots; len(got) != 2 || !got[2] || !got[4] || got[1] || got[3] {
		t.Errorf("block's slots %v, want 2 and 4", got)
	}
	if bg[1].slots != nil {
		t.Errorf("ptc's slots %v, want nil (every slot)", bg[1].slots)
	}
}

// slotsTB stops at the first Fatalf, as a test's does, by panicking out of the call; it records the message.
type slotsTB struct{ failed string }

type slotsStop struct{}

func (f *slotsTB) Helper()                        {}
func (f *slotsTB) Logf(string, ...any)            {}
func (f *slotsTB) Errorf(format string, a ...any) { f.failed = fmt.Sprintf(format, a...) }
func (f *slotsTB) Fatal(a ...any)                 { f.failed = fmt.Sprint(a...); panic(slotsStop{}) }
func (f *slotsTB) Fatalf(format string, a ...any) {
	f.failed = fmt.Sprintf(format, a...)
	panic(slotsStop{})
}
func (f *slotsTB) Cleanup(func()) {}

// slotsRefusal runs f with a slotsTB and returns the refusal it stopped at, "" if none.
func slotsRefusal(f func(cell.TB)) (failed string) {
	tb := &slotsTB{}
	defer func() {
		if r := recover(); r != nil {
			if _, ok := r.(slotsStop); !ok {
				panic(r)
			}
		}
		failed = tb.failed
	}()
	f(tb)
	return ""
}

// TestSmallBGSlotsRefused: a slot number that is malformed, below 1 or named twice is refused when SMSG_BG is read,
// and one beyond SMSG_SLOTS when the cell's slots are known. An empty slots= is refused by the field parser, which
// wants key=value, before the slots parser sees it.
func TestSmallBGSlotsRefused(t *testing.T) {
	for _, v := range []string{"0", "x", "2,2", "1,", "", "-1"} {
		t.Setenv("SMSG_BG", "block topics=1 count=1 bytes=100 at=0 cutoff=3000 pubs=proposer:pools members=all slots="+v)
		want := "bad slots="
		if v == "" {
			want = `bad SMSG_BG field "slots="`
		}
		if got := slotsRefusal(func(tb cell.TB) { smallBGFromEnv(tb, 12*time.Second) }); !strings.Contains(got, want) {
			t.Errorf("slots=%q: refusal %q, want %s", v, got, want)
		}
	}
	bg := []smallKindSpec{{name: "block", slots: map[int]bool{5: true}}}
	if got := slotsRefusal(func(tb cell.TB) { smallBGSlotsCheck(tb, bg, 4) }); !strings.Contains(got, "names slot 5, but the cell has 4") {
		t.Errorf("slots=5 in a 4-slot cell: refusal %q", got)
	}
	if got := slotsRefusal(func(tb cell.TB) { smallBGSlotsCheck(tb, bg, 5) }); got != "" {
		t.Errorf("slots=5 in a 5-slot cell refused: %q", got)
	}
}
