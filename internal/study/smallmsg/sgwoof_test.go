// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

// These tests check sgwoof.go's code; the helpers here serve only them.

import (
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/wire"
	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/arm/seacastgo"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/libp2p/go-libp2p/core/peer"
)

// smallSGWoofCounters is the node counters woofCounts reads by name.
var smallSGWoofCounters = []string{"OneAskHeld", "OneAskFreed", "Retry", "RetryDeferred", "PromiseBroken", "LastResort",
	"SentOnce", "SourcePlan", "Cancelled", "ExpiredDiscard", "Unpushed", "PushPhaseOver", "StartDeferred", "StartEnded"}

// TestSmallSGWoofCounters: every counter woofCounts reads is one seacast-go counts, so that a cell's slot line doesn't
// stop at its end on a name.
func TestSmallSGWoofCounters(t *testing.T) {
	idx := seacastgo.CounterIndex()
	for _, name := range smallSGWoofCounters {
		if _, ok := idx[name]; !ok {
			t.Errorf("seacast-go counts no %q", name)
		}
	}
	src, err := os.ReadFile("sgwoof.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range regexp.MustCompile(`\btotal\("([A-Za-z]+)"\)`).FindAllStringSubmatch(string(src), -1) {
		if !slices.Contains(smallSGWoofCounters, m[1]) {
			t.Errorf("woofCounts reads %q, which smallSGWoofCounters doesn't list", m[1])
		}
	}
}

// TestSmallSGWoofCheck: SMSG_SG_WOOF unset is off and 1 is on with the aggregates alone; any other value, any other
// kinds, and each refused knob are refused; the variables that runs of the arm also set for the routers are not.
func TestSmallSGWoofCheck(t *testing.T) {
	agg := map[string]bool{"aggregates": true}
	env := func(kv ...string) func(string) string {
		m := map[string]string{}
		for i := 0; i+1 < len(kv); i += 2 {
			m[kv[i]] = kv[i+1]
		}
		return func(k string) string { return m[k] }
	}
	for _, c := range []struct {
		name   string
		getenv func(string) string
		kinds  map[string]bool
		on     bool
		refuse bool
	}{
		{"unset", env(), agg, false, false},
		{"unset, other kinds", env(), map[string]bool{"payload": true}, false, false},
		{"1, the aggregates alone", env("SMSG_SG_WOOF", "1"), agg, true, false},
		{"1, the routers' variables", env("SMSG_SG_WOOF", "1", "SEGMENT_IWANT_DISCIPLINE_MS", "200",
			"SEGMENT_IHAVE_PARK_PROMISE_MS", "400", "SEGMENT_IHAVE_PARK_TTL_MS", "30000", "SEGMENT_MAX_IHAVE_MESSAGES",
			"16830"), agg, true, false},
		{"2", env("SMSG_SG_WOOF", "2"), agg, false, true},
		{"1, with the payload", env("SMSG_SG_WOOF", "1"), map[string]bool{"aggregates": true, "payload": true}, false, true},
		{"1, the payload alone", env("SMSG_SG_WOOF", "1"), map[string]bool{"payload": true}, false, true},
	} {
		on, err := smallSGWoofCheck(c.getenv, c.kinds, "x")
		if on != c.on || (err != nil) != c.refuse {
			t.Errorf("%s: on %v, error %v; want on %v, refused %v", c.name, on, err, c.on, c.refuse)
		}
	}
	// The knobs named here, not read from smallSGWoofRefused, so that a knob dropped from it fails.
	for _, k := range []string{"SEGMENT_SG_ASK_CAP_H", "SEGMENT_SG_CANCEL_CLAIMED", "SEGMENT_SG_NO_REPAIR_PUSH",
		"SEGMENT_SG_OFFER_GROUPS", "SEGMENT_SG_ONE_ASK", "SEGMENT_SG_REPAIR_PUSH", "SEGMENT_SG_SOURCE_POOL_LINKS", "SEGMENT_SG_SOURCE_OWES_REFUSED",
		"SEGMENT_SG_SOURCE_R", "SEGMENT_SG_SRC_OFFERS_PUBLISH", "SEGMENT_SG_WINDOW_REF_MBPS", "SMSG_SG_FANIN",
		"SMSG_SG_STRIPE_MBPS", "SEGMENT_SG_ROOM_RTT_MS"} {
		if on, err := smallSGWoofCheck(env("SMSG_SG_WOOF", "1", k, "1"), agg, "aggregates"); on || err == nil {
			t.Errorf("with %s: on %v, error %v; want refused", k, on, err)
		}
	}
}

// TestSmallSGWoofRefusesEverySGKnob: every SEGMENT_SG_ knob the package's sources name in a string literal of its own
// is one smallSGWoofRefused refuses, so that a knob added to seacast-go's settings is refused by the WOOF arm, or the
// test fails until it is decided. It sees quoted names only: a name the code builds, such as "SEGMENT_SG_" + x, goes
// unseen.
func TestSmallSGWoofRefusesEverySGKnob(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil || len(files) == 0 {
		t.Fatalf("the package's sources: %v, %v", files, err)
	}
	knob := regexp.MustCompile(`"(SEGMENT_SG_[A-Z0-9_]+)"`)
	seen := 0
	for _, f := range files {
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range knob.FindAllStringSubmatch(string(src), -1) {
			seen++
			if !slices.Contains(smallSGWoofRefused, m[1]) {
				t.Errorf("%s names %s, which smallSGWoofRefused doesn't refuse", f, m[1])
			}
		}
	}
	if seen == 0 {
		t.Fatal("no SEGMENT_SG_ knob found in the package's sources")
	}
}

// TestSmallSGWoofConfig: the WOOF arm's node and writer settings over the Waggle arm's, from a base where each differs,
// and the ask window at pq-silver's chunk ceiling: 500 ms + 16 us x 16,384 B (2^20 / 64) = 762.144 ms. The settings
// WOOF leaves alone stay the Waggle arm's.
func TestSmallSGWoofConfig(t *testing.T) {
	if smallSGWoofChunkCeiling != 16384 {
		t.Errorf("the chunk ceiling is %d B, want 16,384 (2^20 / 64)", smallSGWoofChunkCeiling)
	}
	window := smallSGWoofWindow(smallSGWoofChunkCeiling)
	if want := 762144 * time.Microsecond; window != want || newSmallSGWoofDiag(1, 1).window != want {
		t.Errorf("the ask window at the chunk ceiling is %v, the diag's %v, want %v", window, newSmallSGWoofDiag(1, 1).window, want)
	}
	base := seacast.Config{RNode: 8, SourceR: 8, Paced: false, Stripe: true, AskCap: true, AskCapH: 4, Window: 200 * time.Millisecond,
		Promise: 150 * time.Millisecond, ParkTTL: 30 * time.Second, Retransmissions: 3, ServeLimit: 5, IHaveLimits: true,
		AskOnOffer: true, Retry: true, LastResort: true, Gossip: true}
	nc := seacastgo.WaggleNodeConfig(base, gossipsub.MeshParams())
	wc := seacast.WriterConfig{Cancel: true, Pick: seacast.PickRarest, Project: true, FanIn: 3}
	smallSGWoofConfig(&nc, &wc, window, smallSGWoofTimes{})
	r3, has3 := nc.RNodes[smallSGTypeAggregate]
	for _, c := range []struct {
		name      string
		got, want any
	}{
		{"Relations", nc.Relations, false},
		{"the aggregates' type in RNodes", has3, true},
		{"R_NODE of the aggregates", r3, 0},
		{"RNodes' types", len(nc.RNodes), 1},
		{"SourceR", nc.SourceR, 2},
		{"Paced", nc.Paced, true},
		{"SourceOffersPublish", nc.SourceOffersPublish, true},
		{"Stripe", nc.Stripe, false},
		{"OneAskPerPeer", nc.OneAskPerPeer, true},
		{"AskCap", nc.AskCap, false},
		{"AskCapH", nc.AskCapH, 0},
		{"AskOrder", nc.AskOrder, seacast.AskRarest},
		{"PushTieBreak", nc.PushTieBreak, seacast.TieHash},
		{"Window", nc.Window, window},
		{"Promise", nc.Promise, window},
		{"ParkTTL", nc.ParkTTL, time.Duration(0)},
		{"Retransmissions", nc.Retransmissions, 1},
		{"ServeLimit", nc.ServeLimit, 0},
		{"IHaveLimits", nc.IHaveLimits, false},
		{"the writer's SendOnce", wc.SendOnce, true},
		{"PushPhase", nc.PushPhase, time.Duration(0)},
		{"StartDelay", nc.StartDelay, time.Duration(0)},
		// The Waggle arm's, kept.
		{"RNode", nc.RNode, 8},
		{"AskOnOffer", nc.AskOnOffer, true},
		{"Retry", nc.Retry, true},
		{"LastResort", nc.LastResort, true},
		{"Gossip", nc.Gossip, true},
		{"JoinPush", nc.JoinPush, false},
		{"the writer's Cancel", wc.Cancel, true},
		{"the writer's Pick", wc.Pick, seacast.PickRarest},
		{"the writer's Project", wc.Project, true},
		{"the writer's FanIn", wc.FanIn, 3},
	} {
		if c.got != c.want {
			t.Errorf("%s is %v, want %v", c.name, c.got, c.want)
		}
	}

	// Network 2's timings: with a push phase the aggregates' R_NODE is 2 (PUSH_PEERS) and the phase PushPhase, and the
	// delay is StartDelay; a delay alone leaves R_NODE 0. Everything else is network 3's, as above.
	for _, c := range []struct {
		times  smallSGWoofTimes
		rNode3 int
	}{{smallSGWoofTimes{250 * time.Millisecond, 100 * time.Millisecond}, 2}, {smallSGWoofTimes{0, 100 * time.Millisecond}, 0},
		{smallSGWoofTimes{250 * time.Millisecond, 0}, 2}} {
		nc2, wc2 := seacastgo.WaggleNodeConfig(base, gossipsub.MeshParams()), seacast.WriterConfig{Cancel: true, Pick: seacast.PickRarest, Project: true, FanIn: 3}
		smallSGWoofConfig(&nc2, &wc2, window, c.times)
		if r := nc2.RNodes[smallSGTypeAggregate]; r != c.rNode3 || len(nc2.RNodes) != 1 || nc2.PushPhase != c.times.push ||
			nc2.StartDelay != c.times.delay {
			t.Errorf("timings %+v: R_NODE %d of %d types, PushPhase %v, StartDelay %v; want %d of 1, %v, %v", c.times, r,
				len(nc2.RNodes), nc2.PushPhase, nc2.StartDelay, c.rNode3, c.times.push, c.times.delay)
		}
		nc2.RNodes, nc2.PushPhase, nc2.StartDelay = nc.RNodes, 0, 0
		if !reflect.DeepEqual(nc2, nc) || !reflect.DeepEqual(wc2, wc) {
			t.Errorf("timings %+v: another setting differs from network 3's", c.times)
		}
	}
}

// TestSmallSGWoofTimings: the timings unset are zero; each is a whole number of milliseconds >= 0; any other value is
// refused, and either set without SMSG_SG_WOOF.
func TestSmallSGWoofTimings(t *testing.T) {
	const push, delay = "SMSG_SG_WOOF_PUSH_PHASE_MS", "SMSG_SG_WOOF_REQUEST_DELAY_MS"
	for _, c := range []struct {
		name   string
		env    map[string]string
		woof   bool
		want   smallSGWoofTimes
		refuse string
	}{
		{"unset", nil, true, smallSGWoofTimes{}, ""},
		{"unset, no WOOF", nil, false, smallSGWoofTimes{}, ""},
		{"both", map[string]string{push: "250", delay: "100"}, true, smallSGWoofTimes{250 * time.Millisecond, 100 * time.Millisecond}, ""},
		{"zeros", map[string]string{push: "0", delay: "0"}, true, smallSGWoofTimes{}, ""},
		{"delay alone", map[string]string{delay: "100"}, true, smallSGWoofTimes{0, 100 * time.Millisecond}, ""},
		{"push without WOOF", map[string]string{push: "250"}, false, smallSGWoofTimes{}, push + " is a setting of the WOOF arm"},
		{"delay without WOOF", map[string]string{delay: "100"}, false, smallSGWoofTimes{}, delay + " is a setting of the WOOF arm"},
		{"negative push", map[string]string{push: "-1"}, true, smallSGWoofTimes{}, "bad " + push},
		{"fractional delay", map[string]string{delay: "1.5"}, true, smallSGWoofTimes{}, "bad " + delay},
		{"a unit", map[string]string{push: "250ms"}, true, smallSGWoofTimes{}, "bad " + push},
	} {
		got, err := smallSGWoofTimings(func(k string) string { return c.env[k] }, c.woof)
		switch {
		case c.refuse == "" && (err != nil || got != c.want):
			t.Errorf("%s: %+v, %v; want %+v", c.name, got, err, c.want)
		case c.refuse != "" && (err == nil || !strings.Contains(err.Error(), c.refuse) || got != smallSGWoofTimes{}):
			t.Errorf("%s: %+v, %v; want refused with %q", c.name, got, err, c.refuse)
		}
	}
}

// TestSmallSGWoofDiag: the arm's checks, over three nodes and three messages, message k published by node k.
//   - The asks: of index 3 of message 0's group, nothing; of 4 and 5, more than one index; of 64, outside the shape; of
//     1 and 64, both; of a group of no message, or a HAVE, nothing.
//   - The writes: node 0's pushes of message 0's chunk 4 to P, Q and R count three pushes at index 4, its pushes of
//     chunk 8 to P and Q two at 8, and of chunk 7 to Q one at 7. Its answer of chunk 5, node 1's push of message 0's
//     chunk 6, and node 2's push of message 2's chunk 0 (unpublished) count no push of a published message.
//   - Written again: chunk 4 to P once more, now as an answer, counts once, whatever the mark or the link (the record
//     is per peer); chunk 4 by node 1 to P, or chunk 6 by node 0 to P (an answer), doesn't. Chunk 64 counts outside the shape, and a
//     group of no message counts nothing, twice.
//   - Published: none, then messages 0 and 1: 128 chunks, 6 pushes, 125 chunks never pushed (61 of message 0's and all
//     of message 1's), and one each pushed once, twice and three times.
func TestSmallSGWoofDiag(t *testing.T) {
	gs := []seacast.GroupID{aggGroup(1), aggGroup(2), aggGroup(3)}
	other := aggGroup(9)
	groupOf := map[seacast.GroupID]int{gs[0]: 0, gs[1]: 1, gs[2]: 2}
	msg := func(gr seacast.GroupID) int {
		if k, ok := groupOf[gr]; ok {
			return k
		}
		return -1
	}
	pub := func(k int) int { return k }
	want := func(gr seacast.GroupID, idx ...uint32) wire.Want {
		var b wire.Bits
		for _, i := range idx {
			b.Set(i)
		}
		return wire.Want{Group: gr, Bits: b}
	}
	push, answer := seacast.MarkPush, seacast.MarkSolicited
	write := func(gr seacast.GroupID, idx uint32, marks seacast.ChunkMarks) []driver.WrittenChunk {
		return []driver.WrittenChunk{{Group: gr, Index: idx, Marks: marks, Bytes: 10}}
	}
	check := func(d *smallSGWoofDiag, step string, again, multi, outside int64) {
		t.Helper()
		if d.again.Load() != again || d.multi.Load() != multi || d.outside.Load() != outside {
			t.Errorf("%s: written again %d, more than one index %d, outside the shape %d; want %d, %d, %d", step,
				d.again.Load(), d.multi.Load(), d.outside.Load(), again, multi, outside)
		}
	}
	d := newSmallSGWoofDiag(3, 3)
	d.read(want(gs[0], 3), groupOf)
	check(d, "one index", 0, 0, 0)
	d.read(want(gs[0], 4, 5), groupOf)
	check(d, "two indices", 0, 1, 0)
	d.read(want(gs[0], 64), groupOf)
	check(d, "index 64", 0, 1, 1)
	d.read(want(gs[0], 1, 64), groupOf)
	check(d, "1 and 64", 0, 2, 2)
	d.read(want(other, 1, 64), groupOf)
	d.read(wire.Have{Group: gs[0]}, groupOf)
	check(d, "a group of no message, a HAVE", 0, 2, 2)

	for _, p := range []peer.ID{"P", "Q", "R"} {
		d.wrote(0, p, write(gs[0], 4, push), msg, pub)
	}
	d.wrote(0, "P", write(gs[0], 8, push), msg, pub)
	d.wrote(0, "Q", write(gs[0], 8, push), msg, pub)
	d.wrote(0, "Q", write(gs[0], 7, push), msg, pub)
	d.wrote(0, "P", write(gs[0], 5, answer), msg, pub)
	d.wrote(1, "P", write(gs[0], 6, push), msg, pub)
	d.wrote(2, "P", write(gs[2], 0, push), msg, pub)
	check(d, "the pushes", 0, 2, 2)
	d.wrote(0, "P", write(gs[0], 4, answer), msg, pub)
	check(d, "chunk 4 to P again", 1, 2, 2)
	d.wrote(1, "P", write(gs[0], 4, push), msg, pub)
	d.wrote(0, "P", write(gs[0], 6, answer), msg, pub)
	check(d, "chunk 4 by node 1, chunk 6 by node 0", 1, 2, 2)
	d.wrote(0, "P", write(gs[0], 64, push), msg, pub)
	check(d, "chunk 64", 1, 2, 3)
	d.wrote(0, "P", write(other, 4, push), msg, pub)
	d.wrote(0, "P", write(other, 4, push), msg, pub)
	check(d, "a group of no message, twice", 1, 2, 3)

	if pt := d.pushCounts(); pt.msgs != 0 || pt.chunks != 0 || pt.pushes != 0 || pt.by != [4]int{} || pt.shortMin != 0 || pt.shortMax != 0 {
		t.Errorf("none published: %+v; want none", pt)
	}
	d.published[0].Store(true)
	d.published[1].Store(true)
	pt := d.pushCounts()
	if pt.msgs != 2 || pt.chunks != 128 || pt.pushes != 6 || pt.by != [4]int{125, 1, 1, 1} {
		t.Errorf("messages 0 and 1 published: %d messages, %d chunks, %d pushes, by %v; want 2, 128, 6, [125 1 1 1]",
			pt.msgs, pt.chunks, pt.pushes, pt.by)
	}
	// Short of two: message 0 all but 4 and 8 (62), message 1 all 64; by index, 4 and 8 in one, the rest in two.
	if pt.shortMin != 62 || pt.shortMax != 64 || pt.shortAt[4] != 1 || pt.shortAt[8] != 1 || pt.shortAt[7] != 2 || pt.shortAt[0] != 2 {
		t.Errorf("short of two: fewest %d, most %d, at 4 %d, 8 %d, 7 %d, 0 %d; want 62, 64, 1, 1, 2, 2", pt.shortMin,
			pt.shortMax, pt.shortAt[4], pt.shortAt[8], pt.shortAt[7], pt.shortAt[0])
	}
	if got, want := pt.shortIndices(), "0 in 2, 1 in 2, 2 in 2, 3 in 2, 5 in 2, 6 in 2, 7 in 2, 9 in 2, 56 more indices"; got != want {
		t.Errorf("short indices %q, want %q", got, want)
	}
}

// TestSmallSGWoofShortIndices: the indices short of two, the most first and then by index, at most eight.
func TestSmallSGWoofShortIndices(t *testing.T) {
	var pt smallSGWoofPushTally
	if got := pt.shortIndices(); got != "none" {
		t.Errorf("none short: %q, want none", got)
	}
	pt.shortAt[63], pt.shortAt[5], pt.shortAt[1] = 28, 2, 2
	if got, want := pt.shortIndices(), "63 in 28, 1 in 2, 5 in 2"; got != want {
		t.Errorf("three short: %q, want %q", got, want)
	}
}

// TestSmallSGWoofPopHook: node 0's pops of its message 0's pushes count by fate; an answer, a HAVE, another node's
// message, and a group of no message count nothing.
func TestSmallSGWoofPopHook(t *testing.T) {
	g, g1, other := aggGroup(1), aggGroup(2), aggGroup(9)
	msg := func(gr seacast.GroupID) int {
		switch gr {
		case g:
			return 0
		case g1:
			return 1
		}
		return -1
	}
	pub := func(k int) int { return k }
	d := newSmallSGWoofDiag(2, 2)
	hook := d.popHook(0, msg, pub)
	item := func(gr seacast.GroupID, marks seacast.ChunkMarks) seacast.EntryItem {
		return seacast.EntryItem{Msg: seacast.Chunk{Group: gr, Index: 3}, Marks: marks}
	}
	hook(seacast.End{}, item(g, seacast.MarkPush), seacast.PopCancelled, 0)
	hook(seacast.End{}, item(g, seacast.MarkPush), seacast.PopCancelled, 0)
	hook(seacast.End{}, item(g, seacast.MarkPush), seacast.PopSentOnce, 0)
	hook(seacast.End{}, item(g, seacast.MarkPush), seacast.PopProjected, 0)
	hook(seacast.End{}, item(g, seacast.MarkSolicited), seacast.PopCancelled, 0)
	hook(seacast.End{}, item(g1, seacast.MarkPush), seacast.PopCancelled, 0)
	hook(seacast.End{}, item(other, seacast.MarkPush), seacast.PopCancelled, 0)
	hook(seacast.End{}, seacast.EntryItem{Msg: wire.Have{Group: g}, Marks: seacast.MarkPush}, seacast.PopCancelled, 0)
	if c, s, p := d.pops[seacast.PopCancelled].Load(), d.pops[seacast.PopSentOnce].Load(), d.pops[seacast.PopProjected].Load(); c != 2 ||
		s != 1 || p != 1 {
		t.Errorf("cancelled %d, sent once %d, projected %d; want 2, 1, 1", c, s, p)
	}
}

// TestSmallSGWoofLine: each count lands in its place on the slot line, from distinct values, with the snapshot's
// left counts: planned 151 less kept 130, cancelled 3, sent once 2, projected 1 and unpushed 11 leaves 4; kept 130
// less the 127 pushes written leaves 3.
func TestSmallSGWoofLine(t *testing.T) {
	d := newSmallSGWoofDiag(1, 1)
	d.published[0].Store(true)
	for x := range d.pushes[0] {
		d.pushes[0][x].Store(2)
	}
	d.pushes[0][5].Store(1)
	d.again.Store(7)
	d.multi.Store(8)
	d.pops[seacast.PopKept].Store(130)
	d.pops[seacast.PopCancelled].Store(3)
	d.pops[seacast.PopSentOnce].Store(2)
	d.pops[seacast.PopProjected].Store(1)
	ctr := map[string]int64{"OneAskHeld": 101, "OneAskFreed": 102, "Retry": 103, "RetryDeferred": 104, "PromiseBroken": 105,
		"LastResort": 106, "SentOnce": 107, "SourcePlan": 151, "Cancelled": 108, "ExpiredDiscard": 109, "Unpushed": 11}
	total := func(name string) int64 {
		v, ok := ctr[name]
		if !ok {
			t.Fatalf("woofLine reads %q, which the test doesn't set", name)
		}
		return v
	}
	line := woofLine(d, total, 12, 13)
	for _, want := range []string{"one-ask held 101, freed 102;", "retries 103, deferred 104;", "promises broken 105;",
		"last resorts 106;", "send_once drops 107;", "chunks written again to a peer 7;", "asks naming more than one index 8;",
		"the sources' pushes 127 (the plan's 151; 2 x 64 x the published groups 128) over 64 chunks of 1 published groups,",
		"the chunks pushed twice 63, once 1, never 0, more than twice 0;", "a group's fewest 1 and most 1, by index (index in groups) 5 in 1;",
		"kept 130, cancelled 3, sent once 2, projected 1;", "seacast-go's Unpushed) 11;",
		"discarded with an expired group) 4, popped as kept and not reported written 3;", "Cancel 108, send_once 107, expired 109;",
		"relinks at most 12 (", "most at a node 13)"} {
		if !strings.Contains(line, want) {
			t.Errorf("the line lacks %q:\n%s", want, line)
		}
	}
	if strings.Contains(line, "outside the shape") {
		t.Errorf("the line names indices outside the shape at 0:\n%s", line)
	}
	// Network 3's line reads no timing counter (total fails on one the map lacks) and names none; network 2's ends with
	// them.
	if strings.Contains(line, "timings") {
		t.Errorf("network 3's line names the timings:\n%s", line)
	}
	// With a push phase, Unpushed has the relays' pushes too: the line says so and leaves the sources' planned pushes
	// uncounted; the rest is as above. A delay alone changes neither.
	d.times = smallSGWoofTimes{250 * time.Millisecond, 100 * time.Millisecond}
	ctr["PushPhaseOver"], ctr["StartDeferred"], ctr["StartEnded"] = 14, 15, 16
	line2 := woofLine(d, total, 12, 13)
	if want := "most at a node 13); network 2's timings: forwards past the push phase 14; offers deferred within the " +
		"request delay 15, delays ended 16"; !strings.HasSuffix(line2, want) {
		t.Errorf("network 2's line doesn't end with %q:\n%s", want, line2)
	}
	for _, want := range []string{"seacast-go's Unpushed) 11, the relays' pushes included;", "discarded with an expired group) " +
		"not counted with the relays pushing, popped as kept and not reported written 3;", "kept 130, cancelled 3, sent once 2, projected 1;"} {
		if !strings.Contains(line2, want) {
			t.Errorf("network 2's line lacks %q:\n%s", want, line2)
		}
	}
	d.times = smallSGWoofTimes{0, 100 * time.Millisecond}
	if l := woofLine(d, total, 12, 13); !strings.Contains(l, "discarded with an expired group) 4, popped as kept") ||
		strings.Contains(l, "relays") || !strings.Contains(l, "network 2's timings") {
		t.Errorf("a delay alone: the line's snapshot or timings differ:\n%s", l)
	}
}

// smallSGWoofSetupPlain is network 3's WOOF setup line at a largest chunk of 4,161 B, word for word as a trial cell of
// the WOOF arm printed it.
const smallSGWoofSetupPlain = "seacast-go configured as WOOF (SMSG_SG_WOOF; seacast-rs's TypeParams::woof, EIP-8529): the aggregates " +
	"alone on the binding, no relations (every topic peer joined and told of each chunk), the source's push to 2 peers with " +
	"offers at publish, no other node pushing (R_NODE 0), one ask per peer and group with refill, rarest first, ask window = " +
	"promise 762.144ms (500 ms + 16 us x 16384 B: MAX_STARK_PROOF_SIZE / 64, the chunk ceiling pq-silver gives " +
	"TypeParams::woof; the cell's largest chunk carries 4161 B), no parking, gossip retransmission 1, no serve limit, no " +
	"IHAVE limits, push ties by a hash of chunk and peer, the writer's send_once; pq-silver's claim and rule as on the " +
	"aggregates' arm; SEGMENT_IWANT_DISCIPLINE_MS, SEGMENT_IHAVE_PARK_PROMISE_MS, SEGMENT_IHAVE_PARK_TTL_MS and " +
	"SEGMENT_MAX_IHAVE_MESSAGES don't act on seacast-go's nodes"

// TestSmallSGWoofSetup: without the timings, the setup line is smallSGWoofSetupPlain, word for word. With them, it
// names the relays' push within the phase in place of R_NODE 0, and the request delay after "rarest first", and is otherwise the
// same.
func TestSmallSGWoofSetup(t *testing.T) {
	sg := &smallSG{woof: newSmallSGWoofDiag(1, 1), woofChunkBytes: 4161}
	if got := sg.woofSetup(); got != smallSGWoofSetupPlain {
		t.Errorf("network 3's setup line:\n%s\nwant\n%s", got, smallSGWoofSetupPlain)
	}
	sg.woof.times = smallSGWoofTimes{250 * time.Millisecond, 100 * time.Millisecond}
	pushed := "each relay's push of a chunk it forwards to 2 peers (R_NODE 2) within 250ms of its first chunk of the group, " +
		"and offers after (PUSH_PHASE, SMSG_SG_WOOF_PUSH_PHASE_MS)"
	delayed := "rarest first, no ask before 100ms from when the node learned of the group (REQUEST_DELAY, " +
		"SMSG_SG_WOOF_REQUEST_DELAY_MS), ask window"
	want := strings.Replace(strings.Replace(smallSGWoofSetupPlain, "no other node pushing (R_NODE 0)", pushed, 1),
		"rarest first, ask window", delayed, 1)
	if got := sg.woofSetup(); got != want {
		t.Errorf("network 2's setup line:\n%s\nwant\n%s", got, want)
	}
}

// TestSmallSGWoofOpts: opts gives a WOOF node the arm's settings, the window at the chunk ceiling, and the writer's
// Popped, which counts node 0's pushes of its own message 0 and not node 1's pops of it.
func TestSmallSGWoofOpts(t *testing.T) {
	const n = 2
	g := aggGroup(1)
	sg := &smallSG{cp: seacastgo.New(t, n, cell.SeacastGoEnvOf(t)), born: make([]time.Time, n), offersOnly: make([]bool, n),
		cfgs: make([]waggle.Config, n), stripe: -1, fanIn: 1, groupOf: map[seacast.GroupID]int{g: 0},
		w: &smallWorkload{pub: []int{0}, need: []int{smallSGWoofChunks}}, woof: newSmallSGWoofDiag(n, 1)}
	sg.opts(0, 8, 1000*1000*1000)
	sg.opts(1, 8, 1000*1000*1000)
	nc, wc := sg.cfgs[0].Driver.Node, sg.cfgs[0].Driver.Writer
	if want := 762144 * time.Microsecond; nc.Window != want || nc.Promise != want || !nc.OneAskPerPeer || nc.Relations ||
		!wc.SendOnce {
		t.Errorf("node 0: window %v, promise %v, one ask %v, relations %v, send_once %v; want %v, %v, true, false, true",
			nc.Window, nc.Promise, nc.OneAskPerPeer, nc.Relations, wc.SendOnce, want, want)
	}
	if wc.Popped == nil || sg.cfgs[1].Driver.Writer.Popped == nil {
		t.Fatal("a WOOF node's writer has no Popped")
	}
	push := seacast.EntryItem{Msg: seacast.Chunk{Group: g, Index: 1}, Marks: seacast.MarkPush}
	wc.Popped(seacast.End{}, push, seacast.PopKept, 0)
	if got := sg.woof.pops[seacast.PopKept].Load(); got != 1 {
		t.Errorf("after node 0's pop of its own push: kept pops %d, want 1", got)
	}
	sg.cfgs[1].Driver.Writer.Popped(seacast.End{}, push, seacast.PopKept, 0)
	if got := sg.woof.pops[seacast.PopKept].Load(); got != 1 {
		t.Errorf("after node 1's pop of node 0's push: kept pops %d, want 1", got)
	}
	if nc.PushPhase != 0 || nc.StartDelay != 0 || nc.RNodes[smallSGTypeAggregate] != 0 {
		t.Errorf("network 3's node 0: PushPhase %v, StartDelay %v, R_NODE %d; want 0, 0, 0", nc.PushPhase, nc.StartDelay,
			nc.RNodes[smallSGTypeAggregate])
	}
	// Network 2's timings reach the node's settings.
	sg.woof.times = smallSGWoofTimes{250 * time.Millisecond, 100 * time.Millisecond}
	sg.opts(0, 8, 1000*1000*1000)
	if nc := sg.cfgs[0].Driver.Node; nc.PushPhase != 250*time.Millisecond || nc.StartDelay != 100*time.Millisecond ||
		nc.RNodes[smallSGTypeAggregate] != 2 {
		t.Errorf("network 2's node 0: PushPhase %v, StartDelay %v, R_NODE %d; want 250ms, 100ms, 2", nc.PushPhase,
			nc.StartDelay, nc.RNodes[smallSGTypeAggregate])
	}
}

// TestSmallSGWoofPublishResult: a refused publish is an error and leaves the message unpublished; an admitted one is
// published; one admitted to no peer is published, and an error only at a node with no link: at a node with links it
// is counted in noPeer, and isn't admitted.
func TestSmallSGWoofPublishResult(t *testing.T) {
	sg := &smallSG{woof: newSmallSGWoofDiag(1, 4), offersOnly: make([]bool, 1)}
	if err := sg.publishResult(0, 0, seacast.PublishResult{Refused: true}, true); err == nil || sg.woof.published[0].Load() {
		t.Errorf("refused: error %v, published %v; want an error, unpublished", err, sg.woof.published[0].Load())
	}
	if err := sg.publishResult(1, 0, seacast.PublishResult{PeersAdmitted: 2}, true); err != nil || !sg.woof.published[1].Load() {
		t.Errorf("admitted: error %v, published %v; want none, published", err, sg.woof.published[1].Load())
	}
	if err := sg.publishResult(2, 0, seacast.PublishResult{}, false); err == nil || !sg.woof.published[2].Load() {
		t.Errorf("admitted to none, no link: error %v, published %v; want an error, published", err, sg.woof.published[2].Load())
	}
	if err := sg.publishResult(3, 0, seacast.PublishResult{Outcome: seacast.PublishNoPeer}, true); err != nil || !sg.woof.published[3].Load() {
		t.Errorf("admitted to none, links: error %v, published %v; want none, published", err, sg.woof.published[3].Load())
	}
	if a, b, c := sg.published.Load(), sg.refused.Load(), sg.admitted.Load(); a != 4 || b != 1 || c != 1 {
		t.Errorf("published %d, refused %d, admitted %d; want 4, 1, 1", a, b, c)
	}
	if !slices.Equal(sg.noPeer, []int{3}) {
		t.Errorf("admitted to no peer %v; want [3]", sg.noPeer)
	}
}

// TestSmallSGAggregateRelinks: the link notices past each peer's first. P's first and Q's count nothing; P's second
// and third count one each.
func TestSmallSGAggregateRelinks(t *testing.T) {
	a := newSmallSGAggregate(newSmallSGAggRule(func(int) int { return 0 }, &smallSGAggStats{}), nil, nil)
	for _, c := range []struct {
		p    peer.ID
		want int
	}{{"P", 0}, {"Q", 0}, {"P", 1}, {"P", 2}} {
		a.Linked(c.p)
		if got := a.relinks(); got != c.want {
			t.Errorf("after a notice of %s: relinks %d, want %d", c.p, got, c.want)
		}
	}
}

// TestSmallSGWoofPopFate: the writer's sent-once fate has its own place in the repair-late log, named only when it
// happened. No arm writes it to the repair-late log yet: SEGMENT_REPAIR_LATE logs pops, and a WOOF cell, the one arm
// with send_once, refuses it (SMSG_SG_KINDS). The WOOF arm's slot line counts its sources' sent-once pops instead.
func TestSmallSGWoofPopFate(t *testing.T) {
	if got := cell.ArmPopFate(seacast.PopSentOnce); got != cell.RepairPopSentOnce {
		t.Errorf("PopSentOnce maps to %d, want %d", got, cell.RepairPopSentOnce)
	}
	if got := cell.ArmPopFate(seacast.PopKept); got != cell.RepairPopKept {
		t.Errorf("PopKept maps to %d, want %d", got, cell.RepairPopKept)
	}
	before := cell.RepairPopLine([]cell.RepairPop{{Fate: cell.RepairPopKept, N: 2, Waited: time.Millisecond}})
	if strings.Contains(before, "sent once") {
		t.Errorf("a line without sent-once pops names them: %s", before)
	}
	after := cell.RepairPopLine([]cell.RepairPop{{Fate: cell.RepairPopKept, N: 2, Waited: time.Millisecond}, {Fate: cell.RepairPopSentOnce, N: 1}})
	if !strings.Contains(after, "; sent once 1") {
		t.Errorf("a line with one sent-once pop doesn't say so: %s", after)
	}
}
