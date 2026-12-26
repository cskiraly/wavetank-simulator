// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package gossipsub_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
)

// plusKnobs are the knobs gossipsub.PlusFromEnv reads; each case sets them all, unset ("") but for its own.
var plusKnobs = []string{
	"SEGMENT_IWANT_DISCIPLINE_MS", "SEGMENT_OFFER_TABLE", "SEGMENT_OFFER_PER_PEER", "SEGMENT_OFFER_REFUSALS",
	"SEGMENT_IHAVE_PARK", "SEGMENT_IHAVE_PARK_K", "SEGMENT_IHAVE_PARK_PROMISE_MS", "SEGMENT_IHAVE_PARK_TTL_MS",
	"SEGMENT_GOSSIP_PACE", "SEGMENT_MESH_D", "SEGMENT_ANNOUNCE_EXTRA", "SEGMENT_REQUEST_RULES", "SEGMENT_OFFER_PER_ID",
	"SEGMENT_ASK_ORDER", "SEGMENT_GOSSIP_PACE_PEERS", "SEGMENT_GOSSIP_OWN_AFTER_PUSH", "SEGMENT_GOSSIP_OWN_WAIT",
	"SEGMENT_IHAVE_COUNT", "SEGMENT_MAX_IHAVE_MESSAGES", "SEGMENT_MAX_IDONTWANT_MESSAGES", "SEGMENT_IDONTWANT_THRESHOLD",
}

// postKnobs are the settings of them in the post's Gossipsub-Plus column (scenarios/pq-slot/gossipsub-plus.toml).
var postKnobs = map[string]string{
	"SEGMENT_IWANT_DISCIPLINE_MS": "200", "SEGMENT_OFFER_TABLE": "1", "SEGMENT_OFFER_REFUSALS": "1",
	"SEGMENT_OFFER_PER_PEER": "18448", "SEGMENT_IHAVE_PARK": "1", "SEGMENT_IHAVE_PARK_K": "1",
	"SEGMENT_IHAVE_PARK_PROMISE_MS": "400", "SEGMENT_IHAVE_PARK_TTL_MS": "30000", "SEGMENT_GOSSIP_PACE": "16",
}

// stopTB records a Fatalf and stops the call there, as t.Fatalf would.
type stopTB struct{ msg string }

type stopped struct{}

func (f *stopTB) Helper() {}
func (f *stopTB) Fatalf(format string, args ...any) {
	f.msg = fmt.Sprintf(format, args...)
	panic(stopped{})
}

// plusFrom runs gossipsub.PlusFromEnv under knobs, and returns what it made or the message it failed with.
func plusFrom(t *testing.T, knobs map[string]string) (p *gossipsub.Plus, fatal string) {
	t.Helper()
	for _, k := range plusKnobs {
		t.Setenv(k, "")
	}
	for k, v := range knobs {
		t.Setenv(k, v)
	}
	tb := &stopTB{}
	defer func() {
		if r := recover(); r != nil {
			if _, ok := r.(stopped); !ok {
				panic(r)
			}
			fatal = tb.msg
		}
	}()
	return gossipsub.PlusFromEnv(tb), ""
}

// TestPlusOff: without its knobs Gossipsub-Plus is nil, and nil gives no options, no setup line and no counters.
func TestPlusOff(t *testing.T) {
	p, fatal := plusFrom(t, nil)
	if p != nil || fatal != "" {
		t.Fatalf("no knobs: %+v, %q", p, fatal)
	}
	if len(p.Opts(0)) != 0 || p.SetupLine() != "" || p.Lines(nil, nil, nil) != nil {
		t.Fatal("nil Plus gives options, a setup line or counters")
	}
}

// TestPlusPostColumn reads the research's Gossipsub-Plus settings: every piece on, its six options in the order the fork
// needs, and the setup line.
func TestPlusPostColumn(t *testing.T) {
	p, fatal := plusFrom(t, postKnobs)
	if fatal != "" {
		t.Fatal(fatal)
	}
	if p.Window != 200*time.Millisecond || !p.Table || p.PerPeer != 18448 || !p.Count || !p.Park || p.ParkK != 1 ||
		p.Promise != 400*time.Millisecond || p.ParkTTL != 30*time.Second || p.Pace != 16 {
		t.Fatalf("settings %+v", p)
	}
	if n := len(p.Opts(0)); n != 6 {
		t.Fatalf("%d options, want 6 (discipline, park, table, bound, outcomes, pace)", n)
	}
	want := "gossipsub-plus: IWANT discipline: one ask of an id at a time, window 200ms (SEGMENT_IWANT_DISCIPLINE_MS); " +
		"offer table: re-asks the next announcer a window after each ask, at most 18448 undelivered ids a peer " +
		"(SEGMENT_OFFER_PER_PEER) and 16 announcers an id (SEGMENT_OFFER_TABLE); commitment park: an ask unanswered " +
		"after 400ms is a broken promise, 1 of them park the peer's IHAVEs for 30s (SEGMENT_IHAVE_PARK, _K, _PROMISE_MS, " +
		"_TTL_MS); paced gossip: the heartbeat's IHAVEs leave one per 43.75ms tick, 16 a heartbeat (SEGMENT_GOSSIP_PACE)"
	if got := p.SetupLine(); got != want {
		t.Fatalf("setup line\n got %s\nwant %s", got, want)
	}
	p.Retries.Add(3)
	p.Breaks.Add(2)
	p.Parks.Add(1)
	p.Outcomes[0].Add(5)
	lines := strings.Join(p.Lines(nil, nil, nil), "\n")
	for _, w := range []string{"offer table 3 timer-driven retries", "offer table recorded 5, refused at the per-peer bound 0, at the per-id bound 0",
		"commitment enforcement 2 broken promises, 1 peers parked", "paced gossip released 0"} {
		if !strings.Contains(lines, w) {
			t.Errorf("counters %q lack %q", lines, w)
		}
	}
}

// TestPlusPieces: each piece alone, with the research build's defaults where a knob is unset.
func TestPlusPieces(t *testing.T) {
	cases := []struct {
		name  string
		knobs map[string]string
		opts  int
		check func(p *gossipsub.Plus) bool
	}{
		{"discipline", map[string]string{"SEGMENT_IWANT_DISCIPLINE_MS": "100"}, 1,
			func(p *gossipsub.Plus) bool {
				return p.Window == 100*time.Millisecond && !p.Table && !p.Park && p.Pace == 0
			}},
		{"pace", map[string]string{"SEGMENT_GOSSIP_PACE": "7"}, 1,
			func(p *gossipsub.Plus) bool { return p.Window == 0 && p.Pace == 7 }},
		{"park defaults", map[string]string{"SEGMENT_IWANT_DISCIPLINE_MS": "200", "SEGMENT_IHAVE_PARK": "1"}, 2,
			func(p *gossipsub.Plus) bool {
				return p.ParkK == 2 && p.Promise == 150*time.Millisecond && p.ParkTTL == 30*time.Second
			}},
		{"table default bound", map[string]string{"SEGMENT_IWANT_DISCIPLINE_MS": "200", "SEGMENT_OFFER_TABLE": "1"}, 2,
			func(p *gossipsub.Plus) bool { return p.Table && p.PerPeer == 0 && !p.Count }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p, fatal := plusFrom(t, c.knobs)
			if fatal != "" {
				t.Fatal(fatal)
			}
			if !c.check(p) || len(p.Opts(0)) != c.opts {
				t.Fatalf("settings %+v, %d options; want %d", p, len(p.Opts(0)), c.opts)
			}
		})
	}
}

// TestPlusRefuses: a knob without the one it needs, and a bad value, fail the cell.
func TestPlusRefuses(t *testing.T) {
	cases := []struct {
		name  string
		knobs map[string]string
		want  string
	}{
		{"park alone", map[string]string{"SEGMENT_IHAVE_PARK": "1"}, "SEGMENT_IHAVE_PARK needs SEGMENT_IWANT_DISCIPLINE_MS"},
		{"table alone", map[string]string{"SEGMENT_OFFER_TABLE": "1"}, "SEGMENT_OFFER_TABLE needs SEGMENT_IWANT_DISCIPLINE_MS"},
		{"bound alone", map[string]string{"SEGMENT_IWANT_DISCIPLINE_MS": "200", "SEGMENT_OFFER_PER_PEER": "5"}, "SEGMENT_OFFER_PER_PEER needs SEGMENT_OFFER_TABLE"},
		{"refusals alone", map[string]string{"SEGMENT_IWANT_DISCIPLINE_MS": "200", "SEGMENT_OFFER_REFUSALS": "1"}, "SEGMENT_OFFER_REFUSALS needs SEGMENT_OFFER_TABLE"},
		{"bound by group", map[string]string{"SEGMENT_IWANT_DISCIPLINE_MS": "200", "SEGMENT_OFFER_TABLE": "1", "SEGMENT_OFFER_PER_PEER": "group"}, "bad SEGMENT_OFFER_PER_PEER"},
		{"window 0", map[string]string{"SEGMENT_IWANT_DISCIPLINE_MS": "0"}, "bad SEGMENT_IWANT_DISCIPLINE_MS"},
		{"k 0", map[string]string{"SEGMENT_IWANT_DISCIPLINE_MS": "200", "SEGMENT_IHAVE_PARK": "1", "SEGMENT_IHAVE_PARK_K": "0"}, "bad SEGMENT_IHAVE_PARK_K"},
		{"pace 0", map[string]string{"SEGMENT_GOSSIP_PACE": "0"}, "bad SEGMENT_GOSSIP_PACE"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, fatal := plusFrom(t, c.knobs); !strings.Contains(fatal, c.want) {
				t.Fatalf("failed with %q, want %q", fatal, c.want)
			}
		})
	}
}
