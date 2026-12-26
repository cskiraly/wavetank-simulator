// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package gossipsub_test

import (
	"maps"
	"strings"
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/p2p/host/blank"
	swarmt "github.com/libp2p/go-libp2p/p2p/net/swarm/testing"
)

// specKnobs are the settings of the Gossipsub-Plus specification with a fixed window.
var specKnobs = map[string]string{
	"SEGMENT_IWANT_DISCIPLINE_MS": "800", "SEGMENT_OFFER_TABLE": "1", "SEGMENT_OFFER_REFUSALS": "1",
	"SEGMENT_OFFER_PER_PEER": "1672", "SEGMENT_OFFER_PER_ID": "none", "SEGMENT_IHAVE_PARK": "1", "SEGMENT_IHAVE_PARK_K": "1",
	"SEGMENT_IHAVE_PARK_PROMISE_MS": "1600", "SEGMENT_IHAVE_PARK_TTL_MS": "1", "SEGMENT_REQUEST_RULES": "parked,checks,replace",
	"SEGMENT_ASK_ORDER": "last", "SEGMENT_GOSSIP_PACE": "16", "SEGMENT_GOSSIP_PACE_PEERS": "spread",
	"SEGMENT_GOSSIP_OWN_AFTER_PUSH": "1", "SEGMENT_GOSSIP_OWN_WAIT": "10:1",
}

// with returns knobs with changes on top.
func with(knobs, changes map[string]string) map[string]string {
	out := maps.Clone(knobs)
	maps.Copy(out, changes)
	return out
}

// TestRulesRun gives each setting's options to a router, which refuses an option whose requirement comes later or not
// at all, and reads the setup line and the counters.
func TestRulesRun(t *testing.T) {
	votes := &gossipsub.PushPull{Kinds: "votes", R: 2, Limit: 10, Match: func(topic string) bool { return topic == "votes" }}
	cases := []struct {
		name  string
		knobs map[string]string
		pull  *gossipsub.PushPull
		setup []string
		lines []string
	}{
		{"fixed window", specKnobs, nil,
			[]string{"request rules parked,checks,replace: window fixed", "every announcer of an id", "one whose last request failed only if",
				"the pace is by peer", "at most 10 heartbeats, or until 1 peers"},
			[]string{"request rules [home]", "answer times [home]", "request order [home]", "own gossip after push"}},
		{"measured window", with(specKnobs, map[string]string{"SEGMENT_REQUEST_RULES": "all", "SEGMENT_IWANT_DISCIPLINE_MS": "200"}), nil,
			[]string{"request rules all: window the 0.8 quantile of the answer times, 200ms to 3s"}, nil},
		{"window by topic, random order", with(specKnobs, map[string]string{"SEGMENT_REQUEST_RULES": "all,topics", "SEGMENT_ASK_ORDER": "random"}), nil,
			[]string{"200ms to 3s, for each topic apart", "retries ask any announcer (SEGMENT_ASK_ORDER=random)"}, []string{"by what the node knew 0"}},
		{"soonest", with(specKnobs, map[string]string{"SEGMENT_ASK_ORDER": "soonest"}), nil,
			[]string{"whose answer the node expects soonest"}, []string{"to a peer that the node had measured 0"}},
		{"push-pull", with(specKnobs, map[string]string{"SEGMENT_IHAVE_COUNT": "ihave", "SEGMENT_MAX_IHAVE_MESSAGES": "512", "SEGMENT_MAX_IDONTWANT_MESSAGES": "1000"}), votes,
			[]string{"only RPCs with an IHAVE count", "512 IHAVE and 1000 IDONTWANT messages"},
			[]string{"pushes in place of an announcement, at the limit 0"}},
		{"disciplined requests", map[string]string{"SEGMENT_IWANT_DISCIPLINE_MS": "200", "SEGMENT_OFFER_TABLE": "1", "SEGMENT_IHAVE_PARK": "1",
			"SEGMENT_IHAVE_PARK_K": "1", "SEGMENT_IHAVE_PARK_PROMISE_MS": "400"}, nil, []string{"16 announcers an id"}, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p, fatal := plusFrom(t, c.knobs)
			if fatal != "" {
				t.Fatal(fatal)
			}
			p.Pull = c.pull
			ps, err := pubsub.NewGossipSub(t.Context(), blankhost.NewBlankHost(swarmt.GenSwarm(t)), p.Opts(0)...)
			if err != nil {
				t.Fatal(err)
			}
			setup := p.SetupLine()
			for _, w := range c.setup {
				if !strings.Contains(setup, w) {
					t.Errorf("setup line %q lacks %q", setup, w)
				}
			}
			lines := strings.Join(p.Lines([]*pubsub.PubSub{ps, nil}, []string{"home", "home"}, []string{"home", "vps"}), "\n")
			for _, w := range c.lines {
				if !strings.Contains(lines, w) {
					t.Errorf("counters %q lack %q", lines, w)
				}
			}
		})
	}
}

// TestRulesRefuse: a rule without what it builds on, and a bad value, fail the cell; the limits alone don't turn
// Gossipsub-Plus on.
func TestRulesRefuse(t *testing.T) {
	for _, c := range []struct {
		knobs map[string]string
		want  string
	}{
		{map[string]string{"SEGMENT_REQUEST_RULES": "all"}, "SEGMENT_REQUEST_RULES needs SEGMENT_OFFER_TABLE"},
		{map[string]string{"SEGMENT_OFFER_PER_ID": "none"}, "SEGMENT_OFFER_PER_ID needs SEGMENT_OFFER_TABLE"},
		{map[string]string{"SEGMENT_ASK_ORDER": "last"}, "SEGMENT_ASK_ORDER needs SEGMENT_REQUEST_RULES"},
		{map[string]string{"SEGMENT_GOSSIP_PACE_PEERS": "spread"}, "SEGMENT_GOSSIP_PACE_PEERS needs SEGMENT_GOSSIP_PACE"},
		{map[string]string{"SEGMENT_GOSSIP_OWN_WAIT": "10:1"}, "SEGMENT_GOSSIP_OWN_WAIT needs SEGMENT_GOSSIP_OWN_AFTER_PUSH"},
		{with(specKnobs, map[string]string{"SEGMENT_REQUEST_RULES": "parked,window2"}), "bad SEGMENT_REQUEST_RULES"},
		{with(specKnobs, map[string]string{"SEGMENT_OFFER_PER_ID": "16"}), "bad SEGMENT_OFFER_PER_ID"},
		{with(specKnobs, map[string]string{"SEGMENT_ASK_ORDER": "id"}), "bad SEGMENT_ASK_ORDER"},
		{with(specKnobs, map[string]string{"SEGMENT_REQUEST_RULES": "topics,parked"}), "topics needs window or all"},
		{with(specKnobs, map[string]string{"SEGMENT_GOSSIP_PACE_PEERS": "one"}), "bad SEGMENT_GOSSIP_PACE_PEERS"},
		{with(specKnobs, map[string]string{"SEGMENT_GOSSIP_OWN_WAIT": "0:1"}), "bad SEGMENT_GOSSIP_OWN_WAIT"},
		{with(specKnobs, map[string]string{"SEGMENT_IHAVE_COUNT": "all"}), "bad SEGMENT_IHAVE_COUNT"},
		{with(specKnobs, map[string]string{"SEGMENT_MAX_IHAVE_MESSAGES": "0"}), "bad SEGMENT_MAX_IHAVE_MESSAGES"},
	} {
		if _, fatal := plusFrom(t, c.knobs); !strings.Contains(fatal, c.want) {
			t.Errorf("%v: failed with %q, want %q", c.knobs, fatal, c.want)
		}
	}
	if p, fatal := plusFrom(t, map[string]string{"SEGMENT_MAX_IHAVE_MESSAGES": "4096"}); p != nil || fatal != "" {
		t.Errorf("the limits alone: %+v, %q", p, fatal)
	}
}

// TestReportWithoutClasses: a cell without node classes reports its nodes together.
func TestReportWithoutClasses(t *testing.T) {
	p, fatal := plusFrom(t, specKnobs)
	if fatal != "" {
		t.Fatal(fatal)
	}
	ps, err := pubsub.NewGossipSub(t.Context(), blankhost.NewBlankHost(swarmt.GenSwarm(t)), p.Opts(0)...)
	if err != nil {
		t.Fatal(err)
	}
	if lines := strings.Join(p.Lines([]*pubsub.PubSub{ps}, nil, nil), "\n"); !strings.Contains(lines, "request rules [all]") {
		t.Errorf("counters %q lack the rules of all nodes together", lines)
	}
}
