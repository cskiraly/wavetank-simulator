// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

import (
	"strings"
	"testing"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/wavetank-simulator/internal/arm/seacastgo"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
)

// envOf returns a getenv over the pairs kv.
func envOf(kv ...string) func(string) string {
	m := map[string]string{}
	for i := 0; i+1 < len(kv); i += 2 {
		m[kv[i]] = kv[i+1]
	}
	return func(k string) string { return m[k] }
}

// TestSmallSGSeacastFromEnv checks the SEACAST row's knobs: none without SMSG_SG_R, the fast degree and its uplink
// read and defaulted, and each bad or orphaned value refused.
func TestSmallSGSeacastFromEnv(t *testing.T) {
	for _, c := range []struct {
		name string
		env  func(string) string
		want *smallSGSeacast
		bad  string
	}{
		{"unset", envOf(), nil, ""},
		{"r alone", envOf("SMSG_SG_R", "2"), &smallSGSeacast{r: 2}, ""},
		{"the post's", envOf("SMSG_SG_R", "2", "SMSG_SG_R_FAST", "6"), &smallSGSeacast{r: 2, rFast: 6, fastMbps: 500}, ""},
		{"fast at 200 Mbps", envOf("SMSG_SG_R", "2", "SMSG_SG_R_FAST", "6", "SMSG_SG_FAST_MBPS", "200"), &smallSGSeacast{r: 2, rFast: 6, fastMbps: 200}, ""},
		{"r 0", envOf("SMSG_SG_R", "0"), nil, "bad SMSG_SG_R"},
		{"r not a number", envOf("SMSG_SG_R", "two"), nil, "bad SMSG_SG_R"},
		{"fast 0", envOf("SMSG_SG_R", "2", "SMSG_SG_R_FAST", "0"), nil, "bad SMSG_SG_R_FAST"},
		{"Mbps 0", envOf("SMSG_SG_R", "2", "SMSG_SG_R_FAST", "6", "SMSG_SG_FAST_MBPS", "0"), nil, "bad SMSG_SG_FAST_MBPS"},
		{"fast without r", envOf("SMSG_SG_R_FAST", "6"), nil, "needs SMSG_SG_R"},
		{"Mbps without r", envOf("SMSG_SG_FAST_MBPS", "500"), nil, "needs SMSG_SG_R"},
		{"Mbps without fast", envOf("SMSG_SG_R", "2", "SMSG_SG_FAST_MBPS", "500"), nil, "needs it"},
	} {
		got, err := smallSGSeacastFromEnv(c.env)
		switch {
		case c.bad != "":
			if err == nil || !strings.Contains(err.Error(), c.bad) {
				t.Errorf("%s: %+v, %v; want an error naming %q", c.name, got, err, c.bad)
			}
		case err != nil || (got == nil) != (c.want == nil) || (got != nil && *got != *c.want):
			t.Errorf("%s: %+v, %v; want %+v", c.name, got, err, c.want)
		}
	}
}

// TestSmallSGSeacastCheck checks where the SEACAST row runs: beside the whole arm, without SMSG_SG_WOOF, on the
// aggregates alone (not with another kind, nor on the payload, the votes, the columns or the PTC alone), without
// SEGMENT_GOSSIP_PACE; and that without the row nothing is refused here.
func TestSmallSGSeacastCheck(t *testing.T) {
	sc := &smallSGSeacast{r: 2}
	agg := map[string]bool{"aggregates": true}
	none := envOf()
	paced := envOf("SEGMENT_GOSSIP_PACE", "16")
	alone := "runs the aggregates alone"
	for _, c := range []struct {
		name   string
		sc     *smallSGSeacast
		arm    string
		woof   bool
		kinds  map[string]bool
		getenv func(string) string
		bad    string
	}{
		{"the row", sc, "whole", false, agg, none, ""},
		{"no row, phase", nil, "phase", false, map[string]bool{"aggregates": true, "payload": true}, paced, ""},
		{"beside the phase arm", sc, "phase", false, agg, none, "the phase arm gives its own"},
		{"with WOOF", sc, "whole", true, agg, none, "one of them"},
		{"two kinds", sc, "whole", false, map[string]bool{"aggregates": true, "ptc": true}, none, alone},
		{"the payload alone", sc, "whole", false, map[string]bool{"payload": true}, none, alone},
		{"the votes alone", sc, "whole", false, map[string]bool{"votes": true}, none, alone},
		{"the columns alone", sc, "whole", false, map[string]bool{"columns": true}, none, alone},
		{"the PTC alone", sc, "whole", false, map[string]bool{"ptc": true}, none, alone},
		{"SEGMENT_GOSSIP_PACE", sc, "whole", false, agg, paced, "would pace the whole arm's router too"},
	} {
		err := smallSGSeacastCheck(c.sc, c.arm, c.woof, c.kinds, c.getenv)
		switch {
		case c.bad == "" && err != nil:
			t.Errorf("%s: refused (%v), want it to run", c.name, err)
		case c.bad != "" && (err == nil || !strings.Contains(err.Error(), c.bad)):
			t.Errorf("%s: %v, want a refusal naming %q", c.name, err, c.bad)
		}
	}
}

// TestSmallSGAggRuleFromEnv checks SMSG_SG_AGG_RULE: unset keeps the hold, off takes it away where the aggregates run
// on seacast-go, and off without them, off on sukunrt's package, or any other value, is refused.
func TestSmallSGAggRuleFromEnv(t *testing.T) {
	agg := map[string]bool{"aggregates": true, "votes": true}
	for _, c := range []struct {
		name  string
		env   func(string) string
		kinds map[string]bool
		sukun bool
		off   bool
		bad   string
	}{
		{"unset", envOf(), agg, false, false, ""},
		{"unset on sukunrt's package", envOf(), agg, true, false, ""},
		{"off", envOf("SMSG_SG_AGG_RULE", "off"), agg, false, true, ""},
		{"off without the aggregates", envOf("SMSG_SG_AGG_RULE", "off"), map[string]bool{"payload": true}, false, false, "needs the aggregates"},
		{"off on sukunrt's package", envOf("SMSG_SG_AGG_RULE", "off"), agg, true, false, "not on sukunrt's package"},
		{"on", envOf("SMSG_SG_AGG_RULE", "on"), agg, false, false, "bad SMSG_SG_AGG_RULE"},
	} {
		off, err := smallSGAggRuleFromEnv(c.env, c.kinds, c.sukun)
		switch {
		case c.bad != "":
			if err == nil || !strings.Contains(err.Error(), c.bad) {
				t.Errorf("%s: %v, %v; want an error naming %q", c.name, off, err, c.bad)
			}
		case err != nil || off != c.off:
			t.Errorf("%s: %v, %v; want %v", c.name, off, err, c.off)
		}
	}
}

// TestSmallSGSeacastDegree checks the row's degrees by uplink: the fast degree from the threshold up, r below it and
// without a fast degree.
func TestSmallSGSeacastDegree(t *testing.T) {
	sc := &smallSGSeacast{r: 2, rFast: 6, fastMbps: 500}
	for _, c := range []struct{ mbps, want int }{{10000, 6}, {500, 6}, {499, 2}, {50, 2}} {
		if got := sc.degree(c.mbps * simlibp2p.OneMbps); got != c.want {
			t.Errorf("at %d Mbps: degree %d, want %d", c.mbps, got, c.want)
		}
	}
	if got := (&smallSGSeacast{r: 3}).degree(10000 * simlibp2p.OneMbps); got != 3 {
		t.Errorf("without a fast degree, at 10000 Mbps: %d, want 3", got)
	}
}

// TestSmallSGSeacastOpts checks the row's node settings, as opts makes them for a slow and a fast node beside the
// whole arm (push degree 0 from the arm): the row's degrees as RNode and SourceR, relations off, and nothing of the
// WOOF preset (no SendOnce, no OneAskPerPeer, the seacast-go arm's window).
func TestSmallSGSeacastOpts(t *testing.T) {
	t.Setenv("SEGMENT_SG_SOURCE_R", "")
	const n = 2
	w := smallWorkload{kinds: []smallKind{{spec: smallKindSpec{name: "aggregates"}, sg: true}}}
	sg := &smallSG{cp: seacastgo.New(t, n, cell.SeacastGoEnvOf(t)), w: &w, n: n, born: make([]time.Time, n),
		offersOnly: make([]bool, n), cfgs: make([]waggle.Config, n), types: []seacast.TypeID{smallSGTypeAggregate},
		seacast: &smallSGSeacast{r: 2, rFast: 6, fastMbps: 500}, stripe: -1, fanIn: 1, aggs: make([]*smallSGAggregate, n)}
	sg.opts(0, 0, 50*simlibp2p.OneMbps)
	sg.opts(1, 0, 10000*simlibp2p.OneMbps)
	for i, want := range []int{2, 6} {
		nc, wc := sg.cfgs[i].Driver.Node, sg.cfgs[i].Driver.Writer
		if nc.RNode != want || nc.SourceR != want || nc.Relations || wc.SendOnce || nc.OneAskPerPeer || nc.Window != 200*time.Millisecond {
			t.Errorf("node %d: RNode %d, SourceR %d, relations %v, SendOnce %v, OneAskPerPeer %v, window %v; want %d, %d, false, false, false, 200ms",
				i, nc.RNode, nc.SourceR, nc.Relations, wc.SendOnce, nc.OneAskPerPeer, nc.Window, want, want)
		}
	}
}

// TestSmallSGSeacastKinds checks that the SEACAST row reads beside the whole arm on the aggregates alone, without
// SMSG_SG_WOOF, at the post's degrees, and that SMSG_SG_AGG_RULE=off reaches the config.
func TestSmallSGSeacastKinds(t *testing.T) {
	for k, v := range map[string]string{"SMSG_SG_KINDS": "aggregates", "SMSG_SG_R": "2", "SMSG_SG_R_FAST": "6", "SMSG_SG_GOSSIP_PACE": "16",
		"SMSG_SG_WOOF": "", "SEGMENT_STRUCTURED_IDS": "", "SEGMENT_WHOLE_PHASE_R": "", "SMSG_T0_KINDS": "", "SMSG_SG_FAST_MBPS": "",
		"SMSG_SG_AGG_RULE": "off"} {
		t.Setenv(k, v)
	}
	cfg := smallConfig{bg: []smallKindSpec{{name: "aggregates"}}}
	smallSGKindsFromEnv(t, &cfg, "whole")
	if cfg.sgWoof || cfg.sgSeacast == nil || *cfg.sgSeacast != (smallSGSeacast{r: 2, rFast: 6, fastMbps: 500}) || !cfg.sgKinds["aggregates"] ||
		cfg.sgPace != 16 || !cfg.sgAggRuleOff {
		t.Errorf("WOOF %v, row %+v, kinds %v, pace %d, rule off %v; want no WOOF, the post's degrees, the aggregates, 16 and true",
			cfg.sgWoof, cfg.sgSeacast, cfg.sgKinds, cfg.sgPace, cfg.sgAggRuleOff)
	}
}

// TestSmallSGSeacastSetup checks the row's setup line: "configured as SEACAST", the degrees and how many nodes push at
// each (by uplink, also when the two degrees are equal), the source's degree (an override only above 0), no relations
// and what that does, pq-silver's rule with and without its hold, and the node settings NodeConfig reads from the
// environment; and that the WOOF arm's line stays empty.
func TestSmallSGSeacastSetup(t *testing.T) {
	w := smallWorkload{kinds: []smallKind{{spec: smallKindSpec{name: "votes"}}, {spec: smallKindSpec{name: "aggregates"}, sg: true}}}
	sg := &smallSG{w: &w, aggs: make([]*smallSGAggregate, 3), seacast: &smallSGSeacast{r: 2, rFast: 6, fastMbps: 500}}
	uplinks := []int{10000 * simlibp2p.OneMbps, 50 * simlibp2p.OneMbps, 500 * simlibp2p.OneMbps}
	t.Setenv("SEGMENT_IHAVE_PARK_PROMISE_MS", "400")
	t.Setenv("SEGMENT_MAX_IHAVE_MESSAGES", "16830")
	t.Setenv("SEGMENT_IWANT_DISCIPLINE_MS", "")
	t.Setenv("SEGMENT_IHAVE_PARK_TTL_MS", "")
	sample := func() seacast.Config { return seacastgo.New(t, 1, cell.SeacastGoEnvOf(t)).NodeConfig(0, 0, 0) }
	for _, sourceR := range []string{"", "0"} {
		t.Setenv("SEGMENT_SG_SOURCE_R", sourceR)
		got := sg.seacastSetup(uplinks, sample())
		for _, want := range []string{"seacast-go configured as SEACAST on the aggregates beside the whole arm: ",
			"push degree 2 (SMSG_SG_R), 6 at an uplink of at least 500 Mbps (SMSG_SG_R_FAST, SMSG_SG_FAST_MBPS): 2 nodes at 6, 1 at 2; ",
			"a source pushes at its node's degree (no SEGMENT_SG_SOURCE_R above 0); ", "no relations (the binding's lone type",
			"so a relay pushes each chunk to as many of its links as its degree and offers it to the others, a node's heartbeat " +
				"gossips to no link, and a source's pool is every link; ",
			"; pq-silver's rule attached; ",
			"ask window 200ms, promise 400ms, park TTL 30s, IHAVE limit 16830 a heartbeat (SEGMENT_IWANT_DISCIPLINE_MS, "} {
			if !strings.Contains(got, want) {
				t.Errorf("SEGMENT_SG_SOURCE_R %q: the setup line has no %q:\n%s", sourceR, want, got)
			}
		}
	}
	t.Setenv("SEGMENT_SG_SOURCE_R", "4")
	if got := sg.seacastSetup(uplinks, sample()); !strings.Contains(got, "a source pushes at 4 (SEGMENT_SG_SOURCE_R)") {
		t.Errorf("with SEGMENT_SG_SOURCE_R=4: %s", got)
	}
	noHold := &smallSG{w: &w, aggs: sg.aggs, aggNoHold: true, seacast: sg.seacast}
	if got := noHold.seacastSetup(uplinks, seacast.Config{}); !strings.Contains(got, "; pq-silver's rule attached without its hold (SMSG_SG_AGG_RULE=off: ") {
		t.Errorf("SMSG_SG_AGG_RULE=off: the setup line doesn't say the rule holds nothing:\n%s", got)
	}
	same := &smallSG{w: &w, aggs: sg.aggs, seacast: &smallSGSeacast{r: 2, rFast: 2, fastMbps: 500}}
	if got := same.seacastSetup(uplinks, seacast.Config{}); !strings.Contains(got, ": 2 nodes at 2, 1 at 2; ") {
		t.Errorf("equal degrees: the fast nodes are not counted by uplink:\n%s", got)
	}
	if l := sg.woofSetup(); l != "" {
		t.Errorf("the WOOF arm's line beside the row: %q, want none", l)
	}
	if l := (&smallSG{}).seacastSetup(uplinks, seacast.Config{}); l != "" {
		t.Errorf("without the row: %q, want none", l)
	}
}
