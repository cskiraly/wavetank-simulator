// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

import (
	"bytes"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/arm/seacastgo"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/consensus"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/require"
)

// The WOOF arm beside the gs arm: SMSG_SG_KINDS beside SEGMENT_ARMS=whole, with Prysm's message ids, the WOOF arm
// alone, and the kinds' frames prefixed whatever the ids.

// TestSmallSGArmCheck checks which arms SMSG_SG_KINDS runs beside: the phase arm with structured ids, as before, and
// the whole arm without them, as stock gossipsub, with the WOOF arm or the SEACAST row (SMSG_SG_R).
func TestSmallSGArmCheck(t *testing.T) {
	for _, c := range []struct {
		name string
		arm  string
		env  map[string]string
		woof bool
		bad  string // a piece of the refusal, "" for none
	}{
		{"phase with ids", "phase", map[string]string{"SEGMENT_STRUCTURED_IDS": "1"}, false, ""},
		{"phase with ids, WOOF", "phase", map[string]string{"SEGMENT_STRUCTURED_IDS": "1"}, true, ""},
		{"phase without ids", "phase", nil, true, "beside the phase arm needs SEGMENT_STRUCTURED_IDS"},
		{"whole, WOOF", "whole", nil, true, ""},
		{"whole with ids", "whole", map[string]string{"SEGMENT_STRUCTURED_IDS": "1"}, true, "unset SEGMENT_STRUCTURED_IDS"},
		{"whole without WOOF", "whole", nil, false, "the WOOF arm (SMSG_SG_WOOF=1) or the SEACAST row (SMSG_SG_R)"},
		{"whole, the SEACAST row", "whole", map[string]string{"SMSG_SG_R": "2"}, false, ""},
		{"whole with phase forwarding", "whole", map[string]string{"SEGMENT_WHOLE_PHASE_R": "2"}, true, "not with SEGMENT_WHOLE_PHASE_R"},
		{"whole with tier 0+", "whole", map[string]string{"SMSG_T0_KINDS": "payload"}, true, "not with SMSG_T0_KINDS"},
		{"another arm", "segmented", map[string]string{"SEGMENT_STRUCTURED_IDS": "1"}, true, "not segmented"},
	} {
		err := smallSGArmCheck(func(k string) string { return c.env[k] }, c.arm, c.woof)
		switch {
		case c.bad == "" && err != nil:
			t.Errorf("%s: refused (%v), want it to run", c.name, err)
		case c.bad != "" && (err == nil || !strings.Contains(err.Error(), c.bad)):
			t.Errorf("%s: %v, want a refusal naming %q", c.name, err, c.bad)
		}
	}
}

// TestSmallSGWholeKinds checks that the WOOF arm's line reads beside the whole arm without structured ids, with
// SMSG_SG_GOSSIP_PACE as the nodes' pace.
func TestSmallSGWholeKinds(t *testing.T) {
	for k, v := range map[string]string{"SMSG_SG_KINDS": "aggregates", "SMSG_SG_WOOF": "1", "SMSG_SG_GOSSIP_PACE": "16",
		"SEGMENT_STRUCTURED_IDS": "", "SEGMENT_WHOLE_PHASE_R": "", "SMSG_T0_KINDS": ""} {
		t.Setenv(k, v)
	}
	cfg := smallConfig{bg: []smallKindSpec{{name: "aggregates"}}}
	smallSGKindsFromEnv(t, &cfg, "whole")
	if !cfg.sgWoof || len(cfg.sgKinds) != 1 || !cfg.sgKinds["aggregates"] || cfg.sgPace != 16 {
		t.Fatalf("beside the whole arm: WOOF %v, kinds %v, pace %d; want WOOF, the aggregates alone and 16",
			cfg.sgWoof, cfg.sgKinds, cfg.sgPace)
	}
}

// TestSmallSGWholePrefix checks the kinds' frames without structured ids: each of the WOOF shape's 64 frames carries
// the prefix its chunk's group and index come from when the cut is told to put it on, and none when it isn't. The
// builders keep every other cut's bytes: cell.SegmentedArm and cell.CodedArm give what their prefixed forms give at the
// cell's rule, with structured ids and without.
func TestSmallSGWholePrefix(t *testing.T) {
	t.Setenv("SEGMENT_STRUCTURED_IDS", "")
	t.Setenv("SEGMENT_RS_CODE", "leo8")
	slot := consensus.Slot(10000)
	wp := network.HighEntropyPayload(266240, 7)

	arm := cell.ShapedArm(t, wp, slot, smallSGWoofShape, true)
	var g seacast.GroupID
	for i, f := range arm.Msgs {
		ch, err := cell.SeacastGoChunk(f, seacastgo.EncodingRaw)
		require.NoError(t, err)
		if i == 0 {
			g = ch.Group
		}
		if ch.Group != g || int(ch.Index) != i {
			t.Fatalf("frame %d is chunk %d of %v, want chunk %d of %v", i, ch.Index, ch.Group, i, g)
		}
	}
	if len(arm.Msgs) != smallSGWoofChunks {
		t.Fatalf("the WOOF cut gives %d frames, want %d", len(arm.Msgs), smallSGWoofChunks)
	}
	bare := cell.ShapedArm(t, wp, slot, smallSGWoofShape, false)
	if _, err := cell.SeacastGoChunk(bare.Msgs[0], seacastgo.EncodingRaw); err == nil {
		t.Fatal("a frame cut without the prefix parses as a chunk, want no prefix")
	}
	if got, want := len(arm.Msgs[0])-len(bare.Msgs[0]), 0; got <= want {
		t.Fatalf("the prefixed frame is %d B longer than the bare one, want more than %d", got, want)
	}
	// A coded shape, as the kinds of SMSG_SG_KINDS other than the WOOF arm's have: every frame, parity included.
	coded := cell.ShapedArm(t, wp, slot, cell.GroupShape{K: 17, Parity: 17}, true)
	for i, f := range coded.Msgs {
		ch, err := cell.SeacastGoChunk(f, seacastgo.EncodingRaw)
		require.NoError(t, err)
		if int(ch.Index) != i {
			t.Fatalf("coded frame %d is chunk %d", i, ch.Index)
		}
	}
	if _, err := cell.SeacastGoChunk(cell.ShapedArm(t, wp, slot, cell.GroupShape{K: 17, Parity: 17}, false).Msgs[0], seacastgo.EncodingRaw); err == nil {
		t.Fatal("a coded frame cut without the prefix parses as a chunk, want no prefix")
	}

	same := func(name string, a, b cell.WireArm) {
		t.Helper()
		if len(a.Msgs) != len(b.Msgs) {
			t.Fatalf("%s: %d frames and %d", name, len(a.Msgs), len(b.Msgs))
		}
		for i := range a.Msgs {
			if !bytes.Equal(a.Msgs[i], b.Msgs[i]) {
				t.Fatalf("%s: frame %d differs", name, i)
			}
		}
	}
	// The cell's other cuts: their frames carry the prefix exactly when the cell's ids are structured, read by the
	// prefix's own parser rather than by comparing one builder with itself, and match the Prefixed forms at that flag.
	// A prefixed frame names its own index and the cut's one group; a bare frame has no prefix at all, not a prefix
	// the parser refuses (one whose index is not the segment's).
	prefixed := func(name string, a cell.WireArm, want bool) {
		t.Helper()
		var g seacast.GroupID
		for i, f := range a.Msgs {
			ch, err := cell.SeacastGoChunk(f, seacastgo.EncodingRaw)
			switch {
			case !want:
				if err == nil || !strings.HasPrefix(err.Error(), "no structured prefix") {
					t.Fatalf("%s: frame %d: %v, want no structured prefix", name, i, err)
				}
			case err != nil:
				t.Fatalf("%s: frame %d: %v, want a prefixed chunk", name, i, err)
			default:
				if i == 0 {
					g = ch.Group
				}
				if int(ch.Index) != i || ch.Group != g {
					t.Fatalf("%s: frame %d is chunk %d of %v, want chunk %d of %v", name, i, ch.Index, ch.Group, i, g)
				}
			}
		}
	}
	const unit = 4160
	for _, ids := range []string{"", "1"} {
		t.Setenv("SEGMENT_STRUCTURED_IDS", ids)
		on := ids != ""
		seg, cod := cell.SegmentedArm(t, wp, unit, slot), cell.CodedArm(t, wp, unit, 64, slot)
		prefixed("segmentedArm with ids "+ids, seg, on)
		prefixed("codedArm with ids "+ids, cod, on)
		same("segmentedArm with ids "+ids, seg, cell.SegmentedArmPrefixed(t, wp, unit, slot, on))
		same("codedArm with ids "+ids, cod, cell.CodedArmPrefixed(t, wp, unit, 64, slot, on))
	}
}

// TestSmallCutPrefix checks the workload's rule for a background kind's cut (buildSmallWorkload's branch for
// w.kinds[c].sg; a kind sent whole is never cut): a kind of SMSG_SG_KINDS has the prefix whatever the ids, any other
// kind with structured ids only. That the branch calls the rule is the wiring cell's to check: a mutant whose cut
// ignores cutPrefix fails it.
func TestSmallCutPrefix(t *testing.T) {
	for _, c := range []struct {
		ids       string
		sg, other bool
	}{{"", true, false}, {"1", true, true}} {
		t.Setenv("SEGMENT_STRUCTURED_IDS", c.ids)
		if got := (smallKind{sg: true}).cutPrefix(); got != c.sg {
			t.Errorf("ids %q: a kind of SMSG_SG_KINDS has the prefix %v, want %v", c.ids, got, c.sg)
		}
		if got := (smallKind{}).cutPrefix(); got != c.other {
			t.Errorf("ids %q: a kind outside SMSG_SG_KINDS has the prefix %v, want %v", c.ids, got, c.other)
		}
	}
}

// TestSmallSGBeatPad checks setup's pad: the wait to the next whole heartbeat, and setup's waits with it a whole
// number of the routers' heartbeats: 17 s and 500 ms, 25 heartbeats of 700 ms.
func TestSmallSGBeatPad(t *testing.T) {
	ms := time.Millisecond
	for _, c := range []struct{ d, hb, pad time.Duration }{
		{17000 * ms, 700 * ms, 500 * ms}, {700 * ms, 700 * ms, 0}, {0, 700 * ms, 0}, {701 * ms, 700 * ms, 699 * ms},
		{1, time.Second, time.Second - 1},
	} {
		if got := smallSGBeatPad(c.d, c.hb); got != c.pad {
			t.Errorf("the pad of %v at a heartbeat of %v is %v, want %v", c.d, c.hb, got, c.pad)
		}
	}
	hb := gossipsub.MeshParams().HeartbeatInterval
	if hb != 700*ms || smallSGSetupWaits != 17*time.Second {
		t.Fatalf("the routers' heartbeat is %v and setup's waits %v; the case below wants 700ms and 17s", hb, smallSGSetupWaits)
	}
	if total := smallSGSetupWaits + smallSGBeatPad(smallSGSetupWaits, hb); total%hb != 0 || total/hb != 25 {
		t.Errorf("setup with its pad takes %v, %v heartbeats of %v; want 25 whole ones", total, float64(total)/float64(hb), hb)
	}
}

// TestBubbleClock checks that a synctest bubble's clock reads 0 at its start, which the cell's lines count from.
func TestBubbleClock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if got := bubbleClock(time.Now()); got != 0 {
			t.Fatalf("a bubble starts at %v on bubbleClock, want 0", got)
		}
		time.Sleep(1500 * time.Millisecond)
		if got := bubbleClock(time.Now()); got != 1500*time.Millisecond {
			t.Fatalf("after 1.5 s the bubble's clock reads %v", got)
		}
	})
}

// TestSmallSGPaceCheck checks SMSG_SG_GOSSIP_PACE's bound: a tick of at least a nanosecond.
func TestSmallSGPaceCheck(t *testing.T) {
	hb := 700 * time.Millisecond
	for _, c := range []struct {
		k      int
		refuse bool
	}{{0, false}, {1, false}, {16, false}, {700000000, false}, {700000001, true}, {1 << 40, true}} {
		if err := smallSGPaceCheck(c.k, hb); (err != nil) != c.refuse {
			t.Errorf("SMSG_SG_GOSSIP_PACE %d at %v: %v, want refused %v", c.k, hb, err, c.refuse)
		}
	}
}

// TestSmallSGNewPace checks that newSmallSG takes the cell's SMSG_SG_GOSSIP_PACE into the nodes' pace before any
// node's settings read it, and keeps SEGMENT_GOSSIP_PACE's without it.
func TestSmallSGNewPace(t *testing.T) {
	for _, c := range []struct {
		segment string
		sg      int
		pace    int
		from    string
	}{{"", 16, 16, "SMSG_SG_GOSSIP_PACE"}, {"4", 16, 16, "SMSG_SG_GOSSIP_PACE"}, {"4", 0, 4, "SEGMENT_GOSSIP_PACE"}, {"", 0, 0, ""}} {
		t.Setenv("SEGMENT_GOSSIP_PACE", c.segment)
		cfg := smallConfig{sgKinds: map[string]bool{"block": true}, sgPace: c.sg}
		sg := newSmallSG(t, cfg, &smallWorkload{kinds: []smallKind{{}}}, &smallRecords{}, nil, nil, 2, 1, 1)
		if sg.cp.Pace != c.pace || sg.paceFrom != c.from {
			t.Errorf("SEGMENT_GOSSIP_PACE %q, SMSG_SG_GOSSIP_PACE %d: pace %d from %q, want %d from %q", c.segment, c.sg,
				sg.cp.Pace, sg.paceFrom, c.pace, c.from)
		}
	}
}

// TestSmallSGFirstBeat checks each seacast-go node's first beat after its router was made: on the grid of the
// library's initial delay under the default and lockstep, and of the phase drawn for the node under random-last.
func TestSmallSGFirstBeat(t *testing.T) {
	const seed = 5
	mp := gossipsub.MeshParams()
	hb := mp.HeartbeatInterval
	for _, c := range []struct {
		phase string
		drawn bool
	}{{"", false}, {"random", false}, {"lockstep", false}, {"random-last", true}} {
		t.Setenv("SEGMENT_HEARTBEAT_PHASE", c.phase)
		synctest.Test(t, func(t *testing.T) {
			// Node 1's router is made 230 ms after node 0's, off its grid, so that a beat on another node's grid fails.
			born := []time.Time{time.Now(), time.Now().Add(230 * time.Millisecond)}
			sg := &smallSG{cp: &cell.SeacastGoPath{HB: hb}, seed: seed, born: born}
			time.Sleep(3*hb + 300*time.Millisecond) // setup starts after the routers were made
			now := time.Now()
			for i := range 2 {
				delay := mp.HeartbeatInitialDelay
				if c.drawn {
					delay = network.HeartbeatPhase(i, seed, hb)
					if delay%hb == mp.HeartbeatInitialDelay%hb {
						t.Fatalf("node %d's drawn phase is the library's delay; pick another seed", i)
					}
				}
				first := sg.firstBeat(i)
				if first.Before(now) || !first.Before(now.Add(hb)) || (first.Sub(born[i])-delay)%hb != 0 {
					t.Errorf("SEGMENT_HEARTBEAT_PHASE %q: node %d's first beat %v after its router, want the first after %v "+
						"on the grid of %v", c.phase, i, first.Sub(born[i]), now.Sub(born[i]), delay)
				}
			}
		})
	}
}

// TestSmallSGPace checks the nodes' pace and its line: SMSG_SG_GOSSIP_PACE's over SEGMENT_GOSSIP_PACE's, which stays
// when the former is unset; none when neither is set. The line names the pace's knob, and says the frames carry the
// prefix alone when the cell's ids are Prysm's.
func TestSmallSGPace(t *testing.T) {
	t.Setenv("SEGMENT_STRUCTURED_IDS", "")
	for _, c := range []struct {
		segment, sg int
		pace        int
		line        string
	}{
		{0, 0, 0, "gossip unpaced, a beat a heartbeat"},
		{16, 0, 16, "gossip paced at 16 ticks a heartbeat (SEGMENT_GOSSIP_PACE)"},
		{0, 16, 16, "gossip paced at 16 ticks a heartbeat (SMSG_SG_GOSSIP_PACE)"},
		{4, 16, 16, "gossip paced at 16 ticks a heartbeat (SMSG_SG_GOSSIP_PACE)"},
	} {
		sg := &smallSG{cp: &cell.SeacastGoPath{Pace: c.segment}, w: &smallWorkload{}}
		sg.setPace(c.sg)
		line := sg.kindsLine()
		if sg.cp.Pace != c.pace || !strings.Contains(line, c.line) {
			t.Errorf("SEGMENT_GOSSIP_PACE %d, SMSG_SG_GOSSIP_PACE %d: pace %d, line %q; want %d and %q", c.segment, c.sg,
				sg.cp.Pace, line, c.pace, c.line)
		}
		if !strings.Contains(line, "the prefix alone: the cell's message ids are Prysm's") {
			t.Errorf("without structured ids the line is %q, want it to say the frames carry the prefix alone", line)
		}
	}
}

// TestSmallSGBeatWords checks that the kinds' line says when the seacast-go nodes beat against their routers under
// each SEGMENT_HEARTBEAT_PHASE: in lockstep under the default, while the routers beat at drawn phases (firstBeat).
func TestSmallSGBeatWords(t *testing.T) {
	for v, want := range map[string]string{
		"":            "its heartbeat in lockstep with every other seacast-go node",
		"random":      "while each router beats at the phase drawn for its node",
		"lockstep":    "its heartbeat on its router's grid, every node's at one phase",
		"random-last": "while the routers beat in lockstep",
	} {
		t.Setenv("SEGMENT_HEARTBEAT_PHASE", v)
		sg := &smallSG{cp: &cell.SeacastGoPath{}, w: &smallWorkload{}}
		if line := sg.kindsLine(); !strings.Contains(line, want) {
			t.Errorf("SEGMENT_HEARTBEAT_PHASE %q: the line is %q, want it to say %q", v, line, want)
		}
	}
}
