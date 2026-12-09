// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package harness

// The payload cell as the environment describes it, and its variant at one operating point. Factored
// out of TestQ6RealisticMesh so the Shadow node (shadow_node_test.go), the star and known-answer
// cells build the same wire forms from the same knobs as the in-process driver.

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/arm/seacastgo"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/consensus"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/segments"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
	"github.com/golang/snappy"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
)

// q6Cell is what the environment says about a payload cell: the arms, the knobs of variant A (segments
// on one shared topic) and the wire
// forms of the payload.
type q6Cell struct {
	// Fields are ordered widest-first: nogo's maligned check rejects the natural grouping.
	arms           []string
	phaseR         int
	phaseRFast     int
	phaseRFastMbps int
	payloadLen     int
	unit           int // the segment size the segmented arms were cut at
	segs           wireArm
	whole          wireArm
	warmSegs       wireArm
	warmWhole      wireArm
	stopPull       bool
	pair           *pairState
	das            *dasConfig
	buildJoint     func(t *testing.T, m int) (wireArm, int)
	build          func(t *testing.T, m int) (whole, segs wireArm, unit int)
	segment        func(t *testing.T, wirePayload []byte, slot consensus.Slot) (wireArm, int)
	segmentOne     func(t *testing.T, wirePayload []byte, slot consensus.Slot, prefix bool) wireArm
	segmentShaped  func(t *testing.T, wirePayload []byte, slot consensus.Slot, shape groupShape, prefix bool) wireArm
}

// groupShape is one kind's group under SMSG_SEG_SHAPES: k data chunks and parity coded ones.
type groupShape struct{ k, parity int }

func (s groupShape) String() string { return fmt.Sprintf("%d+%d", s.k, s.parity) }

// shapedArm cuts a wire payload (compressed already, if the cell compresses first) into exactly
// shape.k data chunks, each ceil(len / k) bytes, the last shorter, and shape.parity Reed-Solomon
// ones (SEGMENT_RS_CODE) if more than 0. The unit follows the payload's own length, so a payload
// that compression grew by a few bytes keeps its K. A payload too short for k chunks of one
// unit fails the test: its group would have fewer. Each frame carries its structured prefix if
// prefix is set (workload.PutPrefixes), whatever the cell's ids.
func shapedArm(t *testing.T, wirePayload []byte, slot consensus.Slot, shape groupShape, prefix bool) wireArm {
	t.Helper()
	unit := (len(wirePayload) + shape.k - 1) / shape.k
	var arm wireArm
	if shape.parity > 0 {
		arm = codedArmPrefixed(t, wirePayload, unit, shape.parity, slot, prefix)
	} else {
		arm = segmentedArmPrefixed(t, wirePayload, unit, slot, prefix)
	}
	if len(arm.msgs) != shape.k+shape.parity || arm.completeAt() != shape.k {
		t.Fatalf("a %d B payload cut %s: %d frames completing at %d", len(wirePayload), shape, len(arm.msgs), arm.completeAt())
	}
	return arm
}

// oldForkKnobs are the knobs of the simulator's Prysm checkout that set the old pubsub fork's
// mechanisms, which aren't in Wavetank: the phase forwarding and its policies,
// the HAVE bitmaps and their dispatch, the request gate's prediction, the tail hedge, group push,
// the source's push degree, quota, pace and connections, disclosure and dilution, the link filter,
// the fewest-holders selection, the hose, paced gossip, the IWANT discipline, the offer table and
// the commitment park, the v0.5 rules, the rebuilt frames, the queue pruning, dispatch credits,
// rarest-first pull, the rarity drain, the pull budget, control coalescing, old SEACAST's paths, the
// source privacy cards, and the reports that read the old fork's dispatch ledger (the delay split)
// or the overlap pool. A whole-arm cell that set one would run differently from its Prysm
// twin, so refuseOldForkKnobs fails it. The phase arm's lines set several, where they act on
// nothing (every message on seacast-go), so the phase arm doesn't read them.
var oldForkKnobs = []string{
	"SEGMENT_WHOLE_PHASE_R", "SEGMENT_PHASE_FIXED_BUDGET", "SEGMENT_PHASE_ANNOUNCE_HOLDERS", "SEGMENT_PHASE_SEL",
	"SEGMENT_PHASE_SEL_BACKLOG_BYTES", "SEGMENT_PHASE_SEL_GUARD_MS", "SEGMENT_PHASE_SEL_TOLERANT", "SEGMENT_PHASE_MESHLESS",
	"SEGMENT_PHASE_SRC", "SEGMENT_A_PHASE_R_SOURCE", "SEGMENT_A_PHASE_R_SOURCE_QUOTA", "SEGMENT_A_PHASE_SRC_OFFER_PACE_MS",
	"SEGMENT_A_PHASE_SRC_CONNS", "SEGMENT_HAVE_BITMAP", "SEGMENT_HAVE_COMPLETE", "SEGMENT_HAVE_DISPATCH",
	"SEGMENT_HAVE_PROJECT", "SEGMENT_HAVE_RAREST", "SEGMENT_HAVE_PREDICT_MS", "SEGMENT_HAVE_PREDICT_PEER",
	"SEGMENT_HAVE_PAIR_ORDER", "SEGMENT_SRC_HAVE", "SEGMENT_ORIGIN_HAVE", "SEGMENT_LINK_DISCLOSE", "SEGMENT_STOP_PULL_H",
	"SEGMENT_TAIL_HEDGE_K", "SEGMENT_TAIL_BOUNDS", "SEGMENT_TAIL_SCHEDULE", "SEGMENT_GROUP_PUSH",
	"SEGMENT_GROUP_PUSH_PROJECT", "SEGMENT_LINK_MOD", "SEGMENT_LINK_ENFORCE", "SEGMENT_HOSE", "SEGMENT_GOSSIP_PACE",
	"SEGMENT_GOSSIP_PACE_HOSE", "SEGMENT_IWANT_DISCIPLINE_MS", "SEGMENT_OFFER_TABLE", "SEGMENT_OFFER_PER_PEER",
	"SEGMENT_IHAVE_PARK", "SEGMENT_V05", "SEGMENT_REBUILT", "SEGMENT_IDW_PRUNE", "SEGMENT_DISPATCH_CREDITS",
	"SEGMENT_DISPATCH_CREDITS_SOURCE", "SEGMENT_RAREST_FIRST", "SEGMENT_RARITY_DRAIN", "SEGMENT_PULL_BUDGET",
	"SEGMENT_CONTROL_COALESCE", "SEGMENT_SEACAST", "SEGMENT_SEACAST_PAYLOAD", "SEGMENT_SRC_STEM", "SEGMENT_SRC_ROUTES",
	"SEGMENT_SRC_STAGGER", "SEGMENT_PUBLISH_REPLAY", "SEGMENT_SRC_ADMIT", "SEGMENT_SPY_TRACE", "SEGMENT_DELAY_SPLIT",
	"SEGMENT_OVERLAP",
}

// refuseOldForkKnobs fails a whole-arm cell that sets one of oldForkKnobs.
func refuseOldForkKnobs(t *testing.T) {
	t.Helper()
	for _, k := range oldForkKnobs {
		if scenario.Getenv(k) != "" {
			t.Fatalf("%s is not in Wavetank: it sets a mechanism of the old pubsub fork, which stays in the simulator's Prysm checkout", k)
		}
	}
}

// q6CellFromEnv reads the cell's arms, knobs and payload from the environment and builds the wire
// forms.
func q6CellFromEnv(t *testing.T) q6Cell {
	t.Helper()
	var c q6Cell
	// Which arms to run. "phase" is variant A over the forked gossipsub's phase forwarding
	// (WithPhaseForwarding): push max(0, r - IDONTWANT-holders) mesh peers, immediate IHAVE
	// to the rest. r comes from SEGMENT_A_PHASE_R (default 2).
	// In Wavetank the default is the whole arm alone, and the segmented arm is refused: the segment
	// arms stay in the simulator's Prysm checkout (decision (b)), whose default was both.
	c.arms = []string{"whole"}
	if v := scenario.Getenv("SEGMENT_ARMS"); v != "" {
		c.arms = nil
		for _, f := range strings.Split(v, ",") {
			f = strings.TrimSpace(f)
			switch f {
			case "whole", "phase":
				c.arms = append(c.arms, f)
			case "segmented":
				t.Fatal("SEGMENT_ARMS=segmented is not in Wavetank: the segment arms stay in the simulator's Prysm checkout")
			default:
				t.Fatalf("bad SEGMENT_ARMS entry %q", f)
			}
		}
	}
	if slices.Contains(c.arms, "whole") {
		refuseOldForkKnobs(t)
	}
	c.phaseR = 2
	if v := scenario.Getenv("SEGMENT_A_PHASE_R"); v != "" {
		k, err := strconv.Atoi(v)
		if err != nil || k < 0 {
			t.Fatalf("bad SEGMENT_A_PHASE_R %q", v)
		}
		c.phaseR = k // 0 = gossipsub-native pull-only: announce everything, push nothing.
	}
	// SEGMENT_STOP_PULL: the harness's side of the decline-on-complete gate (stopPullGate), whose
	// state the watchers keep. The gate itself was the old pubsub fork's request gate
	// (WithRequestGate), which isn't in Wavetank, so nothing is declined; the phase arm's cells, the
	// only ones whose lines set it, carry the payload on seacast-go, where the router's gate never
	// saw it. Structured ids are required as before.
	c.stopPull = scenario.Getenv("SEGMENT_STOP_PULL") != ""
	if c.stopPull && !cell.StructuredIDs() {
		t.Fatal("SEGMENT_STOP_PULL requires SEGMENT_STRUCTURED_IDS")
	}
	// SEGMENT_A_PHASE_R_FAST=<r>: relays whose own configured uplink is at least
	// SEGMENT_A_PHASE_R_FAST_MBPS (default 500) push at r instead of SEGMENT_A_PHASE_R.
	if v := scenario.Getenv("SEGMENT_A_PHASE_R_FAST"); v != "" {
		r, err := strconv.Atoi(v)
		if err != nil || r < 1 {
			t.Fatalf("bad SEGMENT_A_PHASE_R_FAST %q (want r >= 1)", v)
		}
		c.phaseRFast, c.phaseRFastMbps = r, 500
		if m := scenario.Getenv("SEGMENT_A_PHASE_R_FAST_MBPS"); m != "" {
			if c.phaseRFastMbps, err = strconv.Atoi(m); err != nil || c.phaseRFastMbps < 1 {
				t.Fatalf("bad SEGMENT_A_PHASE_R_FAST_MBPS %q", m)
			}
		}
	}
	// The old pubsub fork's other knobs here (the whole arm on phase forwarding, the HAVE bitmaps'
	// completion, projection, prediction and pair order, the predictive gate, the tail hedge,
	// group-completion push, the source's push degree, quota and offer pace, link disclosure and
	// dilution, the link filter, the source's connections, the fewest-holders selection and the hose)
	// aren't in Wavetank: refuseOldForkKnobs refuses them on the whole arm, and on the phase arm,
	// which runs only as the seacast-go cells' base, they are not read.
	// Payload size is fixed at 1 MiB by default; the knob exists to find where whole-message
	// diffusion crosses the deadline, which sets how urgent segmentation is.
	c.payloadLen = 1 << 20
	if v := scenario.Getenv("SEGMENT_PAYLOAD_BYTES"); v != "" {
		k, err := strconv.Atoi(v)
		if err != nil || k <= 0 {
			t.Fatalf("bad SEGMENT_PAYLOAD_BYTES %q: %v", v, err)
		}
		c.payloadLen = k
	}
	// SEGMENT_COMPRESS_FIRST snappy-compresses the payload before it is segmented and coded, so
	// parity is computed over compressed bytes and no shard is compressible on the wire (the
	// gossip encoder still runs, as in production). SEGMENT_FIXED_COUNT=K sizes the segments to
	// give exactly K of them whatever the length being segmented. Completion counts distinct
	// messages, so the receiving side is unchanged; the whole-message arm keeps the raw payload.
	compress := scenario.Getenv("SEGMENT_COMPRESS_FIRST") != ""
	// The segmented forms are built only when an arm uses them: a whole-message cell has no
	// unit, and under SEGMENT_STRICT an unset unit is a failure.
	needSegs := scenario.Getenv("SEGMENT_WARMUP") != ""
	for _, a := range c.arms {
		if a != "whole" {
			needSegs = true
		}
	}
	fixedK, parity := 0, 0
	if v := scenario.Getenv("SEGMENT_FIXED_COUNT"); v != "" && needSegs {
		k, err := strconv.Atoi(v)
		if err != nil || k <= 0 {
			t.Fatalf("bad SEGMENT_FIXED_COUNT %q", v)
		}
		fixedK = k
	}
	if v := scenario.Getenv("SEGMENT_PARITY"); v != "" && needSegs {
		// Reed-Solomon coded gossip messages: K+parity on the wire, any K completing a node.
		par, err := strconv.Atoi(v)
		if err != nil || par <= 0 {
			t.Fatalf("bad SEGMENT_PARITY %q", v)
		}
		parity = par
	}
	// SEGMENT_RS_CODE is checked whether or not this cell codes anything, and a cell that sets it
	// and builds no coded group fails: its tag would name a code it did not run. The line is
	// printed only with the knob set: without it the cell is, and logs, what it was before the
	// knob existed.
	if code, name := rsCodeFromEnv(t); scenario.Getenv("SEGMENT_RS_CODE") != "" {
		if parity == 0 {
			t.Fatalf("SEGMENT_RS_CODE=%s needs a coded group (a segmented arm and SEGMENT_PARITY)", name)
		}
		t.Logf("coded groups: Reed-Solomon code %s (descriptor version %d, at most %d chunks a group)", name, code, workload.RSCodeMaxChunks(code))
	}
	// segment cuts a wire payload (compressed already, if the cell compresses first) into the
	// segmented arms' frames and gives their segment size: K = SEGMENT_FIXED_COUNT frames, else
	// SEGMENT_SIZE_BYTES ones, coded with SEGMENT_PARITY parity frames if set. build uses it for
	// every message; TestSmallMessages for each of its own.
	segment := func(t *testing.T, wirePayload []byte, slot consensus.Slot) (wireArm, int) {
		var unit int
		if fixedK > 0 {
			unit = (len(wirePayload) + fixedK - 1) / fixedK
		} else {
			unit = cell.SegmentSizeBytes(t)
		}
		if parity > 0 {
			return codedArm(t, wirePayload, unit, parity, slot), unit
		}
		return segmentedArm(t, wirePayload, unit, slot), unit
	}
	c.segment = segment
	// segmentOne cuts a wire payload into one uncoded chunk, the phase arm's shape at
	// SEGMENT_FIXED_COUNT=1, whatever this cell's cut: TestSmallMessages' votes on seacast-go
	// (SMSG_SG_KINDS with votes). Both put each frame's structured prefix on it if
	// prefix is set, whatever the cell's ids: SMSG_SG_KINDS' frames, whose group seacast-go reads
	// from it, need it beside the whole arm too.
	c.segmentOne = func(t *testing.T, wirePayload []byte, slot consensus.Slot, prefix bool) wireArm {
		return segmentedArmPrefixed(t, wirePayload, len(wirePayload), slot, prefix)
	}
	// segmentShaped cuts a wire payload to a shape of its own, whatever this cell's cut:
	// TestSmallMessages' kinds under SMSG_SEG_SHAPES.
	c.segmentShaped = func(t *testing.T, wirePayload []byte, slot consensus.Slot, shape groupShape, prefix bool) wireArm {
		return shapedArm(t, wirePayload, slot, shape, prefix)
	}
	// build makes message m's wire forms and its segment size. Message 1 is the single-message
	// cell's payload; each later message of a multi-message cell has its own content and slot,
	// so the seen cache and the HAVE bitmaps treat it as new.
	c.build = func(t *testing.T, m int) (whole, segs wireArm, unit int) {
		seed, slot := uint64(11), consensus.Slot(2048)
		if m > 1 {
			seed, slot = uint64(1000+m), consensus.Slot(4096+m) // lint:ignore uintcast -- m is a small positive message number.
		}
		payload := mainnetLikePayload(c.payloadLen, seed)
		whole = wholeArm(t, payload)
		if !needSegs {
			return whole, wireArm{}, 0
		}
		wirePayload := payload
		if compress {
			wirePayload = snappy.Encode(nil, payload)
		}
		segs, unit = segment(t, wirePayload, slot)
		return whole, segs, unit
	}
	// buildJoint codes message m's pair as one group (SEGMENT_PAIR=joint): a and b compressed
	// apart, a padded to a whole number of frames, then K = 2·fixedK systematic frames (a's first)
	// and 2·parity parity frames over both. ka is a's systematic frame count.
	c.buildJoint = func(t *testing.T, m int) (wireArm, int) {
		seedA, slot := uint64(11), consensus.Slot(2048)
		if m > 1 {
			seedA, slot = uint64(1000+m), consensus.Slot(4096+m) // lint:ignore uintcast -- m is a small positive message number.
		}
		pa := mainnetLikePayload(c.payloadLen, seedA)
		pb := mainnetLikePayload(c.payloadLen, uint64(1100+m)) // lint:ignore uintcast -- m is a small positive message number.
		if compress {
			pa, pb = snappy.Encode(nil, pa), snappy.Encode(nil, pb)
		}
		if fixedK == 0 || parity == 0 {
			t.Fatal("SEGMENT_PAIR=joint needs SEGMENT_FIXED_COUNT and SEGMENT_PARITY")
		}
		unit := max((len(pa)+fixedK-1)/fixedK, (len(pb)+fixedK-1)/fixedK)
		joint := append(append(append([]byte(nil), pa...), make([]byte, fixedK*unit-len(pa))...), pb...)
		arm := codedArm(t, joint, unit, 2*parity, slot)
		if arm.completeAt() != 2*fixedK {
			t.Fatalf("joint group has K = %d, want %d", arm.completeAt(), 2*fixedK)
		}
		return arm, fixedK
	}
	c.whole, c.segs, c.unit = c.build(t, 1)
	c.pair = pairFromEnv(t)
	c.das = dasFromEnv(t, c.arms)
	if !needSegs {
		return c
	}
	// SEGMENT_WARMUP diffuses an unrelated payload of the same shape first, so every QUIC
	// connection has left slow start before the measured publish. Different content on purpose:
	// the same bytes would be suppressed by the seen cache and warm nothing.
	if scenario.Getenv("SEGMENT_WARMUP") != "" {
		warmPayload := mainnetLikePayload(c.payloadLen, 12)
		c.warmWhole = wholeArm(t, warmPayload)
		c.warmSegs = segmentedArm(t, warmPayload, cell.SegmentSizeBytes(t), consensus.Slot(2049))
	}

	return c
}

// variant is the payload cell's variant for one arm at one operating point: n nodes at rate and oneWay,
// which the regime rule needs.
func (c q6Cell) variant(t *testing.T, armName string, rate int, oneWay time.Duration, n int) *q6Variant {
	t.Helper()
	arm, warm, unit := c.whole, c.warmWhole, 0
	if armName != "whole" {
		arm, warm, unit = c.segs, c.warmSegs, c.unit
	}
	var das *dasState
	if c.das != nil {
		// The column proxy's cells replace the payload's frames: the window is sized by a cell. On the
		// whole arm its sidecars do, with no unit.
		b := dasBuild(t, c.das, 1)
		arm, unit = b.arm, c.das.cellBytes
		if c.das.sidecars {
			arm, unit = b.sideArm, 0
		}
		das = newDasState(t, c.das, n, cell.MeshGraphSeed(t))
		das.tracers = make([]*dasTracer, n)
		for i := range das.tracers {
			das.tracers[i] = &dasTracer{}
		}
		das.newMessage(b)
	}
	v := &q6Variant{
		armName:  armName,
		unit:     unit,
		arm:      arm,
		warm:     warm,
		whole:    c.whole,
		phaseR:   c.phaseR,
		regime:   cell.RegimeRuleFor(t, meshLinks(t, n, rate), n),
		rate:     rate,
		oneWay:   oneWay,
		stopPull: c.stopPull,
		uplinks:  nodeUplinks(meshLinks(t, n, rate)),
		build:    c.build,
		das:      das,
		// -1, unset, as SEGMENT_WHOLE_PHASE_R left unset gave: Wavetank refuses the knob (oldForkKnobs).
		wholePhaseR: -1,
	}
	if seacastgo.PayloadOn(t) {
		// SEGMENT_SEACASTGO_PAYLOAD: the payload's topic on seacast-go's node through its gossipsub binding
		// (internal/arm/seacastgo), on the phase arm's base of the payload-only cell. seacast-go's writer window is
		// the arm's window: the hose would hold the hooks' data back, so it stays off.
		seacastgo.CheckCell(t, armName, c.das != nil, c.pair != nil)
		v.payGo = seacastgo.New(t, n, seacastGoEnvOf(t))
		v.payGo.Note(t, 1, arm.completeAt(), arm.total, arm.msgs)
		t.Logf("      %s", seacastgo.RoomLine(v.uplinks))
		t.Logf("      seacast-go's source stripes (the binding's Stripe, SEGMENT_A_PHASE_SRC_CONNS): %v", v.payGo.Stripe)
		if v.payGo.StripeIgnored {
			t.Logf("      SEGMENT_A_PHASE_SRC_CONNS is set but unused: Waggle has no stripe; the source pushes to its out-pushees")
		}
		binding := "gossipsub (the router's hooks)"
		if v.payGo.Waggle {
			binding = "waggle (SEGMENT_SEACASTGO_WAGGLE: go-waggle's streams, the node's own relations)"
		}
		t.Logf("      seacast-go's binding: %s", binding)
	}
	if c.phaseRFast > 0 {
		// Node order is the link buckets' order, as the regime rule reads it.
		for _, l := range meshLinks(t, n, rate) {
			for range l.Count {
				v.fast = append(v.fast, l.LinkSettings.Uplink.BitsPerSecond >= c.phaseRFastMbps*simlibp2p.OneMbps)
			}
		}
		if len(v.fast) != n {
			t.Fatalf("SEGMENT_A_PHASE_R_FAST: %d link settings for %d nodes", len(v.fast), n)
		}
		v.fastR = c.phaseRFast
		nFast := 0
		for i, f := range v.fast {
			if f && i != 0 {
				nFast++
			}
		}
		t.Logf("uplink-class push degree: %d relays at >= %d Mbps push at r = %d, the rest at r = %d", nFast, c.phaseRFastMbps, c.phaseRFast, c.phaseR)
	}
	if c.pair != nil {
		v.pair = &pairState{mode: c.pair.mode, prio: c.pair.prio, grants: c.pair.grants, release: c.pair.release, uep: c.pair.uep, pullOnly: c.pair.pullOnly, sourceOnly: c.pair.sourceOnly, windowFirst: c.pair.windowFirst}
		v.buildJoint = c.buildJoint
		v.pair.set(t, v, arm, 1)
	}
	return v
}

// rsCodeFromEnv reads SEGMENT_RS_CODE, the Reed-Solomon code of every coded group a cell builds:
// unset or gf8 is the GF(2^8) matrix code (segments.VersionCoded, at most 256 chunks a group),
// leo16 is Leopard-RS over GF(2^16) (segments.VersionCodedLeopard, at most 8192), leo8 Leopard-RS
// over GF(2^8) (segments.VersionCodedLeopard8, at most 256, of them at most 128 parity). It
// returns the descriptor version that names the code, and the knob's name for it.
func rsCodeFromEnv(t *testing.T) (uint8, string) {
	t.Helper()
	switch v := scenario.Getenv("SEGMENT_RS_CODE"); v {
	case "", "gf8":
		return segments.VersionCoded, "gf8"
	case "leo16":
		return segments.VersionCodedLeopard, "leo16"
	case "leo8":
		return segments.VersionCodedLeopard8, "leo8"
	default:
		t.Fatalf("bad SEGMENT_RS_CODE %q (want gf8, leo8 or leo16)", v)
		return 0, ""
	}
}
