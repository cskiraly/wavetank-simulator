// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

// The payload cell as the environment describes it, and its variant at one operating point. Factored
// out of TestQ6RealisticMesh so the Shadow node (internal/shadow's shadow_node_test.go), the star and known-answer
// cells build the same wire forms from the same knobs as the in-process driver.

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/arm/seacastgo"
	"github.com/cskiraly/wavetank-simulator/internal/consensus"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/segments"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
	"github.com/golang/snappy"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
)

// Config is what the environment says about a payload cell: the arms, the knobs of the shared-topic variant (segments
// on one shared topic) and the wire forms of the payload.
type Config struct {
	// Fields are ordered widest-first: nogo's maligned check rejects the natural grouping.
	Arms           []string
	PhaseR         int
	PhaseRFast     int
	PhaseRFastMbps int
	PayloadLen     int
	Unit           int // the segment size the segmented arms were cut at
	Segs           WireArm
	Whole          WireArm
	WarmSegs       WireArm
	WarmWhole      WireArm
	StopPull       bool
	Pair           *Pair
	Das            *DasConfig
	BuildJoint     func(t TB, m int) (WireArm, int)
	Build          func(t TB, m int) (whole, segs WireArm, unit int)
	Segment        func(t TB, wirePayload []byte, slot consensus.Slot) (WireArm, int)
	SegmentOne     func(t TB, wirePayload []byte, slot consensus.Slot, prefix bool) WireArm
	SegmentShaped  func(t TB, wirePayload []byte, slot consensus.Slot, shape GroupShape, prefix bool) WireArm
}

// GroupShape is one kind's group under SMSG_SEG_SHAPES: k data chunks and parity coded ones.
type GroupShape struct{ K, Parity int }

func (s GroupShape) String() string { return fmt.Sprintf("%d+%d", s.K, s.Parity) }

// ShapedArm cuts a wire payload (compressed already, if the cell compresses first) into exactly
// shape.k data chunks, each ceil(len / k) bytes, the last shorter, and shape.parity Reed-Solomon
// ones (SEGMENT_RS_CODE) if more than 0. The unit follows the payload's own length, so a payload
// that compression grew by a few bytes keeps its K. A payload too short for k chunks of one
// unit fails the test: its group would have fewer. Each frame carries its structured prefix if
// prefix is set (workload.PutPrefixes), whatever the cell's ids.
func ShapedArm(t TB, wirePayload []byte, slot consensus.Slot, shape GroupShape, prefix bool) WireArm {
	t.Helper()
	unit := (len(wirePayload) + shape.K - 1) / shape.K
	var arm WireArm
	if shape.Parity > 0 {
		arm = CodedArmPrefixed(t, wirePayload, unit, shape.Parity, slot, prefix)
	} else {
		arm = SegmentedArmPrefixed(t, wirePayload, unit, slot, prefix)
	}
	if len(arm.Msgs) != shape.K+shape.Parity || arm.CompleteAt() != shape.K {
		t.Fatalf("a %d B payload cut %s: %d frames completing at %d", len(wirePayload), shape, len(arm.Msgs), arm.CompleteAt())
	}
	return arm
}

// OldForkKnobs are the knobs of the simulator's Prysm checkout that set the old pubsub fork's
// mechanisms, which aren't in Wavetank: the phase forwarding and its policies,
// the HAVE bitmaps and their dispatch, the request gate's prediction, the tail hedge, group push,
// the source's push degree, quota, pace and connections, disclosure and dilution, the link filter,
// the fewest-holders selection, the hose and paced gossip under it, the v0.5 rules, the rebuilt
// frames, the queue pruning, dispatch credits, rarest-first pull, the rarity drain, the pull budget,
// control coalescing, old SEACAST's paths, the source privacy cards, and the reports that read the
// old fork's dispatch ledger (the delay split) or the overlap pool. A whole-arm cell that set one
// would run differently from its Prysm twin, so RefuseOldForkKnobs fails it. The phase arm's lines
// set several, where they act on nothing (every message on seacast-go), so the phase arm doesn't
// read them. The IWANT discipline, the offer table, the commitment park and paced gossip were ported
// into Wavetank's fork for Gossipsub-Plus (gossipsub.Plus): the whole arm reads their knobs.
var OldForkKnobs = []string{
	"SEGMENT_WHOLE_PHASE_R", "SEGMENT_PHASE_FIXED_BUDGET", "SEGMENT_PHASE_ANNOUNCE_HOLDERS", "SEGMENT_PHASE_SEL",
	"SEGMENT_PHASE_SEL_BACKLOG_BYTES", "SEGMENT_PHASE_SEL_GUARD_MS", "SEGMENT_PHASE_SEL_TOLERANT", "SEGMENT_PHASE_MESHLESS",
	"SEGMENT_PHASE_SRC", "SEGMENT_A_PHASE_R_SOURCE", "SEGMENT_A_PHASE_R_SOURCE_QUOTA", "SEGMENT_A_PHASE_SRC_OFFER_PACE_MS",
	"SEGMENT_A_PHASE_SRC_CONNS", "SEGMENT_HAVE_BITMAP", "SEGMENT_HAVE_COMPLETE", "SEGMENT_HAVE_DISPATCH",
	"SEGMENT_HAVE_PROJECT", "SEGMENT_HAVE_RAREST", "SEGMENT_HAVE_PREDICT_MS", "SEGMENT_HAVE_PREDICT_PEER",
	"SEGMENT_HAVE_PAIR_ORDER", "SEGMENT_SRC_HAVE", "SEGMENT_ORIGIN_HAVE", "SEGMENT_LINK_DISCLOSE", "SEGMENT_STOP_PULL_H",
	"SEGMENT_TAIL_HEDGE_K", "SEGMENT_TAIL_BOUNDS", "SEGMENT_TAIL_SCHEDULE", "SEGMENT_GROUP_PUSH",
	"SEGMENT_GROUP_PUSH_PROJECT", "SEGMENT_LINK_MOD", "SEGMENT_LINK_ENFORCE", "SEGMENT_HOSE",
	"SEGMENT_GOSSIP_PACE_HOSE", "SEGMENT_V05", "SEGMENT_REBUILT", "SEGMENT_IDW_PRUNE", "SEGMENT_DISPATCH_CREDITS",
	"SEGMENT_DISPATCH_CREDITS_SOURCE", "SEGMENT_RAREST_FIRST", "SEGMENT_RARITY_DRAIN", "SEGMENT_PULL_BUDGET",
	"SEGMENT_CONTROL_COALESCE", "SEGMENT_SEACAST", "SEGMENT_SEACAST_PAYLOAD", "SEGMENT_SRC_STEM", "SEGMENT_SRC_ROUTES",
	"SEGMENT_SRC_STAGGER", "SEGMENT_PUBLISH_REPLAY", "SEGMENT_SRC_ADMIT", "SEGMENT_SPY_TRACE", "SEGMENT_DELAY_SPLIT",
	"SEGMENT_OVERLAP",
}

// RefuseOldForkKnobs fails a whole-arm cell that sets one of OldForkKnobs.
func RefuseOldForkKnobs(t TB) {
	t.Helper()
	for _, k := range OldForkKnobs {
		if scenario.Getenv(k) != "" {
			t.Fatalf("%s is not in Wavetank: it sets a mechanism of the old pubsub fork, which stays in the simulator's Prysm checkout", k)
		}
	}
}

// ConfigFromEnv reads the cell's arms, knobs and payload from the environment and builds the wire
// forms.
func ConfigFromEnv(t TB) Config {
	t.Helper()
	return ConfigFromEnvShaped(t, false)
}

// ConfigFromEnvShaped is ConfigFromEnv for a caller that builds coded groups of its own (shaped:
// the small-message cell, whose SMSG_SEG_SHAPES gives a kind parity), which SEGMENT_RS_CODE codes
// too (CodedArmPrefixed): its check then takes them as the coded group the knob needs, whatever
// the arm's parity. The caller checks its shapes itself.
func ConfigFromEnvShaped(t TB, shaped bool) Config {
	t.Helper()
	var c Config
	// Which arms to run. "phase" is the shared-topic variant over the forked gossipsub's phase forwarding
	// (WithPhaseForwarding): push max(0, r - IDONTWANT-holders) mesh peers, immediate IHAVE
	// to the rest. r comes from SEGMENT_A_PHASE_R (default 2).
	// In Wavetank the default is the whole arm alone, and the segmented arm is refused: the segment
	// arms stay in the simulator's Prysm checkout (decision (b)), whose default was both.
	c.Arms = []string{"whole"}
	if v := scenario.Getenv("SEGMENT_ARMS"); v != "" {
		c.Arms = nil
		for _, f := range strings.Split(v, ",") {
			f = strings.TrimSpace(f)
			switch f {
			case "whole", "phase":
				c.Arms = append(c.Arms, f)
			case "segmented":
				t.Fatal("SEGMENT_ARMS=segmented is not in Wavetank: the segment arms stay in the simulator's Prysm checkout")
			default:
				t.Fatalf("bad SEGMENT_ARMS entry %q", f)
			}
		}
	}
	if slices.Contains(c.Arms, "whole") {
		RefuseOldForkKnobs(t)
	}
	c.PhaseR = 2
	if v := scenario.Getenv("SEGMENT_A_PHASE_R"); v != "" {
		k, err := strconv.Atoi(v)
		if err != nil || k < 0 {
			t.Fatalf("bad SEGMENT_A_PHASE_R %q", v)
		}
		c.PhaseR = k // 0 = gossipsub-native pull-only: announce everything, push nothing.
	}
	// SEGMENT_STOP_PULL: the cell's side of the decline-on-complete gate (StopPullGate), whose
	// state the watchers keep. The gate itself was the old pubsub fork's request gate
	// (WithRequestGate), which isn't in Wavetank, so nothing is declined; the phase arm's cells, the
	// only ones whose lines set it, carry the payload on seacast-go, where the router's gate never
	// saw it. Structured ids are required as before.
	c.StopPull = scenario.Getenv("SEGMENT_STOP_PULL") != ""
	if c.StopPull && !StructuredIDs() {
		t.Fatal("SEGMENT_STOP_PULL requires SEGMENT_STRUCTURED_IDS")
	}
	// SEGMENT_A_PHASE_R_FAST=<r>: relays whose own configured uplink is at least
	// SEGMENT_A_PHASE_R_FAST_MBPS (default 500) push at r instead of SEGMENT_A_PHASE_R.
	if v := scenario.Getenv("SEGMENT_A_PHASE_R_FAST"); v != "" {
		r, err := strconv.Atoi(v)
		if err != nil || r < 1 {
			t.Fatalf("bad SEGMENT_A_PHASE_R_FAST %q (want r >= 1)", v)
		}
		c.PhaseRFast, c.PhaseRFastMbps = r, 500
		if m := scenario.Getenv("SEGMENT_A_PHASE_R_FAST_MBPS"); m != "" {
			if c.PhaseRFastMbps, err = strconv.Atoi(m); err != nil || c.PhaseRFastMbps < 1 {
				t.Fatalf("bad SEGMENT_A_PHASE_R_FAST_MBPS %q", m)
			}
		}
	}
	// The old pubsub fork's other knobs here (the whole arm on phase forwarding, the HAVE bitmaps'
	// completion, projection, prediction and pair order, the predictive gate, the tail hedge,
	// group-completion push, the source's push degree, quota and offer pace, link disclosure and
	// dilution, the link filter, the source's connections, the fewest-holders selection and the hose)
	// aren't in Wavetank: RefuseOldForkKnobs refuses them on the whole arm, and on the phase arm,
	// which runs only as the seacast-go cells' base, they are not read.
	// Payload size is fixed at 1 MiB by default; the knob exists to find where whole-message
	// diffusion crosses the deadline, which sets how urgent segmentation is.
	c.PayloadLen = 1 << 20
	if v := scenario.Getenv("SEGMENT_PAYLOAD_BYTES"); v != "" {
		k, err := strconv.Atoi(v)
		if err != nil || k <= 0 {
			t.Fatalf("bad SEGMENT_PAYLOAD_BYTES %q: %v", v, err)
		}
		c.PayloadLen = k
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
	for _, a := range c.Arms {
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
	// knob existed. The small-message cell's shapes (SMSG_SEG_SHAPES) code a kind's groups with it
	// too (CodedArmPrefixed), whatever the arm: there (shaped) a shape with parity is a coded group
	// as well. No other caller reads the shapes, so for them it isn't.
	if code, name := RSCodeFromEnv(t); scenario.Getenv("SEGMENT_RS_CODE") != "" {
		if parity == 0 && !shaped {
			t.Fatalf("SEGMENT_RS_CODE=%s needs a coded group (a segmented arm and SEGMENT_PARITY, or in the small-message cell a shape with parity in SMSG_SEG_SHAPES)", name)
		}
		t.Logf("coded groups: Reed-Solomon code %s (descriptor version %d, at most %d chunks a group)", name, code, workload.RSCodeMaxChunks(code))
	}
	// unitFor gives the segment size that cuts a payload of n bytes: ceil(n/K) for K =
	// SEGMENT_FIXED_COUNT frames, else SEGMENT_SIZE_BYTES. The measured payload and the warm-up's
	// are cut by it alike.
	unitFor := func(t TB, n int) int {
		if fixedK > 0 {
			return (n + fixedK - 1) / fixedK
		}
		return SegmentSizeBytes(t)
	}
	// segment cuts a wire payload (compressed already, if the cell compresses first) into the
	// segmented arms' frames and gives their segment size (unitFor), coded with SEGMENT_PARITY
	// parity frames if set. build uses it for every message; TestSmallMessages for each of its own.
	segment := func(t TB, wirePayload []byte, slot consensus.Slot) (WireArm, int) {
		unit := unitFor(t, len(wirePayload))
		if parity > 0 {
			return CodedArm(t, wirePayload, unit, parity, slot), unit
		}
		return SegmentedArm(t, wirePayload, unit, slot), unit
	}
	c.Segment = segment
	// segmentOne cuts a wire payload into one uncoded chunk, the phase arm's shape at
	// SEGMENT_FIXED_COUNT=1, whatever this cell's cut: TestSmallMessages' votes on seacast-go
	// (SMSG_SG_KINDS with votes). Both put each frame's structured prefix on it if
	// prefix is set, whatever the cell's ids: SMSG_SG_KINDS' frames, whose group seacast-go reads
	// from it, need it beside the whole arm too.
	c.SegmentOne = func(t TB, wirePayload []byte, slot consensus.Slot, prefix bool) WireArm {
		return SegmentedArmPrefixed(t, wirePayload, len(wirePayload), slot, prefix)
	}
	// segmentShaped cuts a wire payload to a shape of its own, whatever this cell's cut:
	// TestSmallMessages' kinds under SMSG_SEG_SHAPES.
	c.SegmentShaped = func(t TB, wirePayload []byte, slot consensus.Slot, shape GroupShape, prefix bool) WireArm {
		return ShapedArm(t, wirePayload, slot, shape, prefix)
	}
	// build makes message m's wire forms and its segment size. Message 1 is the single-message
	// cell's payload; each later message of a multi-message cell has its own content and slot,
	// so the seen cache and the HAVE bitmaps treat it as new.
	c.Build = func(t TB, m int) (whole, segs WireArm, unit int) {
		seed, slot := uint64(11), consensus.Slot(2048)
		if m > 1 {
			seed, slot = uint64(1000+m), consensus.Slot(4096+m) // lint:ignore uintcast -- m is a small positive message number.
		}
		payload := network.MainnetLikePayload(c.PayloadLen, seed)
		whole = WholeArm(t, payload)
		if !needSegs {
			return whole, WireArm{}, 0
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
	c.BuildJoint = func(t TB, m int) (WireArm, int) {
		seedA, slot := uint64(11), consensus.Slot(2048)
		if m > 1 {
			seedA, slot = uint64(1000+m), consensus.Slot(4096+m) // lint:ignore uintcast -- m is a small positive message number.
		}
		pa := network.MainnetLikePayload(c.PayloadLen, seedA)
		pb := network.MainnetLikePayload(c.PayloadLen, uint64(1100+m)) // lint:ignore uintcast -- m is a small positive message number.
		if compress {
			pa, pb = snappy.Encode(nil, pa), snappy.Encode(nil, pb)
		}
		if fixedK == 0 || parity == 0 {
			t.Fatal("SEGMENT_PAIR=joint needs SEGMENT_FIXED_COUNT and SEGMENT_PARITY")
		}
		unit := max((len(pa)+fixedK-1)/fixedK, (len(pb)+fixedK-1)/fixedK)
		joint := append(append(append([]byte(nil), pa...), make([]byte, fixedK*unit-len(pa))...), pb...)
		arm := CodedArm(t, joint, unit, 2*parity, slot)
		if arm.CompleteAt() != 2*fixedK {
			t.Fatalf("joint group has K = %d, want %d", arm.CompleteAt(), 2*fixedK)
		}
		return arm, fixedK
	}
	c.Whole, c.Segs, c.Unit = c.Build(t, 1)
	c.Pair = PairFromEnv(t)
	c.Das = DasFromEnv(t, c.Arms)
	if !needSegs {
		return c
	}
	// SEGMENT_WARMUP diffuses an unrelated payload of the same shape first, so every QUIC
	// connection has left slow start before the measured publish. Different content on purpose:
	// the same bytes would be suppressed by the seen cache and warm nothing. Its segmented form is
	// cut with the measured payload's unit (unitFor: SEGMENT_FIXED_COUNT first), and is not coded.
	if scenario.Getenv("SEGMENT_WARMUP") != "" {
		warmPayload := network.MainnetLikePayload(c.PayloadLen, 12)
		c.WarmWhole = WholeArm(t, warmPayload)
		c.WarmSegs = SegmentedArm(t, warmPayload, unitFor(t, len(warmPayload)), consensus.Slot(2049))
	}

	return c
}

// Variant is the payload cell's Variant for one arm at one operating point: n nodes at rate and oneWay,
// which the regime rule needs.
func (c Config) Variant(t TB, armName string, rate int, oneWay time.Duration, n int) *MeshVariant {
	t.Helper()
	arm, warm, unit := c.Whole, c.WarmWhole, 0
	if armName != "whole" {
		arm, warm, unit = c.Segs, c.WarmSegs, c.Unit
	}
	var das *DasState
	if c.Das != nil {
		// The column proxy's cells replace the payload's frames: the window is sized by a cell. On the
		// whole arm its sidecars do, with no unit.
		b := DasBuild(t, c.Das, 1)
		arm, unit = b.Arm, c.Das.CellBytes
		if c.Das.Sidecars {
			arm, unit = b.SideArm, 0
		}
		das = NewDasState(t, c.Das, n, MeshGraphSeed(t))
		das.Tracers = make([]*DasTracer, n)
		for i := range das.Tracers {
			das.Tracers[i] = &DasTracer{}
		}
		das.NewMessage(b)
	}
	v := &MeshVariant{
		ArmName:  armName,
		Unit:     unit,
		Arm:      arm,
		Warm:     warm,
		Whole:    c.Whole,
		PhaseR:   c.PhaseR,
		Regime:   RegimeRuleFor(t, MeshLinksLogged(t, n, rate), n),
		Rate:     rate,
		OneWay:   oneWay,
		StopPull: c.StopPull,
		Uplinks:  network.NodeUplinks(MeshLinksLogged(t, n, rate)),
		build:    c.Build,
		das:      das,
		// -1, unset, as SEGMENT_WHOLE_PHASE_R left unset gave: Wavetank refuses the knob (OldForkKnobs).
		WholePhaseR: -1,
	}
	if armName == "whole" {
		// Gossipsub-Plus, when its knobs are set: stock gossipsub with the research build's pull discipline and
		// paced gossip (internal/arm/gossipsub, plus.go).
		v.Plus = gossipsub.PlusFromEnv(t)
		if l := v.Plus.SetupLine(); l != "" {
			t.Logf("      %s", l)
		}
	}
	if seacastgo.PayloadOn(t) {
		// SEGMENT_SEACASTGO_PAYLOAD: the payload's topic on seacast-go's node through its gossipsub binding
		// (internal/arm/seacastgo), on the phase arm's base of the payload-only cell. seacast-go's writer window is
		// the arm's window: the hose would hold the hooks' data back, so it stays off.
		seacastgo.CheckCell(t, armName, c.Das != nil, c.Pair != nil)
		v.payGo = seacastgo.New(t, n, SeacastGoEnvOf(t))
		v.payGo.Note(t, 1, arm.CompleteAt(), arm.Total, arm.Msgs)
		t.Logf("      %s", seacastgo.RoomLine(v.Uplinks))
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
	if c.PhaseRFast > 0 {
		// Node order is the link buckets' order, as the regime rule reads it.
		for _, l := range MeshLinksLogged(t, n, rate) {
			for range l.Count {
				v.Fast = append(v.Fast, l.LinkSettings.Uplink.BitsPerSecond >= c.PhaseRFastMbps*simlibp2p.OneMbps)
			}
		}
		if len(v.Fast) != n {
			t.Fatalf("SEGMENT_A_PHASE_R_FAST: %d link settings for %d nodes", len(v.Fast), n)
		}
		v.FastR = c.PhaseRFast
		nFast := 0
		for i, f := range v.Fast {
			if f && i != 0 {
				nFast++
			}
		}
		t.Logf("uplink-class push degree: %d relays at >= %d Mbps push at r = %d, the rest at r = %d", nFast, c.PhaseRFastMbps, c.PhaseRFast, c.PhaseR)
	}
	if c.Pair != nil {
		v.Pair = &Pair{Mode: c.Pair.Mode, Prio: c.Pair.Prio, Grants: c.Pair.Grants, Release: c.Pair.Release, Uep: c.Pair.Uep, PullOnly: c.Pair.PullOnly, SourceOnly: c.Pair.SourceOnly, WindowFirst: c.Pair.WindowFirst}
		v.buildJoint = c.BuildJoint
		v.Pair.set(t, v, arm, 1)
	}
	return v
}

// RSCodeFromEnv reads SEGMENT_RS_CODE, the Reed-Solomon code of every coded group a cell builds:
// unset or gf8 is the GF(2^8) matrix code (segments.VersionCoded, at most 256 chunks a group),
// leo16 is Leopard-RS over GF(2^16) (segments.VersionCodedLeopard, at most 8192), leo8 Leopard-RS
// over GF(2^8) (segments.VersionCodedLeopard8, at most 256, of them at most 128 parity). It
// returns the descriptor version that names the code, and the knob's name for it.
func RSCodeFromEnv(t TB) (uint8, string) {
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
