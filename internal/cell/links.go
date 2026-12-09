// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

import (
	"strconv"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/segments"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
	"github.com/marcopolo/simnet"
)

// EnvMbps reads a megabits-per-second env var and returns bits per second, or def if unset
// or unparseable.
func EnvMbps(name string, def int) int {
	v := scenario.Getenv(name)
	if v == "" {
		return def
	}
	k, err := strconv.Atoi(v)
	if err != nil || k <= 0 {
		return def
	}
	return k * simlibp2p.OneMbps
}

// RegimeRule is the oracle regime rule: SEGMENT_A_REGIME_RULE=1
// makes each node choose its A parameters from R, the payload's wire time on its own configured
// uplink over the propagation round trip (SEGMENT_A_REGIME_RTT_MS, default 50), instead of from
// the payload size alone: push degree r = 4 for R ≤ 0.85, 3 for R ≤ 1.3, 2 above; the request
// discipline, the offer table, the park and the tail hedge for R ≥ 1.5 only. On the 50 Mbps home
// uplink at the default round trip the thresholds fall at 256, 384 and 512 KiB of raw payload,
// as the rule by payload size alone has them; a node on another link picks differently. An oracle: the uplink
// and the payload length are configuration a node does not learn from the wire, and the
// settings are fixed at construction.
type RegimeRule struct {
	Active bool
	RTT    time.Duration
	Bytes  int
	Uplink []int // bits per second, per node
}

func RegimeRuleFor(t TB, links []simlibp2p.NodeLinkSettingsAndCount, n int) RegimeRule {
	t.Helper()
	if scenario.Getenv("SEGMENT_A_REGIME_RULE") == "" {
		return RegimeRule{}
	}
	bytes, err := strconv.Atoi(scenario.Getenv("SEGMENT_PAYLOAD_BYTES"))
	if err != nil || bytes <= 0 {
		t.Fatalf("SEGMENT_A_REGIME_RULE needs SEGMENT_PAYLOAD_BYTES, got %q", scenario.Getenv("SEGMENT_PAYLOAD_BYTES"))
	}
	rr := RegimeRule{Active: true, RTT: scenario.Millis("SEGMENT_A_REGIME_RTT_MS", 50*time.Millisecond), Bytes: bytes}
	for _, l := range links {
		for c := 0; c < l.Count; c++ {
			rr.Uplink = append(rr.Uplink, l.LinkSettings.Uplink.BitsPerSecond)
		}
	}
	if len(rr.Uplink) != n {
		t.Fatalf("regime rule: %d link settings for %d nodes", len(rr.Uplink), n)
	}
	return rr
}

// R is the node's wire time for the payload over the round trip.
func (rr RegimeRule) R(i int) float64 {
	if !rr.Active || rr.Uplink[i] <= 0 {
		return 0
	}
	return (8 * float64(rr.Bytes) / float64(rr.Uplink[i])) / rr.RTT.Seconds()
}

// Degree is the push Degree the rule picks for the node.
func (rr RegimeRule) Degree(i int) int {
	r := rr.R(i)
	switch {
	case r <= 0.85:
		return 4
	case r <= 1.3:
		return 3
	}
	return 2
}

// MeshLinkCounts is the link-class arithmetic of the harness's meshLinks on its own: how many
// non-publisher nodes are datacenter-hosted and how many are on thin links. Placement is by index,
// the datacenter block first from node 1, the slow block after it; the horizon's report
// (Populations) reads the classes back through the same function.
func MeshLinkCounts(t TB, n int) (dcCount, slowCount int) {
	t.Helper()
	if scenario.Getenv("SEGMENT_TIERS") != "" {
		t.Fatal("SEGMENT_TIERS: the links are the tiers', and this caller reads the datacenter and slow classes")
	}
	rest := n - 1
	if v := scenario.Getenv("SEGMENT_DATACENTER_PCT"); v != "" {
		pct, err := strconv.Atoi(v)
		if err != nil || pct < 0 || pct > 100 {
			t.Fatalf("bad SEGMENT_DATACENTER_PCT %q (want 0-100)", v)
		}
		dcCount = pct * rest / 100
	}
	if v := scenario.Getenv("SEGMENT_SLOW_PCT"); v != "" {
		pct, err := strconv.Atoi(v)
		if err != nil || pct < 0 || pct > 100 {
			t.Fatalf("bad SEGMENT_SLOW_PCT %q (want 0-100)", v)
		}
		slowCount = pct * rest / 100
	}
	if dcCount+slowCount > rest {
		t.Fatalf("SEGMENT_DATACENTER_PCT and SEGMENT_SLOW_PCT together exceed the %d non-publisher nodes", rest)
	}
	return dcCount, slowCount
}

// SegmentSizeBytes returns the segment size for the run: DefaultSegmentSize (32 KiB) unless
// SEGMENT_SIZE_BYTES overrides it. For a 1 MiB payload, 32 KiB is K=32,
// 16 KiB is K=64, 8 KiB is K=128. Proof overhead per segment grows with depth as K rises.
func SegmentSizeBytes(t TB) int {
	t.Helper()
	v := scenario.Getenv("SEGMENT_SIZE_BYTES")
	if v == "" {
		if StrictCells() {
			t.Fatal("SEGMENT_STRICT: SEGMENT_SIZE_BYTES (or SEGMENT_FIXED_COUNT) must be set; the unit is part of the arm, not a default")
		}
		return segments.DefaultSegmentSize
	}
	k, err := strconv.Atoi(v)
	if err != nil || k <= 0 {
		t.Fatalf("bad SEGMENT_SIZE_BYTES %q", v)
	}
	return k
}

// MeshLinks resolves the per-node access link from the standard bandwidth knobs, and returns the uplink
// population's line under the heterogeneity sweep (LinkClasses), "" otherwise. If either
// SEGMENT_UP_MBPS or SEGMENT_DOWN_MBPS is set the link is asymmetric (an unset side falls back
// to the symmetric rate for the uplink and a generous 10x for the downlink); otherwise the link
// is symmetric at SEGMENT_MESH_MBPS, defaulting to the defaultRate given. The asymmetric,
// upload-bound form is the base — see the note on network.AsymmetricLinks.
//
// SEGMENT_BUILDER_UP_MBPS carves node 0 out as a well-provisioned builder with a symmetric
// datacenter link, leaving the rest on the validator link above. In Gloas the payload is
// published by the builder; the source is mobbed for direct IWANT pulls (not floodpublish),
// so throttling node 0 to the validator uplink manufactures a first-hop bottleneck. Unset, node
// 0 is a plain node — the local (home) builder. Node 0 must be the publisher.
//
// SEGMENT_DATACENTER_PCT makes that fraction of the remaining nodes datacenter-hosted (symmetric
// SEGMENT_DATACENTER_MBPS, default 1 Gbps), the rest on the validator link — mainnet's mix of
// hosted and home nodes. Placement is by index, which the random-regular graph scatters through
// the topology; datacenter relays speed the median but the deadline tail stays home-bound.
//
// SEGMENT_SLOW_PCT is the mirror: that fraction of the remaining nodes on a thin link
// (SEGMENT_SLOW_UP_MBPS, default 10; SEGMENT_SLOW_DOWN_MBPS, default 2x up) — stragglers whose
// segments a receiver may have to wait for, or route around.
func MeshLinks(t TB, n, defaultRate int) ([]simlibp2p.NodeLinkSettingsAndCount, string) {
	t.Helper()
	// SEGMENT_TIERS sets every node's link (tiers.go) and refuses the knobs below.
	if tiers := TiersFromEnv(t, n); tiers != nil {
		return network.WithFlowBuckets(TierLinks(tiers)), ""
	}
	var out []simlibp2p.NodeLinkSettingsAndCount
	cs, line := LinkClasses(t, n, defaultRate)
	for _, c := range cs {
		out = append(out, simlibp2p.NodeLinkSettingsAndCount{
			LinkSettings: simnet.NodeBiDiLinkSettings{
				Downlink: simnet.LinkSettings{BitsPerSecond: c.Down},
				Uplink:   simnet.LinkSettings{BitsPerSecond: c.Up},
			},
			Count: c.Count,
		})
	}
	return network.WithFlowBuckets(out), line
}

// LinkClasses is MeshLinks's population as named classes in node order, which the cross-check
// dump's resolved-network record carries (network.LinkClass): node 0 alone, "builder" under
// SEGMENT_BUILDER_UP_MBPS and "source" on the validator link otherwise; then the datacenter block,
// the slow block and the "home" rest; under the heterogeneity sweep one "sigma" class per node
// after node 0, with the uplink population's line (SigmaLinkLine), and "" otherwise. MeshLinks
// flattens it, so the record and the network cannot disagree.
func LinkClasses(t TB, n, defaultRate int) ([]network.LinkClass, string) {
	t.Helper()
	if scenario.Getenv("SEGMENT_TIERS") != "" {
		t.Fatal("SEGMENT_TIERS: the links are the tiers', which the resolved-network record does not carry")
	}
	sym := func(bps int) (int, int) { return bps, bps }

	var up, down int
	if EnvMbps("SEGMENT_UP_MBPS", 0) > 0 || EnvMbps("SEGMENT_DOWN_MBPS", 0) > 0 {
		up = EnvMbps("SEGMENT_UP_MBPS", 0)
		down = EnvMbps("SEGMENT_DOWN_MBPS", 0)
		if up == 0 {
			up = EnvMbps("SEGMENT_MESH_MBPS", defaultRate)
		}
		if down == 0 {
			down = 10 * up
		}
	} else {
		up, down = sym(EnvMbps("SEGMENT_MESH_MBPS", defaultRate))
	}

	// node 0 is the publisher: a datacenter builder if configured, else a plain (home) node.
	node0 := network.LinkClass{Name: "source", Up: up, Down: down, Count: 1}
	if b := EnvMbps("SEGMENT_BUILDER_UP_MBPS", 0); b > 0 {
		node0.Name = "builder"
		node0.Up, node0.Down = sym(b)
	}

	// The heterogeneity sweep replaces the class blocks with a drawn population, one entry per
	// node. The builder keeps its own link: mixing the first hop into the population's spread
	// would confound it with the relay path, a lesson an early screening run already paid for once,
	// when a throttled builder skewed its result.
	if ups := SigmaUplinks(t, n, up); ups != nil {
		ratio := float64(down) / float64(up)
		out := []network.LinkClass{node0}
		for i := 1; i < n; i++ {
			out = append(out, network.LinkClass{Name: "sigma", Up: ups[i], Down: int(float64(ups[i]) * ratio), Count: 1})
		}
		return out, SigmaLinkLine(ups)
	}

	rest := n - 1
	dcCount, slowCount := MeshLinkCounts(t, n)

	out := []network.LinkClass{node0}
	if dcCount > 0 {
		dc, _ := sym(EnvMbps("SEGMENT_DATACENTER_MBPS", 1000*simlibp2p.OneMbps))
		out = append(out, network.LinkClass{Name: "datacenter", Up: dc, Down: dc, Count: dcCount})
	}
	if slowCount > 0 {
		slowUp := EnvMbps("SEGMENT_SLOW_UP_MBPS", 10*simlibp2p.OneMbps)
		out = append(out, network.LinkClass{Name: "slow", Up: slowUp, Down: EnvMbps("SEGMENT_SLOW_DOWN_MBPS", 2*slowUp), Count: slowCount})
	}
	// The home block is appended even when empty, as it always was.
	out = append(out, network.LinkClass{Name: "home", Up: up, Down: down, Count: rest - dcCount - slowCount})
	return out, ""
}
