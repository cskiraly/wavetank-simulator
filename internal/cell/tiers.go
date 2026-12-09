// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/report"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
	"github.com/marcopolo/simnet"
)

// LinkTier is one tier of SEGMENT_TIERS: count nodes on one access link.
type LinkTier struct {
	Name     string
	Count    int
	Down, Up int // bits per second
}

// tierKnobsRefused are the link knobs SEGMENT_TIERS replaces: each sets some node's link, and the
// tiers set every node's.
var tierKnobsRefused = []string{"SEGMENT_UP_MBPS", "SEGMENT_DOWN_MBPS", "SEGMENT_MESH_MBPS", "SEGMENT_BUILDER_UP_MBPS",
	"SEGMENT_DATACENTER_PCT", "SEGMENT_DATACENTER_MBPS", "SEGMENT_SLOW_PCT", "SEGMENT_SLOW_UP_MBPS", "SEGMENT_SLOW_DOWN_MBPS",
	"SEGMENT_UPLINK_SIGMA"}

// TiersFromEnv reads SEGMENT_TIERS=name:count:down/up,... (down and up in whole Mbps): the network
// as tiers of nodes, each tier on one access link, placed by index in blocks in the order given
// (the first tier from node 0). The random-regular graph and the geo model's regions are drawn
// apart from the index, so a block is scattered through the topology as SEGMENT_DATACENTER_PCT's
// is. The counts must sum to the network's size. Every other link knob is refused with it. nil
// when unset.
func TiersFromEnv(t TB, n int) []LinkTier {
	t.Helper()
	spec := scenario.Getenv("SEGMENT_TIERS")
	if spec == "" {
		return nil
	}
	for _, k := range tierKnobsRefused {
		if scenario.Getenv(k) != "" {
			t.Fatalf("SEGMENT_TIERS sets every node's link: %s cannot be set with it", k)
		}
	}
	tiers, err := ParseTiers(spec, n)
	if err != nil {
		t.Fatalf("bad SEGMENT_TIERS %q: %v", spec, err)
	}
	return tiers
}

// ParseTiers is TiersFromEnv's parse on its own.
func ParseTiers(spec string, n int) ([]LinkTier, error) {
	var out []LinkTier
	seen := map[string]bool{}
	sum := 0
	mbps := func(s string) (int, error) {
		k, err := strconv.Atoi(s)
		if err != nil || k <= 0 {
			return 0, fmt.Errorf("rate %q is not a whole number of Mbps above 0", s)
		}
		return k * simlibp2p.OneMbps, nil
	}
	for _, part := range strings.Split(spec, ",") {
		f := strings.Split(strings.TrimSpace(part), ":")
		if len(f) != 3 {
			return nil, fmt.Errorf("tier %q is not name:count:down/up", part)
		}
		name := f[0]
		if name == "" || strings.ContainsAny(name, " /=") {
			return nil, fmt.Errorf("tier %q: a name is one word", part)
		}
		if seen[name] {
			return nil, fmt.Errorf("tier %q named twice", name)
		}
		seen[name] = true
		count, err := strconv.Atoi(f[1])
		if err != nil || count < 1 {
			return nil, fmt.Errorf("tier %q: count %q is not a whole number above 0", name, f[1])
		}
		d, u, ok := strings.Cut(f[2], "/")
		if !ok {
			return nil, fmt.Errorf("tier %q: link %q is not down/up", name, f[2])
		}
		down, err := mbps(d)
		if err != nil {
			return nil, fmt.Errorf("tier %q: %v", name, err)
		}
		up, err := mbps(u)
		if err != nil {
			return nil, fmt.Errorf("tier %q: %v", name, err)
		}
		out = append(out, LinkTier{Name: name, Count: count, Down: down, Up: up})
		sum += count
	}
	if sum != n {
		return nil, fmt.Errorf("the tiers count %d nodes, the network %d", sum, n)
	}
	return out, nil
}

// TierLinks is the tiers as the blocks of the harness's meshLinks, in order.
func TierLinks(tiers []LinkTier) []simlibp2p.NodeLinkSettingsAndCount {
	out := make([]simlibp2p.NodeLinkSettingsAndCount, 0, len(tiers))
	for _, tr := range tiers {
		out = append(out, simlibp2p.NodeLinkSettingsAndCount{
			LinkSettings: simnet.NodeBiDiLinkSettings{
				Downlink: simnet.LinkSettings{BitsPerSecond: tr.Down},
				Uplink:   simnet.LinkSettings{BitsPerSecond: tr.Up},
			},
			Count: tr.Count,
		})
	}
	return out
}

// TierOf is each node's tier index under the tiers' blocks.
func TierOf(tiers []LinkTier) []int {
	var out []int
	for k, tr := range tiers {
		for range tr.Count {
			out = append(out, k)
		}
	}
	return out
}

// TierRange is the index block [lo, hi) of the tier named name; ok false if there is none.
func TierRange(tiers []LinkTier, name string) (lo, hi int, ok bool) {
	for _, tr := range tiers {
		if tr.Name == name {
			return lo, lo + tr.Count, true
		}
		lo += tr.Count
	}
	return 0, 0, false
}

// TiersLine is the link tiers' line (report.TiersLine), with each tier's rates in whole Mbps.
func TiersLine(tiers []LinkTier) string {
	rs := make([]report.Tier, len(tiers))
	for i, tr := range tiers {
		rs[i] = report.Tier{Name: tr.Name, Count: tr.Count, DownMbps: tr.Down / simlibp2p.OneMbps,
			UpMbps: tr.Up / simlibp2p.OneMbps}
	}
	return report.TiersLine(rs)
}

// TierDelayFromEnv reads SEGMENT_TIER_DELAY=<tier>:<ms>[:<jitter ms>],... (whole milliseconds) and
// wraps base so that every packet a node of a named tier sends takes d(i, j) more, as the devnets'
// tc netem on each node's egress interface adds delay to what the node sends. d(i, j) is drawn once
// for each ordered pair from node i to node j, uniform over [ms - jitter, ms + jitter] in
// microseconds, from the seed: netem draws per packet and so reorders packets on a link, which a
// draw per pair avoids while keeping the cell deterministic. Tiers not named add nothing. It needs
// SEGMENT_TIERS. base nil is uniform network.DefaultLatency. Returns base unchanged and "" when unset.
func TierDelayFromEnv(t TB, base simlibp2p.LatencyFunc, n int, seed uint64) (simlibp2p.LatencyFunc, string) {
	t.Helper()
	spec := scenario.Getenv("SEGMENT_TIER_DELAY")
	if spec == "" {
		return base, ""
	}
	tiers := TiersFromEnv(t, n)
	if tiers == nil {
		t.Fatal("SEGMENT_TIER_DELAY needs SEGMENT_TIERS")
	}
	delay, summary, err := ParseTierDelay(spec, tiers, n, seed)
	if err != nil {
		t.Fatalf("bad SEGMENT_TIER_DELAY %q: %v", spec, err)
	}
	if base == nil {
		base = simnet.StaticLatency(network.DefaultLatency)
	}
	return func(p *simnet.Packet) time.Duration {
		d := base(p)
		i, j := network.NodeIndex(p.From), network.NodeIndex(p.To)
		if i < 0 || i >= n || j < 0 || j >= n {
			return d
		}
		return d + delay(i, j)
	}, summary
}

// ParseTierDelay is TierDelayFromEnv's parse and draw on their own: the added delay from node i to
// node j, and a line naming each tier's delay (report.TierDelayLine).
func ParseTierDelay(spec string, tiers []LinkTier, n int, seed uint64) (func(i, j int) time.Duration, string, error) {
	addUs := make([]int64, n)
	jitUs := make([]int64, n)
	seen := map[string]bool{}
	var parts []report.TierDelay
	for _, part := range strings.Split(spec, ",") {
		f := strings.Split(strings.TrimSpace(part), ":")
		if len(f) != 2 && len(f) != 3 {
			return nil, "", fmt.Errorf("part %q is not <tier>:<ms>[:<jitter ms>]", part)
		}
		lo, hi, ok := TierRange(tiers, f[0])
		if !ok || seen[f[0]] {
			return nil, "", fmt.Errorf("part %q: want a SEGMENT_TIERS tier, each once", part)
		}
		seen[f[0]] = true
		ms, err := strconv.Atoi(f[1])
		if err != nil || ms < 0 {
			return nil, "", fmt.Errorf("part %q: delay %q is not a whole number of ms", part, f[1])
		}
		jit := 0
		if len(f) == 3 {
			jit, err = strconv.Atoi(f[2])
			if err != nil || jit < 0 || jit > ms {
				return nil, "", fmt.Errorf("part %q: jitter %q is not a whole number of ms at most the delay", part, f[2])
			}
		}
		for i := lo; i < hi; i++ {
			addUs[i], jitUs[i] = int64(ms)*1000, int64(jit)*1000
		}
		parts = append(parts, report.TierDelay{Tier: f[0], First: lo, Last: hi - 1, Ms: ms, JitterMs: jit})
	}
	delay := func(i, j int) time.Duration {
		us := addUs[i]
		if w := jitUs[i]; w > 0 {
			// uniform over [-w, w] microseconds, by the ordered pair
			us += int64(network.GeoMix(seed^0xde1a_7e9c^uint64(i)<<24^uint64(j))%uint64(2*w+1)) - w // lint:ignore uintcast -- w is a few thousand.
		}
		return time.Duration(us) * time.Microsecond
	}
	return delay, report.TierDelayLine(parts), nil
}
