// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package report

import (
	"fmt"
	"strings"
)

// Tier is one tier of the link tiers' line: its name, its node count, and its down and up rates in Mbps.
type Tier struct {
	Name             string
	Count            int
	DownMbps, UpMbps int
}

// TiersLine is the link tiers' line: each tier with its block of node indices, in the order given.
func TiersLine(tiers []Tier) string {
	parts := make([]string, 0, len(tiers))
	lo := 0
	for _, tr := range tiers {
		parts = append(parts, fmt.Sprintf("%s %d (nodes %d-%d) %d/%d Mbps", tr.Name, tr.Count, lo, lo+tr.Count-1,
			tr.DownMbps, tr.UpMbps))
		lo += tr.Count
	}
	return "link tiers (down/up): " + strings.Join(parts, ", ")
}

// TierDelay is one named tier's part of the tier delay's line: the tier, its first and last node, and the delay
// it adds with its jitter, in whole ms.
type TierDelay struct {
	Tier         string
	First, Last  int
	Ms, JitterMs int
}

// TierDelayLine is the tier delay's line: each named tier's added delay, in the order given.
func TierDelayLine(parts []TierDelay) string {
	ss := make([]string, len(parts))
	for i, p := range parts {
		ss[i] = fmt.Sprintf("%s (nodes %d-%d) +%d ms ± %d ms", p.Tier, p.First, p.Last, p.Ms, p.JitterMs)
	}
	return "added delay on each sending node's egress: " + strings.Join(ss, ", ")
}

// UplinkPopulation is the uplink population's line's values: the nodes after node 0, their arithmetic and
// harmonic mean and their quantiles in Mbps, how many are slow (under half the mean) and datacenter (over twice it),
// and how many sit at the clamp.
type UplinkPopulation struct {
	Nodes                                       int
	ArithMbps, HarmMbps                         float64
	MinMbps, P10Mbps, P50Mbps, P90Mbps, MaxMbps float64
	Slow, DC, Pinned                            int
}

// UplinkPopulationLine is the uplink population's line.
func UplinkPopulationLine(p UplinkPopulation) string {
	return fmt.Sprintf("uplink population: %d nodes, arithmetic mean %.1f Mbps, harmonic mean %.1f Mbps; "+
		"min %.1f p10 %.1f p50 %.1f p90 %.1f max %.1f; slow(<mean/2) %d, dc(>2xmean) %d, at the clamp %d",
		p.Nodes, p.ArithMbps, p.HarmMbps, p.MinMbps, p.P10Mbps, p.P50Mbps, p.P90Mbps, p.MaxMbps, p.Slow, p.DC,
		p.Pinned)
}

// PublishOmitLine is the line of the shards the publisher omits (SEGMENT_FAIL_PUBLISH_WITHHOLD).
func PublishOmitLine(w, total int) string {
	return fmt.Sprintf("failure exposure: publisher omitted %d of %d shards", w, total)
}

// SrcPerPeerLine is the line of a source per-peer cap (SEGMENT_SRC_PER_PEER).
func SrcPerPeerLine(keep, total int) string {
	return fmt.Sprintf("source per-peer cap: %d of %d frames injected", keep, total)
}
