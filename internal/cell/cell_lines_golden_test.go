// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell_test

// The network's readers that print a line on a passing cell: the link classes and the links they flatten to, the
// shards the publisher omits under SEGMENT_FAIL_PUBLISH_WITHHOLD, and the frames a source per-peer cap leaves out.
// Under the knob settings the studies' cells use, and under the defaults, this test prints what each reader returns:
// its values, then the line it returns for the harness to print, when there is one.
// It compares the result with testdata/cell/networklines.golden, byte for byte. It was written before these
// readers moved out of the harness, and it pins what they gave before the move: their values first, then also
// their lines, since the readers return the lines they used to print. TestCellGoldenNetworkKnobs pins the tiers'
// line, the tier delay's line and the uplink population's line on their own.
//
// go test -run '^TestCellGolden' ./internal/cell -update-goldens writes the file afresh.

import (
	"fmt"
	"strings"
	"testing"

	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/golden"
	"github.com/cskiraly/wavetank-simulator/internal/network"
)

// goldenLineKnobs is goldenKnobs, which also clears the knobs that only this test's readers read.
func goldenLineKnobs(t *testing.T, kv ...string) string {
	t.Helper()
	for _, k := range []string{"SEGMENT_FLOW_BUCKETS", "SEGMENT_FAIL_PUBLISH_WITHHOLD"} {
		t.Setenv(k, "")
	}
	return goldenKnobs(t, kv...)
}

// goldenClasses writes link classes as name, count and up/down in bit/s.
func goldenClasses(cs []network.LinkClass) string {
	parts := make([]string, 0, len(cs))
	for _, c := range cs {
		parts = append(parts, fmt.Sprintf("%s %d %d/%d", c.Name, c.Count, c.Up, c.Down))
	}
	return strings.Join(parts, ", ")
}

// goldenLinkList writes links as count, then down and up with each direction's MTU, burst window and flow buckets.
func goldenLinkList(ls []simlibp2p.NodeLinkSettingsAndCount) string {
	parts := make([]string, 0, len(ls))
	for _, l := range ls {
		d, u := l.LinkSettings.Downlink, l.LinkSettings.Uplink
		parts = append(parts, fmt.Sprintf("%d x down %d (%d, %v, %d) up %d (%d, %v, %d)", l.Count,
			d.BitsPerSecond, d.MTU, d.BurstWindow, d.FlowBucketCount, u.BitsPerSecond, u.MTU, u.BurstWindow,
			u.FlowBucketCount))
	}
	return strings.Join(parts, "; ")
}

// goldenLine writes a reader's line under its values, labelled, when there is one.
func goldenLine(b *strings.Builder, label, line string) {
	if line != "" {
		fmt.Fprintf(b, "  %s: %s\n", label, line)
	}
}

func TestCellGoldenNetworkLines(t *testing.T) {
	var b strings.Builder
	goldenLineKnobs(t)
	goldenLinkClasses(t, &b)
	goldenOmits(t, &b)
	golden.Check(t, "cell", "networklines", b.String())
}

func goldenLinkClasses(t *testing.T, b *strings.Builder) {
	fmt.Fprintln(b, "# the link classes and the links")
	for _, c := range []struct {
		n, rate int
		kv      []string
	}{
		{100, network.DefaultRate, nil},
		{100, 20 * simlibp2p.OneMbps, nil},
		{100, 500 * simlibp2p.OneMbps, nil},
		{1, network.DefaultRate, nil},
		{100, network.DefaultRate, []string{"SEGMENT_MESH_MBPS", "100"}},
		{100, network.DefaultRate, []string{"SEGMENT_UP_MBPS", "50"}},
		{100, network.DefaultRate, []string{"SEGMENT_UP_MBPS", "50", "SEGMENT_DOWN_MBPS", "100"}},
		{100, network.DefaultRate, []string{"SEGMENT_DOWN_MBPS", "100", "SEGMENT_MESH_MBPS", "20"}},
		{100, network.DefaultRate, []string{"SEGMENT_BUILDER_UP_MBPS", "1000"}},
		{100, network.DefaultRate, []string{"SEGMENT_BUILDER_UP_MBPS", "1000", "SEGMENT_DATACENTER_PCT", "20"}},
		{100, network.DefaultRate, []string{"SEGMENT_DATACENTER_PCT", "20", "SEGMENT_DATACENTER_MBPS", "2000",
			"SEGMENT_SLOW_PCT", "10"}},
		{100, network.DefaultRate, []string{"SEGMENT_SLOW_PCT", "30", "SEGMENT_SLOW_UP_MBPS", "5",
			"SEGMENT_SLOW_DOWN_MBPS", "20"}},
		{100, network.DefaultRate, []string{"SEGMENT_SLOW_PCT", "30", "SEGMENT_SLOW_UP_MBPS", "5"}},
		{1024, network.DefaultRate, []string{"SEGMENT_DATACENTER_PCT", "20", "SEGMENT_SLOW_PCT", "10"}},
		{100, network.DefaultRate, []string{"SEGMENT_DATACENTER_PCT", "20", "SEGMENT_FLOW_BUCKETS", "4"}},
	} {
		kv := goldenLineKnobs(t, c.kv...)
		cs, cline := cell.LinkClasses(t, c.n, c.rate)
		ls, lline := cell.MeshLinks(t, c.n, c.rate)
		fmt.Fprintf(b, "%s at %d, rate %d:\n  classes %s\n  links %s\n", kv, c.n, c.rate, goldenClasses(cs),
			goldenLinkList(ls))
		goldenLine(b, "classes' line", cline)
		goldenLine(b, "links' line", lline)
	}

	fmt.Fprintln(b, "# the classes and the links under the heterogeneity sweep")
	for _, c := range []struct {
		n  int
		kv []string
	}{
		{100, []string{"SEGMENT_UPLINK_SIGMA", "0.6"}},
		{100, []string{"SEGMENT_UPLINK_SIGMA", "1.0", "SEGMENT_UPLINK_MEAN", "harmonic", "SEGMENT_BUILDER_UP_MBPS",
			"1000"}},
		{500, []string{"SEGMENT_UPLINK_SIGMA", "0.8", "SEGMENT_UP_MBPS", "50", "SEGMENT_DOWN_MBPS", "100",
			"SEGMENT_SEED", "1026"}},
	} {
		kv := goldenLineKnobs(t, c.kv...)
		cs, cline := cell.LinkClasses(t, c.n, network.DefaultRate)
		ls, lline := cell.MeshLinks(t, c.n, network.DefaultRate)
		fmt.Fprintf(b, "%s at %d:\n  classes %s; first %s\n  links %s; first %s\n", kv, c.n,
			goldenSum(cs, len(cs)), goldenClasses(cs[:4]), goldenSum(ls, len(ls)), goldenLinkList(ls[:4]))
		goldenLine(b, "classes' line", cline)
		goldenLine(b, "links' line", lline)
	}

	fmt.Fprintln(b, "# the links under SEGMENT_TIERS")
	for _, kv := range [][]string{
		{"SEGMENT_TIERS", goldenPQ100},
		{"SEGMENT_TIERS", goldenPQ100, "SEGMENT_FLOW_BUCKETS", "4"},
	} {
		kv := goldenLineKnobs(t, kv...)
		ls, line := cell.MeshLinks(t, 100, network.DefaultRate)
		fmt.Fprintf(b, "%s at 100:\n  links %s\n", kv, goldenLinkList(ls))
		goldenLine(b, "links' line", line)
	}
}

func goldenOmits(t *testing.T, b *strings.Builder) {
	fmt.Fprintln(b, "# the shards the publisher omits")
	for _, c := range []struct {
		total int
		kv    []string
	}{
		{64, nil},
		{64, []string{"SEGMENT_FAIL_PUBLISH_WITHHOLD", "1"}},
		{64, []string{"SEGMENT_FAIL_PUBLISH_WITHHOLD", "5"}},
		{64, []string{"SEGMENT_FAIL_PUBLISH_WITHHOLD", "5", "SEGMENT_SEED", "1026"}},
		{128, []string{"SEGMENT_FAIL_PUBLISH_WITHHOLD", "40"}},
		{2, []string{"SEGMENT_FAIL_PUBLISH_WITHHOLD", "1"}},
	} {
		kv := goldenLineKnobs(t, c.kv...)
		omit, line := cell.FailPublishOmit(t, c.total)
		fmt.Fprintf(b, "%s of %d: %s\n", kv, c.total, goldenSet(omit))
		goldenLine(b, "line", line)
	}

	fmt.Fprintln(b, "# the frames a source per-peer cap leaves out")
	for _, c := range []struct {
		total, keep int
		kv          []string
	}{
		{64, 64, nil},
		{64, 100, nil},
		{64, 60, nil},
		{64, 8, nil},
		{64, 8, []string{"SEGMENT_SEED", "1026"}},
		{128, 1, nil},
	} {
		kv := goldenLineKnobs(t, c.kv...)
		omit, line := cell.SrcPerPeerOmit(t, c.total, c.keep)
		fmt.Fprintf(b, "%s, keep %d of %d: %s\n", kv, c.keep, c.total, goldenSet(omit))
		goldenLine(b, "line", line)
	}
}
