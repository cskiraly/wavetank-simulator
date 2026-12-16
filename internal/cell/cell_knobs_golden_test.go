// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell_test

// The network's knob readers that print nothing on a passing cell: the link tiers and the delay they add, the link
// rates, the class counts, the regime rule and the segment size, the graph's degree, seed and edges, the fault sets
// and the deadline, and the heterogeneity sweep's uplink population. Under the knob settings the studies' cells use,
// and under the defaults, this test prints what each reader returns, and the error each parse gives for a bad spec. It
// compares the result with testdata/cell/networkknobs.golden, byte for byte. It was written before these readers moved
// out of the harness, and it pins what they gave before the move. A reader that refuses a knob ends the test with
// t.Fatalf, so this test cannot print a refusal.
//
// go test -run '^TestCellGolden' ./internal/cell -update-goldens writes the file afresh.

import (
	"crypto/md5"
	"fmt"
	"net"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/golden"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
	"github.com/marcopolo/simnet"
)

// goldenNetworkKnobs is every knob TestCellGoldenNetworkKnobs's readers read.
var goldenNetworkKnobs = []string{
	"SEGMENT_TIERS", "SEGMENT_TIER_DELAY", "SEGMENT_UP_MBPS", "SEGMENT_DOWN_MBPS", "SEGMENT_MESH_MBPS",
	"SEGMENT_BUILDER_UP_MBPS", "SEGMENT_DATACENTER_PCT", "SEGMENT_DATACENTER_MBPS", "SEGMENT_SLOW_PCT",
	"SEGMENT_SLOW_UP_MBPS", "SEGMENT_SLOW_DOWN_MBPS", "SEGMENT_UPLINK_SIGMA", "SEGMENT_UPLINK_MEAN",
	"SEGMENT_UPLINK_CLAMP", "SEGMENT_A_REGIME_RULE", "SEGMENT_A_REGIME_RTT_MS", "SEGMENT_PAYLOAD_BYTES",
	"SEGMENT_SIZE_BYTES", "SEGMENT_STRICT", "SEGMENT_DEGREE", "SEGMENT_SEED", "SEGMENT_FAIL_WITHHOLD_PCT",
	"SEGMENT_FAIL_IDW_SPOOF_PCT", "SEGMENT_FAIL_PUBLISH_NARROW", "SEGMENT_SRC_PER_PEER", "SEGMENT_DEADLINE_MS",
}

// goldenKnobs clears every knob of goldenNetworkKnobs, then sets the pairs given, and returns them as one line.
func goldenKnobs(t *testing.T, kv ...string) string {
	t.Helper()
	for _, k := range goldenNetworkKnobs {
		t.Setenv(k, "")
	}
	var parts []string
	for i := 0; i+1 < len(kv); i += 2 {
		t.Setenv(kv[i], kv[i+1])
		parts = append(parts, kv[i]+"="+kv[i+1])
	}
	if len(parts) == 0 {
		return "defaults"
	}
	return strings.Join(parts, " ")
}

// goldenRuns writes a list of ints as runs, value x count.
func goldenRuns(xs []int) string {
	var parts []string
	for i := 0; i < len(xs); {
		j := i
		for j < len(xs) && xs[j] == xs[i] {
			j++
		}
		parts = append(parts, fmt.Sprintf("%dx%d", xs[i], j-i))
		i = j
	}
	return fmt.Sprintf("%d [%s]", len(xs), strings.Join(parts, " "))
}

// goldenSet writes a node set as its sorted members.
func goldenSet(s map[int]bool) string {
	if s == nil {
		return "nil"
	}
	idx := make([]int, 0, len(s))
	for i, ok := range s {
		if ok {
			idx = append(idx, i)
		}
	}
	sort.Ints(idx)
	return fmt.Sprintf("%d %v", len(idx), idx)
}

// goldenSum is a list's length and md5, for a list too long to print.
func goldenSum(v any, n int) string {
	return fmt.Sprintf("%d, md5 %x", n, md5.Sum([]byte(fmt.Sprint(v))))
}

func TestCellGoldenNetworkKnobs(t *testing.T) {
	var b strings.Builder
	goldenKnobs(t)
	goldenTiers(t, &b)
	goldenLinks(t, &b)
	goldenGraph(t, &b)
	goldenFaults(t, &b)
	goldenSigma(t, &b)
	golden.Check(t, "cell", "networkknobs", b.String())
}

// goldenPQ100 is a SEGMENT_TIERS network of 100 nodes in five tiers, from pools to home links.
const goldenPQ100 = "pools:10:10000/10000,vps:60:500/500,upper:10:200/100,mid:10:100/50,home:10:50/25"

func goldenTiers(t *testing.T, b *strings.Builder) {
	const n = 100
	fmt.Fprintln(b, "# the link tiers")
	fmt.Fprintf(b, "%s: tiers nil %v\n", goldenKnobs(t), cell.TiersFromEnv(t, n) == nil)
	fmt.Fprintf(b, "%s:\n", goldenKnobs(t, "SEGMENT_TIERS", goldenPQ100))
	tiers := cell.TiersFromEnv(t, n)
	for _, tr := range tiers {
		fmt.Fprintf(b, "  tier %s: %d nodes, down %d, up %d bit/s\n", tr.Name, tr.Count, tr.Down, tr.Up)
	}
	fmt.Fprintf(b, "  %s\n", cell.TiersLine(tiers))
	for _, l := range cell.TierLinks(tiers) {
		fmt.Fprintf(b, "  link block: %d nodes, down %d, up %d bit/s\n", l.Count,
			l.LinkSettings.Downlink.BitsPerSecond, l.LinkSettings.Uplink.BitsPerSecond)
	}
	fmt.Fprintf(b, "  tier of each node: %s\n", goldenRuns(cell.TierOf(tiers)))
	for _, name := range []string{"pools", "vps", "upper", "mid", "home", "none"} {
		lo, hi, ok := cell.TierRange(tiers, name)
		fmt.Fprintf(b, "  range of %s: [%d, %d) %v\n", name, lo, hi, ok)
	}
	pqsub := "pools:100:10000/10000,vps:75:500/500,upper:6:200/100,mid:6:100/50"
	sub, err := cell.ParseTiers(pqsub, 187)
	fmt.Fprintf(b, "parse %q at 187: %v\n  %s\n", pqsub, err, cell.TiersLine(sub))
	for _, bad := range []string{"", "pools:10:10000/10000", "pools:10", ":100:1/1", "a b:100:1/1", "a:10:1/1,a:90:1/1",
		"a:0:1/1", "a:x:1/1", "a:100:1", "a:100:0/1", "a:100:1/x", "a:60:1/1,b:41:1/1"} {
		_, err := cell.ParseTiers(bad, n)
		fmt.Fprintf(b, "parse %q at %d: %v\n", bad, n, err)
	}

	fmt.Fprintln(b, "# the delay the tiers add")
	fmt.Fprintf(b, "%s:\n", goldenKnobs(t, "SEGMENT_TIERS", goldenPQ100))
	fn, summary := cell.TierDelayFromEnv(t, nil, n, 1024)
	fmt.Fprintf(b, "  latency function nil %v, summary %q\n", fn == nil, summary)
	const spec = "mid:15:5,home:40:10"
	fmt.Fprintf(b, "%s:\n", goldenKnobs(t, "SEGMENT_TIERS", goldenPQ100, "SEGMENT_TIER_DELAY", spec))
	for _, base := range []simlibp2p.LatencyFunc{nil, func(*simnet.Packet) time.Duration { return 7 * time.Millisecond }} {
		fn, summary := cell.TierDelayFromEnv(t, base, n, 1024)
		fmt.Fprintf(b, "  base nil %v: %s\n", base == nil, summary)
		addr := func(i int) *net.UDPAddr { return &net.UDPAddr{IP: simnet.IntToPublicIPv4(i), Port: 1} }
		for _, p := range [][2]int{{0, 1}, {85, 3}, {3, 85}, {95, 3}, {99, 0}, {99, 100}} {
			fmt.Fprintf(b, "    packet %d -> %d: %v\n", p[0], p[1], fn(&simnet.Packet{From: addr(p[0]), To: addr(p[1])}))
		}
	}
	for _, seed := range []uint64{7, 1024} {
		delay, _, err := cell.ParseTierDelay(spec, tiers, n, seed)
		var all []int64
		var sum time.Duration
		for i := range n {
			for j := range n {
				d := delay(i, j)
				sum += d
				all = append(all, d.Microseconds())
			}
		}
		fmt.Fprintf(b, "parse %q, seed %d: error %v; every pair's delay: sum %v, %s; 85->1 %v, 1->85 %v, 95->1 %v\n",
			spec, seed, err, sum, goldenSum(all, len(all)), delay(85, 1), delay(1, 85), delay(95, 1))
	}
	for _, bad := range []string{"mid:15:20", "none:5", "mid:15,mid:20", "mid:x", "mid", "mid:1:2:3", "mid:-1", "mid:15:x"} {
		_, _, err := cell.ParseTierDelay(bad, tiers, n, 7)
		fmt.Fprintf(b, "parse %q: %v\n", bad, err)
	}
}

func goldenLinks(t *testing.T, b *strings.Builder) {
	fmt.Fprintln(b, "# the link rates")
	fmt.Fprintf(b, "%s:\n", goldenKnobs(t, "SEGMENT_UP_MBPS", "50", "SEGMENT_DOWN_MBPS", "0", "SEGMENT_MESH_MBPS", "x",
		"SEGMENT_SLOW_UP_MBPS", "-3"))
	for _, k := range []string{"SEGMENT_UP_MBPS", "SEGMENT_DOWN_MBPS", "SEGMENT_MESH_MBPS", "SEGMENT_SLOW_UP_MBPS",
		"SEGMENT_BUILDER_UP_MBPS"} {
		fmt.Fprintf(b, "  %s, default 123: %d bit/s\n", k, cell.EnvMbps(k, 123))
	}

	fmt.Fprintln(b, "# the datacenter and slow counts")
	for _, c := range []struct {
		n  int
		kv []string
	}{
		{100, nil},
		{100, []string{"SEGMENT_DATACENTER_PCT", "20"}},
		{1024, []string{"SEGMENT_DATACENTER_PCT", "20"}},
		{100, []string{"SEGMENT_SLOW_PCT", "10"}},
		{1024, []string{"SEGMENT_SLOW_PCT", "33"}},
		{100, []string{"SEGMENT_DATACENTER_PCT", "20", "SEGMENT_SLOW_PCT", "30"}},
		{100, []string{"SEGMENT_DATACENTER_PCT", "50", "SEGMENT_SLOW_PCT", "50"}},
		{100, []string{"SEGMENT_DATACENTER_PCT", "0", "SEGMENT_SLOW_PCT", "100"}},
	} {
		kv := goldenKnobs(t, c.kv...)
		dc, slow := cell.MeshLinkCounts(t, c.n)
		fmt.Fprintf(b, "%s at %d: datacenter %d, slow %d\n", kv, c.n, dc, slow)
	}

	fmt.Fprintln(b, "# the regime rule")
	const n = 100
	goldenKnobs(t, "SEGMENT_TIERS", goldenPQ100)
	links := cell.TierLinks(cell.TiersFromEnv(t, n))
	links[len(links)-1].LinkSettings.Uplink.BitsPerSecond = 0 // the home block on no uplink: R is 0
	for _, kv := range [][]string{
		nil,
		{"SEGMENT_A_REGIME_RULE", "1", "SEGMENT_PAYLOAD_BYTES", "393216"},
		{"SEGMENT_A_REGIME_RULE", "1", "SEGMENT_PAYLOAD_BYTES", "1048576", "SEGMENT_A_REGIME_RTT_MS", "80"},
		{"SEGMENT_A_REGIME_RULE", "1", "SEGMENT_PAYLOAD_BYTES", "131072", "SEGMENT_A_REGIME_RTT_MS", "x"},
	} {
		fmt.Fprintf(b, "%s:\n", goldenKnobs(t, kv...))
		rr := cell.RegimeRuleFor(t, links, n)
		fmt.Fprintf(b, "  active %v, rtt %v, bytes %d, uplinks %d\n", rr.Active, rr.RTT, rr.Bytes, len(rr.Uplink))
		if !rr.Active {
			continue
		}
		for _, i := range []int{0, 10, 70, 80, 90} {
			fmt.Fprintf(b, "  node %d: uplink %d, R %.6f, push degree %d\n", i, rr.Uplink[i], rr.R(i), rr.Degree(i))
		}
	}

	fmt.Fprintln(b, "# the segment size")
	for _, kv := range [][]string{nil, {"SEGMENT_SIZE_BYTES", "16384"}, {"SEGMENT_SIZE_BYTES", "32768"}} {
		fmt.Fprintf(b, "%s: %d B\n", goldenKnobs(t, kv...), cell.SegmentSizeBytes(t))
	}
}

func goldenGraph(t *testing.T, b *strings.Builder) {
	fmt.Fprintln(b, "# the graph's degree, seed and edges")
	for _, c := range []struct {
		n      int
		degree string
	}{{100, ""}, {100, "70"}, {100, "16"}, {1024, "70"}, {16, ""}, {15, ""}, {11, "20"}, {9, "3"}, {5, "1"}, {100, "-5"}} {
		kv := goldenKnobs(t, "SEGMENT_DEGREE", c.degree)
		fmt.Fprintf(b, "%s at %d: degree %d\n", kv, c.n, cell.ConnectivityDegree(t, c.n))
	}
	for _, seed := range []string{"", "1026", "18446744073709551615"} {
		fmt.Fprintf(b, "%s: seed %d\n", goldenKnobs(t, "SEGMENT_SEED", seed), cell.MeshGraphSeed(t))
	}
	for _, c := range []struct {
		n          int
		kv         []string
		first, end int
	}{
		{100, nil, 0, 4},
		{100, []string{"SEGMENT_SEED", "1026"}, 0, 4},
		{100, []string{"SEGMENT_DEGREE", "16", "SEGMENT_SEED", "1024"}, 0, 4},
		{500, nil, 0, 4},
	} {
		kv := goldenKnobs(t, c.kv...)
		edges := cell.MeshGraph(t, c.n)
		ds := network.Degrees(c.n, edges)
		lo, hi := ds[0], ds[0]
		for _, d := range ds {
			lo, hi = min(lo, d), max(hi, d)
		}
		fmt.Fprintf(b, "%s at %d: edges %s; degrees %d to %d, connected %v; first %v\n", kv, c.n,
			goldenSum(edges, len(edges)), lo, hi, network.Connected(c.n, edges), edges[c.first:c.end])
	}
}

func goldenFaults(t *testing.T, b *strings.Builder) {
	fmt.Fprintln(b, "# the fault sets")
	for _, c := range []struct {
		n  int
		kv []string
	}{
		{100, nil},
		{100, []string{"SEGMENT_FAIL_WITHHOLD_PCT", "10", "SEGMENT_FAIL_IDW_SPOOF_PCT", "10"}},
		{100, []string{"SEGMENT_FAIL_WITHHOLD_PCT", "33", "SEGMENT_FAIL_IDW_SPOOF_PCT", "50"}},
		{100, []string{"SEGMENT_FAIL_WITHHOLD_PCT", "60", "SEGMENT_SEED", "1026"}},
		{10, []string{"SEGMENT_FAIL_WITHHOLD_PCT", "5", "SEGMENT_FAIL_IDW_SPOOF_PCT", "99"}},
		{1024, []string{"SEGMENT_FAIL_WITHHOLD_PCT", "20", "SEGMENT_FAIL_IDW_SPOOF_PCT", "20"}},
	} {
		kv := goldenKnobs(t, c.kv...)
		wh, sp := cell.FailWithholdSet(t, c.n), cell.FailSpoofSet(t, c.n)
		if c.n > 100 {
			fmt.Fprintf(b, "%s at %d: withholders %s; spoofers %s\n", kv, c.n, goldenSum(goldenSet(wh), len(wh)),
				goldenSum(goldenSet(sp), len(sp)))
			continue
		}
		fmt.Fprintf(b, "%s at %d: withholders %s; spoofers %s\n", kv, c.n, goldenSet(wh), goldenSet(sp))
	}
	for _, kv := range [][]string{
		nil,
		{"SEGMENT_FAIL_PUBLISH_NARROW", "2:3"},
		{"SEGMENT_FAIL_PUBLISH_NARROW", "2:3", "SEGMENT_FAIL_WITHHOLD_PCT", "10", "SEGMENT_FAIL_IDW_SPOOF_PCT", "10"},
		{"SEGMENT_FAIL_PUBLISH_NARROW", "1:5", "SEGMENT_FAIL_WITHHOLD_PCT", "33", "SEGMENT_DATACENTER_PCT", "20",
			"SEGMENT_SLOW_PCT", "10"},
	} {
		kv := goldenKnobs(t, kv...)
		w, holders := cell.NarrowHolders(t, 100)
		fmt.Fprintf(b, "%s at 100: narrow %d, holders %v\n", kv, w, holders)
	}
	for _, v := range []string{"", "1", "3"} {
		fmt.Fprintf(b, "%s: source frames per mesh peer %d\n", goldenKnobs(t, "SEGMENT_SRC_PER_PEER", v), cell.SrcPerPeer(t))
	}
	for _, v := range []string{"", "3000", "250"} {
		fmt.Fprintf(b, "%s: deadline %v\n", goldenKnobs(t, "SEGMENT_DEADLINE_MS", v), cell.FailureDeadline(t))
	}
}

func goldenSigma(t *testing.T, b *strings.Builder) {
	fmt.Fprintln(b, "# the heterogeneity sweep")
	base := 50 * simlibp2p.OneMbps
	for _, c := range []struct {
		n  int
		kv []string
	}{
		{100, nil},
		{100, []string{"SEGMENT_UPLINK_SIGMA", "0"}},
		{1, []string{"SEGMENT_UPLINK_SIGMA", "0.6"}},
		{100, []string{"SEGMENT_UPLINK_SIGMA", "0.6"}},
		{100, []string{"SEGMENT_UPLINK_SIGMA", "0.6", "SEGMENT_SEED", "1026"}},
		{100, []string{"SEGMENT_UPLINK_SIGMA", "1.0", "SEGMENT_UPLINK_MEAN", "harmonic"}},
		{100, []string{"SEGMENT_UPLINK_SIGMA", "1.5", "SEGMENT_UPLINK_MEAN", "arithmetic"}},
		{100, []string{"SEGMENT_UPLINK_SIGMA", "1.0", "SEGMENT_UPLINK_CLAMP", "3"}},
		{500, []string{"SEGMENT_UPLINK_SIGMA", "0.8"}},
	} {
		kv := goldenKnobs(t, c.kv...)
		ups := cell.SigmaUplinks(t, c.n, base)
		slowN, dcN := cell.SigmaNodeClasses(t, c.n)
		fmt.Fprintf(b, "%s at %d: sweep on %v, node classes slow %v, dc %v\n", kv, c.n, cell.SigmaSweepOn(t, c.n), slowN, dcN)
		if ups == nil {
			fmt.Fprintln(b, "  uplinks nil")
			continue
		}
		slow, dc := cell.SigmaClasses(ups)
		fmt.Fprintf(b, "  uplinks %s; first %v\n  classes slow %v, dc %v\n  %s\n", goldenSum(ups, len(ups)), ups[:6],
			slow, dc, cell.SigmaLinkLine(ups))
	}
	slow, dc := cell.SigmaClasses([]int{5})
	fmt.Fprintf(b, "classes of a one-node draw: slow %v, dc %v\n", slow, dc)
}
