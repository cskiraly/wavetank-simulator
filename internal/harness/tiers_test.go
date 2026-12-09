// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package harness

import (
	"net"
	"testing"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
	"github.com/marcopolo/simnet"
)

// TestSegmentTiers is SEGMENT_TIERS's known answer: meshLinks gives every node its tier's link, in
// blocks by index in the order given, the counts summing to n; and the parse refuses what it should.
func TestSegmentTiers(t *testing.T) {
	const spec = "pools:100:10000/10000,vps:600:500/500,upper:100:200/100,mid:100:100/50,home:100:50/25"
	const n = 1000
	t.Setenv("SEGMENT_TIERS", spec)
	tiers := cell.TiersFromEnv(t, n)
	ups := nodeUplinks(meshLinks(t, n, defaultRate))
	if len(ups) != n {
		t.Fatalf("%d uplinks for %d nodes", len(ups), n)
	}
	downs := make([]int, 0, n)
	for _, l := range meshLinks(t, n, defaultRate) {
		for range l.Count {
			downs = append(downs, l.LinkSettings.Downlink.BitsPerSecond)
		}
	}
	want := []struct {
		lo, hi   int
		down, up int
	}{{0, 100, 10000, 10000}, {100, 700, 500, 500}, {700, 800, 200, 100}, {800, 900, 100, 50}, {900, 1000, 50, 25}}
	of := cell.TierOf(tiers)
	for k, w := range want {
		lo, hi, ok := cell.TierRange(tiers, tiers[k].Name)
		if !ok || lo != w.lo || hi != w.hi {
			t.Errorf("tier %s: range [%d, %d) %v, want [%d, %d)", tiers[k].Name, lo, hi, ok, w.lo, w.hi)
		}
		for i := w.lo; i < w.hi; i++ {
			if ups[i] != w.up*simlibp2p.OneMbps || downs[i] != w.down*simlibp2p.OneMbps || of[i] != k {
				t.Fatalf("node %d: %d/%d bps in tier %d, want %d/%d Mbps in tier %d", i, downs[i], ups[i], of[i], w.down, w.up, k)
			}
		}
	}
	if _, _, ok := cell.TierRange(tiers, "dc"); ok {
		t.Error("a tier named dc found")
	}
	for _, bad := range []string{"a:11:5/5", "a:5:5/5,a:5:5/5", "a:5:5/5,b:4:5/5", "a:10:5", "a:10:0/5", "a:0:5/5,b:10:5/5",
		"a b:10:5/5", ":10:5/5", "a:10:5/5:1", "a:x:5/5", "a:10:5.5/5"} {
		if _, err := cell.ParseTiers(bad, 10); err == nil {
			t.Errorf("parseTiers(%q, 10) accepted", bad)
		}
	}
	if got, err := cell.ParseTiers("a:3:5/2,b:7:20/20", 10); err != nil || len(got) != 2 || got[1].Count != 7 || got[0].Up != 2*simlibp2p.OneMbps {
		t.Errorf("parseTiers: %+v %v", got, err)
	}
}

// TestSegmentTierDelay is SEGMENT_TIER_DELAY's known answer on pq-devnet-2's classes: a packet from
// a node of a named tier takes its tier's delay more, within the jitter, the same for one ordered
// pair every time; a packet from an unnamed tier takes nothing more; and the parse refuses what it
// should.
func TestSegmentTierDelay(t *testing.T) {
	const n = 182
	t.Setenv("SEGMENT_TIERS", "super:127:1000/1000,large:30:100/50,small:25:50/15")
	tiers := cell.TiersFromEnv(t, n)
	delay, line, err := cell.ParseTierDelay("large:15:5,small:40:10", tiers, n, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Log(line)
	var sumL, sumS time.Duration
	minL, maxL, minS, maxS := time.Hour, time.Duration(0), time.Hour, time.Duration(0)
	for i := range n {
		for j := range n {
			d := delay(i, j)
			if d != delay(i, j) {
				t.Fatalf("pair %d->%d draws twice differently", i, j)
			}
			switch {
			case i < 127:
				if d != 0 {
					t.Fatalf("super node %d -> %d: %v added, want 0", i, j, d)
				}
			case i < 157:
				sumL += d
				minL, maxL = min(minL, d), max(maxL, d)
			default:
				sumS += d
				minS, maxS = min(minS, d), max(maxS, d)
			}
		}
	}
	if minL < 10*time.Millisecond || maxL > 20*time.Millisecond || minS < 30*time.Millisecond || maxS > 50*time.Millisecond {
		t.Fatalf("ranges large [%v, %v], small [%v, %v]; want within [10, 20] and [30, 50] ms", minL, maxL, minS, maxS)
	}
	meanL, meanS := sumL/time.Duration(30*n), sumS/time.Duration(25*n)
	if meanL < 14500*time.Microsecond || meanL > 15500*time.Microsecond || meanS < 39*time.Millisecond || meanS > 41*time.Millisecond {
		t.Fatalf("means large %v, small %v; want about 15 and 40 ms", meanL, meanS)
	}
	if maxL-minL < 9*time.Millisecond || maxS-minS < 19*time.Millisecond {
		t.Fatalf("the jitter does not spread: large [%v, %v], small [%v, %v]", minL, maxL, minS, maxS)
	}
	if delay(130, 5) == delay(5, 130) && delay(131, 6) == delay(6, 131) {
		t.Fatal("the delay is symmetric; only the sender's egress adds it")
	}
	for _, bad := range []string{"large:15:20", "none:5", "large:15,large:20", "large:x", "large", "large:1:2:3", "large:-1"} {
		if _, _, err := cell.ParseTierDelay(bad, tiers, n, 1024); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
	// the wrapper adds the sender's delay to the base latency
	base := func(*simnet.Packet) time.Duration { return 7 * time.Millisecond }
	t.Setenv("SEGMENT_TIER_DELAY", "small:40")
	fn, _ := cell.TierDelayFromEnv(t, base, n, 1024)
	addr := func(i int) *net.UDPAddr { return &net.UDPAddr{IP: simnet.IntToPublicIPv4(i), Port: 1} }
	if got := fn(&simnet.Packet{From: addr(170), To: addr(3)}); got != 47*time.Millisecond {
		t.Fatalf("small -> super: %v, want 47ms", got)
	}
	if got := fn(&simnet.Packet{From: addr(3), To: addr(170)}); got != 7*time.Millisecond {
		t.Fatalf("super -> small: %v, want 7ms", got)
	}
}

// TestSmallMembersPermille is the p<permille> rule's known answer: each node of the tier in each
// topic on its own, near the given share over many draws, the other tiers as their rules say.
func TestSmallMembersPermille(t *testing.T) {
	const n = 182
	t.Setenv("SEGMENT_TIERS", "super:127:1000/1000,large:30:100/50,small:25:50/15")
	tiers := cell.TiersFromEnv(t, n)
	m, all := smallMembers(t, "test", "super:all,large:p125,small:p125", 16, tiers, n, 1024, 0x5a11_0004)
	if all {
		t.Fatal("reported every node in every topic")
	}
	in := 0
	for s := range 16 {
		for i := range n {
			switch {
			case i < 127 && !m[s][i]:
				t.Fatalf("super node %d not in topic %d", i, s)
			case i >= 127 && m[s][i]:
				in++
			}
		}
	}
	// 55 nodes x 16 topics x 0.125 = 110; the draw's sd is about 9.8
	if in < 80 || in > 140 {
		t.Fatalf("%d (node, topic) pairs of large and small, want about 110", in)
	}
	m2, _ := smallMembers(t, "test", "super:all,large:p125,small:p125", 16, tiers, n, 1024, 0x5a11_0004)
	for s := range 16 {
		for i := range n {
			if m[s][i] != m2[s][i] {
				t.Fatal("the draw is not the seed's")
			}
		}
	}
	m0, _ := smallMembers(t, "test", "super:all,large:p0,small:p1000", 4, tiers, n, 1024, 1)
	for s := range 4 {
		for i := 127; i < n; i++ {
			if m0[s][i] != (i >= 157) {
				t.Fatalf("p0 and p1000: node %d topic %d is %v", i, s, m0[s][i])
			}
		}
	}
}
