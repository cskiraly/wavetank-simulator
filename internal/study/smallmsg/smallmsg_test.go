// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

// This test checks smallmsg.go's code; the helper here serves only it.

import (
	"context"
	"sort"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
)

func newSmallCPUs(n int, cfg smallConfig) []*smallCPU {
	out := make([]*smallCPU, n)
	for i := range out {
		out[i] = newSmallCPU(cfg)
	}
	return out
}

// TestSmallCPUQueue is the verification queue's known answer: B validations arriving at once on w
// workers at c each end ceil(B/w)·c after they arrive, the last having waited (ceil(B/w)-1)·c, and
// the CPU counts B·c busy; a node's own message passes at once and is not counted.
func TestSmallCPUQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const b, w, c = 10, 4, 3 * time.Millisecond
		cpu := newSmallCPUs(1, smallConfig{verify: c, workers: w})[0]
		cpu.self = "me"
		start := time.Now()
		if r := cpu.validate(context.Background(), "me", nil); r != pubsub.ValidationAccept || time.Since(start) != 0 {
			t.Errorf("own message: %v after %v, want accepted at once", r, time.Since(start))
		}
		var wg sync.WaitGroup
		var mu sync.Mutex
		var last time.Duration
		for range b {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if r := cpu.validate(context.Background(), "other", nil); r != pubsub.ValidationAccept {
					t.Errorf("validation result %v", r)
				}
				mu.Lock()
				last = max(last, time.Since(start))
				mu.Unlock()
			}()
		}
		wg.Wait()
		rounds := (b + w - 1) / w
		if want := time.Duration(rounds) * c; last != want {
			t.Errorf("last validation ended %v after the burst, want %v", last, want)
		}
		busy, calls, waits := cpu.reset()
		if busy != b*c || calls != b {
			t.Errorf("busy %v over %d calls, want %v over %d", busy, calls, b*c, b)
		}
		sort.Slice(waits, func(i, j int) bool { return waits[i] < waits[j] })
		if want := time.Duration(rounds-1) * c; waits[len(waits)-1] != want {
			t.Errorf("longest wait %v, want %v", waits[len(waits)-1], want)
		}
	})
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

// TestSegShapesCoded checks which SMSG_SEG_SHAPES values count as a coded group for cell.ConfigFromEnvShaped: one
// with a kind's parity above 0 does, and one that is empty, uncoded throughout or unreadable doesn't.
func TestSegShapesCoded(t *testing.T) {
	for spec, want := range map[string]bool{
		"":                              false,
		"aggregates:17+0":               false,
		"aggregates:17+17":              true,
		"votes:1+0,aggregates:17+17":    true,
		"aggregates:17+0,block:64+0":    false,
		"aggregates":                    false,
		"aggregates:17":                 false,
		"aggregates:17+x":               false,
		"aggregates:17+-1,block:4+0":    false,
		"bad,aggregates:4+1":            true,
		"aggregates:4+1,aggregates:4+0": true,
	} {
		if got := segShapesCoded(spec); got != want {
			t.Errorf("segShapesCoded(%q) = %v, want %v", spec, got, want)
		}
	}
}
