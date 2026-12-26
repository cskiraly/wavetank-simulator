// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

// A mixed network: some nodes follow Gossipsub-Plus (and Gossipsub-PushPull, when the cell has it), the others are stock
// gossipsub.
//
//	SMSG_ADOPT=<p>          p percent of each class's nodes follow the cell's rules: Gossipsub-Plus's on requests and
//	                        announcements with their limits, and SMSG_PP_KINDS. The share holds among a class's cut-off
//	                        nodes and among its others (SMSG_CUTOFF_PCT). Each slot's report gets lines for the
//	                        adopting nodes and for the unchanged ones, by class. Without it every node follows them

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
)

// smallAdopt is a cell's adopting nodes; nil without SMSG_ADOPT, when every node follows the rules.
type smallAdopt struct{ is []bool }

func newSmallAdopt(t cell.TB, v *cell.MeshVariant, w *smallWorkload, cut *smallCut, seed uint64) *smallAdopt {
	t.Helper()
	s := scenario.Getenv("SMSG_ADOPT")
	if s == "" {
		return nil
	}
	pct, err := strconv.Atoi(s)
	if err != nil || pct < 1 || pct > 99 {
		t.Fatalf("bad SMSG_ADOPT %q (want 1 to 99)", s)
	}
	if v.Plus == nil {
		t.Fatalf("SMSG_ADOPT needs SEGMENT_ARMS=whole with Gossipsub-Plus's knobs: without them there is nothing to adopt")
	}
	a := &smallAdopt{is: smallAdopting(w.class, w.classes, pct, seed, cut)}
	var of strings.Builder
	for _, name := range w.classes {
		k := 0
		for i, is := range a.is {
			if is && w.class[i] == name {
				k++
			}
		}
		fmt.Fprintf(&of, " %s %d", name, k)
	}
	t.Logf("      adopting nodes (SMSG_ADOPT=%d): they follow the cell's rules, the others stay stock gossipsub;%s", pct, of.String())
	v.Plus.Adopts = func(i int) bool { return a.is[i] }
	return a
}

// smallAdopting picks pct percent of each class's cut-off nodes and of its others (rounded, at least one where there are
// any), by a hash of the seed and the node's index, so a larger share adds nodes to a smaller one's.
func smallAdopting(class, classes []string, pct int, seed uint64, cut *smallCut) []bool {
	is := make([]bool, len(class))
	key := func(i int) uint64 { return network.Mix64(seed ^ 0xAD0B7AD0B7AD0B70 ^ uint64(i)<<20) } // lint:ignore uintcast -- a node index.
	for _, name := range classes {
		for _, cutOff := range []bool{true, false} {
			var of []int
			for i, c := range class {
				if c == name && (cut != nil && cut.is[i]) == cutOff {
					of = append(of, i)
				}
			}
			if len(of) == 0 {
				continue
			}
			slices.SortFunc(of, func(a, b int) int { return cmp.Compare(key(a), key(b)) })
			for _, i := range of[:max(1, (pct*len(of)+50)/100)] {
				is[i] = true
			}
		}
	}
	return is
}

// report reads a slot over the adopting nodes and over the unchanged ones: each class's arrivals of the votes (cut off at
// deadline) and of every background kind, and its bytes, at the nodes that aren't cut off, and the arrivals at the cut-off
// nodes of every class together. written is what node i has written on gossipsub in the slot, and runs how many of the
// rules' pieces its router runs, of how many (gossipsub.Plus.Runs): an adopting node has to run all of them and another
// one none, or the cell fails.
func (a *smallAdopt) report(t cell.TB, w smallWorkload, own []*smallTracer, rec *smallRecords, cut *smallCut, first int, slotStart time.Time, deadline time.Duration, written func(i int) int64, runs func(i int) (on, of int)) {
	if a == nil {
		return
	}
	t.Helper()
	n := len(own)
	read, off := 0, 0
	for i := range n {
		on, of := runs(i)
		if of == 0 {
			continue
		}
		read++
		if want := map[bool]int{true: of}[a.is[i]]; on != want {
			off++
			t.Errorf("node %d: its router runs %d of the rules' %d pieces that can be read, want %d (picked to adopt them: %t)", i, on, of, want, a.is[i])
		}
	}
	t.Logf("        adopting nodes: %d of %d routers read, %d of them not as picked", read, n, off)
	arrivals := func(who string, in func(int) bool) {
		for x, k := range w.kinds {
			from, to, cutoff := first+k.first, first+k.first+k.spec.topics*k.spec.count, k.spec.cutoff
			if x == 0 {
				from, to, cutoff = first, first+w.votes, deadline
			}
			ds, cens, by, _, _ := smallPairs(w, rec, from, to, n, func(k int) bool { return !rec.skipped[k].Load() }, in, slotStart.Add(cutoff).UnixNano())
			if len(ds)+cens == 0 {
				continue
			}
			p50, p90, p99, _ := smallQuantiles(ds, cens)
			// The mean is for comparing groups of different sizes: a small group's p99 is its largest value.
			mean := "none"
			if len(ds) > 0 {
				var sum float64
				for _, d := range ds {
					sum += float64(d)
				}
				mean = fmt.Sprintf("%.1fms", sum/float64(len(ds))/1e6)
			}
			t.Logf("        %s, kind %s: %d pairs; from release p50 %s p90 %s p99 %s; by the cutoff %d/%d (%.4f); mean of the %d delivered %s",
				who, k.spec.name, len(ds)+cens, smallMs(p50), smallMs(p90), smallMs(p99), by, len(ds)+cens, float64(by)/float64(len(ds)+cens),
				len(ds), mean)
		}
	}
	for _, adopts := range []bool{true, false} {
		who := map[bool]string{true: "adopting", false: "unchanged"}[adopts]
		for _, name := range w.classes {
			in := func(i int) bool { return w.class[i] == name && a.is[i] == adopts && (cut == nil || !cut.is[i]) }
			arrivals(who+" "+name, in)
			byKind := make([][]int64, len(w.kinds))
			var rx, tx []int64
			for i := range n {
				if !in(i) {
					continue
				}
				var sum int64
				for c := range w.kinds {
					b := own[i].rxKind[c].Load()
					byKind[c], sum = append(byKind[c], b), sum+b
				}
				rx, tx = append(rx, sum), append(tx, written(i))
			}
			if len(rx) == 0 {
				continue
			}
			parts := make([]string, len(w.kinds))
			for c, k := range w.kinds {
				p50, _ := smallMedianP99(byKind[c])
				parts[c] = fmt.Sprintf("%s %d", k.spec.name, p50)
			}
			r50, r99 := smallMedianP99(rx)
			t50, t99 := smallMedianP99(tx)
			t.Logf("        %s %s, bytes a node over %d nodes: data received p50/p99 %d/%d, written in all %d/%d; received by kind p50: %s",
				who, name, len(rx), r50, r99, t50, t99, strings.Join(parts, ", "))
		}
		if cut != nil {
			arrivals(who+" cut-off", func(i int) bool { return cut.is[i] && a.is[i] == adopts })
		}
	}
}
