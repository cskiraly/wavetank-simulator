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
//	SMSG_ADOPT_OTHERS=plus  the others follow the cell's Gossipsub-Plus rules, without SMSG_PP_KINDS and at gossipsub's
//	                        own limits. So only Gossipsub-PushPull separates the two groups. plus-limits: the same at
//	                        the cell's limits

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/libp2p/go-libp2p/core/peer"
)

// smallAdopt is a cell's adopting nodes; nil without SMSG_ADOPT, when every node follows the rules.
type smallAdopt struct {
	is []bool
}

func newSmallAdopt(t cell.TB, v *cell.MeshVariant, w *smallWorkload, cut *smallCut, seed uint64) *smallAdopt {
	t.Helper()
	s, others := scenario.Getenv("SMSG_ADOPT"), scenario.Getenv("SMSG_ADOPT_OTHERS")
	if others != "" && (others != "plus" && others != "plus-limits" || s == "" || v.Plus == nil || v.Plus.Pull == nil) {
		t.Fatalf("bad SMSG_ADOPT_OTHERS %q (want plus or plus-limits, with SMSG_ADOPT and SMSG_PP_KINDS)", others)
	}
	if s != "" && others == "" && v.Plus != nil && v.Plus.Pull != nil && v.Plus.Pull.Says != nil {
		t.Fatalf("SMSG_PP_SAY needs SMSG_ADOPT_OTHERS where SMSG_ADOPT leaves nodes out: stock gossipsub doesn't say the extension")
	}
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
	rest := "the others stay stock gossipsub"
	switch others {
	case "plus":
		rest = "the others follow Gossipsub-Plus alone (SMSG_ADOPT_OTHERS=plus)"
	case "plus-limits":
		rest = "the others follow Gossipsub-Plus alone, at the cell's limits (SMSG_ADOPT_OTHERS=plus-limits)"
	}
	t.Logf("      adopting nodes (SMSG_ADOPT=%d): they follow the cell's rules, %s;%s", pct, rest, of.String())
	for _, name := range w.classes {
		for _, g := range smallGroups(w, cut, name) {
			t.Logf("      adopting nodes in the order of nodes [%s]: %s", g.who, a.row(g.in))
		}
	}
	v.Plus.Adopts, v.Plus.OthersPlus, v.Plus.OthersLimits = func(i int) bool { return a.is[i] }, others != "", others == "plus-limits"
	return a
}

// row has a 1 for each adopting node and a 0 for each other one, over the nodes that in picks, in the order of the nodes'
// lines (smallNodeLines), so that a reader can follow the same nodes from cell to cell.
func (a *smallAdopt) row(in func(i int) bool) string {
	var b strings.Builder
	for i, is := range a.is {
		if in(i) {
			b.WriteString(map[bool]string{true: "1", false: "0"}[is])
		}
	}
	return b.String()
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
// nodes of every class together. written is what node i has written on gossipsub in the slot, and runs which of the
// rules' pieces its router runs against what it was picked for, of how many (gossipsub.Plus.Runs): the cell fails where it
// names one.
func (a *smallAdopt) report(t cell.TB, w smallWorkload, own []*smallTracer, rec *smallRecords, cut *smallCut, first int, slotStart time.Time, deadline time.Duration, written func(i int) int64, runs func(i int) (wrong []string, of int)) {
	if a == nil {
		return
	}
	t.Helper()
	n := len(own)
	read, off := 0, 0
	for i := range n {
		wrong, of := runs(i)
		if of == 0 {
			continue
		}
		read++
		if len(wrong) > 0 {
			off++
			t.Errorf("node %d (picked to adopt the rules: %t): of the %d pieces that can be read, its router is wrong in %s", i, a.is[i], of, strings.Join(wrong, "; "))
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

// extension checks in a cell with the push-pull extension (pull) that every one of its n nodes knows which of its connected
// peers say it. Those are the nodes that adopt (all of them where a is nil), or the ones that pull.Says names. A node that
// adopts or says it knows all of them and no other, and another node doesn't use the extension. known is what node i's router was told (pubsub.PushPullPeers), connected its
// host's peers, and id every node's peer ID. The cell fails where they differ.
func (a *smallAdopt) extension(t cell.TB, pull *gossipsub.PushPull, n int, id func(i int) peer.ID, connected func(i int) []peer.ID, known func(i int) ([]peer.ID, bool)) {
	if pull == nil || !pull.Extension {
		return
	}
	t.Helper()
	picked := func(i int) bool { return a == nil || a.is[i] }
	says := picked
	if pull.Says != nil {
		says = pull.Says
	}
	saying, count := make(map[peer.ID]bool), 0
	for i := range n {
		if says(i) {
			saying[id(i)] = true
			count++
		}
	}
	links, with, wrong := 0, 0, 0
	for i := range n {
		is := picked(i) || says(i)
		peers, ok := known(i)
		if ok != is {
			wrong++
			t.Errorf("node %d: uses the push-pull extension %t, picked for it %t", i, ok, is)
			continue
		}
		if !is {
			continue
		}
		said := make(map[peer.ID]bool)
		for _, p := range peers {
			said[p] = true
		}
		here := make(map[peer.ID]bool)
		for _, p := range connected(i) {
			links++
			if here[p] = true; saying[p] {
				with++
			}
			if said[p] != saying[p] {
				wrong++
				t.Errorf("node %d: knows of a peer that it has the push-pull extension %t, the peer has it %t", i, said[p], saying[p])
			}
		}
		for p := range said {
			if !here[p] {
				wrong++
				t.Errorf("node %d: still holds the push-pull extension of a peer that left", i)
			}
		}
	}
	t.Logf("        push-pull extension: %d of %d nodes have it and know it of %d of their %d connections; %d errors", count, n, with, links, wrong)
}
