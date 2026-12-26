// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

// Peers that announce and don't answer, always or now and then, and each slot's requests by the kind of message asked for, which a cell's
// report gives when its routers count them (smallRequestsOf).
//
//	SMSG_SILENT_PCT=<p>     p percent of each class's nodes, none of them cut off (SMSG_CUTOFF_PCT), answer no
//	                        IWANT (the pubsub fork's WithIWantWithholding). They push, forward and announce
//	                        like any node, so their peers ask them and wait
//	SMSG_FAILING=<p>:<s>    p percent of each class's nodes, picked in the same way, leave s percent of the ids asked
//	                        of them unanswered (pubsub.WithIWantWithholdingShare). Each (node, asking peer, id, nth
//	                        request) has its own draw from the seed, so it is the same in every arm of a seed

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
)

// smallWindows keeps the requests by kind at the last slot's end, by group of nodes.
type smallWindows struct {
	prev map[string][]pubsub.RequestWindowStat
}

func newSmallWindows() *smallWindows {
	return &smallWindows{prev: map[string][]pubsub.RequestWindowStat{}}
}

// smallRequestsOf reads one node's requests, all and by topic, over the cell so far; false when its router doesn't
// count them (the pubsub fork counts them under WithRequestRules).
func smallRequestsOf(ps *pubsub.PubSub) (all pubsub.RequestRulesStat, byTopic map[string]pubsub.RequestWindowStat, ok bool) {
	if all, ok = ps.RequestRulesStats(); !ok {
		return all, nil, false
	}
	return all, ps.RequestWindowsByTopic(), true
}

// lines splits a slot's requests by the kind of message asked for, over each class's cut-off nodes and its
// others: how many, how many asked again, how many used the peer's own estimate, and their windows. Over the
// cell so far, the kinds have to add up to the class's total.
// It prints nothing when no node counts its requests. read is a node's (smallRequestsOf).
func (sw *smallWindows) lines(t cell.TB, w *smallWorkload, cut *smallCut, read func(i int) (pubsub.RequestRulesStat, map[string]pubsub.RequestWindowStat, bool)) []string {
	t.Helper()
	var lines []string
	for _, name := range w.classes {
		var total, sum int64
		for _, of := range smallGroups(w, cut, name) {
			byKind := make([]pubsub.RequestWindowStat, len(w.kinds))
			on := false
			for i := range w.class {
				if !of.in(i) {
					continue
				}
				all, byTopic, ok := read(i)
				if !ok {
					continue
				}
				on = true
				for _, x := range all.Windows {
					total += x
				}
				for topic, x := range byTopic {
					c, known := w.topicKind[topic]
					if !known {
						continue // the sum below shows it
					}
					k := &byKind[c]
					k.Requests += x.Requests
					k.Again += x.Again
					k.Own += x.Own
					for b := range x.Windows {
						k.Windows[b] += x.Windows[b]
					}
					sum += x.Requests
				}
			}
			if !on {
				continue
			}
			before := sw.prev[of.who]
			if before == nil {
				before = make([]pubsub.RequestWindowStat, len(w.kinds))
			}
			sw.prev[of.who] = byKind
			parts := make([]string, len(w.kinds))
			for c, k := range byKind {
				var b strings.Builder
				for i, x := range k.Windows {
					if x -= before[c].Windows[i]; x == 0 {
						continue
					}
					if i < len(pubsub.RequestWindowBounds) {
						fmt.Fprintf(&b, " <=%d:%d", pubsub.RequestWindowBounds[i].Milliseconds(), x)
					} else {
						fmt.Fprintf(&b, " above:%d", x)
					}
				}
				parts[c] = fmt.Sprintf("%s %d requests, %d asked again, %d by the peer's own estimate, windows in ms%s", w.kinds[c].spec.name,
					k.Requests-before[c].Requests, k.Again-before[c].Again, k.Own-before[c].Own, b.String())
			}
			lines = append(lines, fmt.Sprintf("requests by kind [%s] in the slot: %s", of.who, strings.Join(parts, "; ")))
		}
		if sum != total {
			t.Errorf("requests by kind [%s]: the kinds have %d requests, the class %d", name, sum, total)
		}
	}
	return lines
}

// smallSilent is a cell's nodes that answer no IWANT, or with SMSG_FAILING leave a share of the ids unanswered; nil
// without either knob.
type smallSilent struct {
	is              []bool
	share           float64 // SMSG_FAILING's, 0 for nodes that never answer
	seed            uint64
	asked, withheld atomic.Int64
}

func newSmallSilent(t cell.TB, w *smallWorkload, cut *smallCut, seed uint64) *smallSilent {
	t.Helper()
	s := &smallSilent{seed: seed}
	pct := smallNodesPct(t, w, "SMSG_SILENT_PCT")
	what := fmt.Sprintf("silent nodes (SMSG_SILENT_PCT=%d): they announce and answer no IWANT", pct)
	if v := scenario.Getenv("SMSG_FAILING"); v != "" {
		if pct > 0 {
			t.Fatalf("SMSG_FAILING and SMSG_SILENT_PCT pick the same nodes: set one of them")
		}
		pct, s.share = smallFailing(t, w, v)
		what = fmt.Sprintf("failing nodes (SMSG_FAILING=%s): they announce, and leave %g %% of the ids asked of them unanswered", v, 100*s.share)
	}
	if pct == 0 {
		return nil
	}
	s.is = smallSilentNodes(w.class, w.classes, pct, seed, cut)
	var of strings.Builder
	for _, name := range w.classes {
		k := 0
		for i, is := range s.is {
			if is && w.class[i] == name {
				k++
			}
		}
		fmt.Fprintf(&of, " %s %d", name, k)
	}
	t.Logf("      %s;%s", what, of.String())
	return s
}

// smallFailing reads SMSG_FAILING=<p>:<s>, two whole numbers of percent.
func smallFailing(t cell.TB, w *smallWorkload, v string) (pct int, share float64) {
	t.Helper()
	p, s, ok := strings.Cut(v, ":")
	pct, errP := strconv.Atoi(p)
	of, errS := strconv.Atoi(s)
	if !ok || errP != nil || errS != nil || pct < 1 || pct > 50 || of < 1 || of > 99 {
		t.Fatalf("bad SMSG_FAILING %q (want <1 to 50>:<1 to 99>)", v)
	}
	for _, k := range w.kinds {
		if k.sg {
			t.Fatalf("SMSG_FAILING acts on gossipsub's router, and kind %s is on seacast-go (SMSG_SG_KINDS)", k.spec.name)
		}
	}
	return pct, float64(of) / 100
}

// smallSilentNodes picks pct percent of each class's nodes (rounded, at least one) by a hash of the seed and
// the node's index, among those that aren't cut off, so the same nodes are silent in every arm of a seed.
func smallSilentNodes(class, classes []string, pct int, seed uint64, cut *smallCut) []bool {
	is := make([]bool, len(class))
	key := func(i int) uint64 { return network.Mix64(seed ^ 0x51E27A0F51E27A0F ^ uint64(i)<<20) } // lint:ignore uintcast -- a node index.
	for _, name := range classes {
		size := 0
		var of []int
		for i, c := range class {
			if c != name {
				continue
			}
			size++
			if cut == nil || !cut.is[i] {
				of = append(of, i)
			}
		}
		if len(of) == 0 {
			continue
		}
		slices.SortFunc(of, func(a, b int) int { return cmp.Compare(key(a), key(b)) })
		for _, i := range of[:min(len(of), max(1, (pct*size+50)/100))] {
			is[i] = true
		}
	}
	return is
}

func (s *smallSilent) opts(i int) []pubsub.Option {
	if s == nil || !s.is[i] {
		return nil
	}
	if s.share > 0 {
		seed := network.Mix64(s.seed ^ 0xFA11FA11FA11FA11 ^ uint64(i)<<20) // lint:ignore uintcast -- a node index.
		return []pubsub.Option{pubsub.WithIWantWithholdingShare(s.share, seed, &s.asked, &s.withheld)}
	}
	return []pubsub.Option{pubsub.WithIWantWithholding(&s.withheld)}
}

func (s *smallSilent) line() string {
	if s == nil {
		return ""
	}
	if s.share > 0 {
		return fmt.Sprintf("failing nodes: ids asked of them (cell so far) %d, not answered %d", s.asked.Load(), s.withheld.Load())
	}
	return fmt.Sprintf("silent nodes: ids asked of them and not answered (cell so far) %d", s.withheld.Load())
}
