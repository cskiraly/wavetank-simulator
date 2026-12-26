// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

import (
	"context"
	"fmt"
	"math/bits"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/report"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
)

// The staggered aggregators of consensus-specs' pq branch at b73c6956b0 (validator.md:
// AGGREGATORS_PER_COMMITTEE, the per-position cutoff and broadcast times, should_broadcast_aggregate;
// p2p-interface.md: the aggregate topic's subset rule), for the plan's BG=pqspec.
//
// An SMSG_BG kind with stagger=<P>:<collect ms>:<step ms> has P aggregators a committee: its count
// is committees x P, and its m-th message of a slot is committee m / P's aggregate at position
// m % P. The P positions of a committee are distinct nodes, drawn as the kind's pubs says. Position
// p collects the votes of its committee's subnet (the committee mod SMSG_SUBNETS: the committees
// without simulated votes take a simulated committee's votes, each on its own aggregators) that it
// holds at collect + p x step, and releases its aggregate at at + p x step. Each aggregate's vote
// set is kept beside the message (smallRecords.aggSet), where a real node reads the aggregation
// bits.
//
// skip=covered applies should_broadcast_aggregate: at its release, position p sends nothing if an
// aggregate of its committee that it holds covers every vote it collected.
//
// ignore=subset applies the aggregate topic's [IGNORE] rule: a node ignores an aggregate whose votes
// are all in one of the same committee that it has already accepted. On a kind sent whole it is
// gossip validation. (In Prysm, the old SEACAST's kinds took it at a node's decode under
// SMSG_SEG_IGNORE=decode, which Wavetank refuses.)
//
// The delivery lines count a pair (node, aggregate) only when that aggregate arrived, so an
// aggregate a node ignored under gossip validation reads as missing there although the node holds
// its votes. smallVoteCover's line reads the votes instead: when each node first held an aggregate
// carrying each vote, the same for every rule.
type smallStagger struct {
	positions     int
	collect, step time.Duration
	skip          bool // skip=covered
	subset        bool // ignore=subset
}

// smallStaggerFromFields reads a kind's stagger=, skip= and ignore= fields, deleting them from kv.
func smallStaggerFromFields(t cell.TB, name string, kv map[string]string) smallStagger {
	t.Helper()
	var st smallStagger
	if v, ok := kv["stagger"]; ok {
		delete(kv, "stagger")
		f := strings.Split(v, ":")
		ok := len(f) == 3
		nums := make([]int, 3)
		for i := range f {
			if !ok {
				break
			}
			n, err := strconv.Atoi(f[i])
			ok = err == nil && n >= 0
			nums[i] = n
		}
		if !ok || nums[0] < 1 {
			t.Fatalf("SMSG_BG kind %s: bad stagger=%q (want <positions>:<collect ms>:<step ms>, positions at least 1)", name, v)
		}
		st = smallStagger{positions: nums[0], collect: time.Duration(nums[1]) * time.Millisecond, step: time.Duration(nums[2]) * time.Millisecond}
	}
	if v, ok := kv["skip"]; ok {
		delete(kv, "skip")
		if v != "covered" {
			t.Fatalf("SMSG_BG kind %s: bad skip=%q (want covered)", name, v)
		}
		st.skip = true
	}
	if v, ok := kv["ignore"]; ok {
		delete(kv, "ignore")
		if v != "subset" {
			t.Fatalf("SMSG_BG kind %s: bad ignore=%q (want subset)", name, v)
		}
		st.subset = true
	}
	if (st.skip || st.subset) && st.positions == 0 {
		t.Fatalf("SMSG_BG kind %s: skip= and ignore= need stagger=", name)
	}
	return st
}

// check refuses a stagger that the kind's other fields contradict.
func (st smallStagger) check(t cell.TB, k smallKindSpec) {
	t.Helper()
	if st.positions == 0 {
		return
	}
	last := k.at + time.Duration(st.positions-1)*st.step
	switch {
	case k.topics != 1:
		t.Fatalf("SMSG_BG kind %s: stagger= needs topics=1 (one aggregate topic)", k.name)
	case k.count%st.positions != 0:
		t.Fatalf("SMSG_BG kind %s: stagger=%d positions, count=%d is not committees x positions", k.name, st.positions, k.count)
	case k.proposer:
		t.Fatalf("SMSG_BG kind %s: stagger= draws its own aggregators: pubs=tier:<name> or uniform, not proposer:", k.name)
	case k.pubMix != nil:
		t.Fatalf("SMSG_BG kind %s: stagger= draws its own aggregators: pubs=tier:<name> or uniform, not mix:", k.name)
	case st.collect >= k.at:
		t.Fatalf("SMSG_BG kind %s: a position collects until %v and releases at %v: the collection must end first", k.name, st.collect, k.at)
	case last >= k.cutoff:
		t.Fatalf("SMSG_BG kind %s: the last position releases at %v, not before the cutoff %v", k.name, last, k.cutoff)
	}
}

// times is position p's collection end and release, from the slot's start.
func (st smallStagger) times(at time.Duration, p int) (collect, release time.Duration) {
	return st.collect + time.Duration(p)*st.step, at + time.Duration(p)*st.step
}

func (st smallStagger) String() string {
	s := fmt.Sprintf("%d aggregators a committee, position p collecting until %v + p x %v and releasing at its release + p x %v",
		st.positions, st.collect, st.step, st.step)
	if st.skip {
		s += "; each skips when an aggregate of its committee that it holds covers its votes (should_broadcast_aggregate)"
	}
	if st.subset {
		s += "; a node ignores an aggregate whose votes are all in one it accepted (the topic's subset rule, on a kind sent whole)"
	}
	return s
}

// smallAggPlace is message k's place among its staggered kind's: its slot's first message, its
// committee, its position, and the message of its committee's position 0.
func (w *smallWorkload) smallAggPlace(k int) (slotFirst, committee, pos, first0 int) {
	c := w.kind[k]
	st := w.kinds[c].spec.stagger
	slotFirst = k / w.perSlot * w.perSlot
	m := k - slotFirst - w.kinds[c].first
	committee, pos = m/st.positions, m%st.positions
	return slotFirst, committee, pos, k - pos
}

// smallVoteSet is the set of the slot's votes (bit j for vote slotFirst + j) of the given subnet
// that node i published or held at until (virtual UnixNano).
func smallVoteSet(w *smallWorkload, rec *smallRecords, i, slotFirst, subnet int, until int64) []uint64 {
	set := make([]uint64, (w.votes+63)/64)
	for j := range w.votes {
		x := slotFirst + j
		if w.subnet[x] != subnet {
			continue
		}
		if at := rec.arr[i][x].Load(); w.pub[x] == i || (at != 0 && at <= until) {
			set[j/64] |= 1 << (j % 64)
		}
	}
	return set
}

// setCovers says whether every vote of b is in a.
func setCovers(a, b []uint64) bool {
	for i := range b {
		if b[i]&^a[i] != 0 {
			return false
		}
	}
	return true
}

func setCount(a []uint64) int {
	n := 0
	for _, x := range a {
		n += bits.OnesCount64(x)
	}
	return n
}

// smallCoveringPosition is should_broadcast_aggregate's test for set at message k's aggregator,
// node i: the first other position of k's committee whose aggregate i holds (a non-zero arrival)
// and whose votes cover set, or -1 when there is none. Only the same committee's aggregates count.
func smallCoveringPosition(w *smallWorkload, rec *smallRecords, k, i int, set []uint64) int {
	_, _, pos, first0 := w.smallAggPlace(k)
	for q := range w.kinds[w.kind[k]].spec.stagger.positions {
		kq := first0 + q
		if q == pos || rec.arr[i][kq].Load() == 0 {
			continue
		}
		if other := rec.aggSet[kq].Load(); other != nil && setCovers(*other, set) {
			return q
		}
	}
	return -1
}

// smallAggregate is aggregate k's aggregator at its release, slotStart its slot's start in the
// aggregator's bubble: it collects its vote set, keeps it beside the message, and says whether to
// send (false: skipped under skip=covered, recorded in rec.skipped and logged with its position).
func smallAggregate(t cell.TB, w *smallWorkload, rec *smallRecords, k int, slotStart time.Time) bool {
	c := w.kind[k]
	st := w.kinds[c].spec.stagger
	slotFirst, committee, pos, _ := w.smallAggPlace(k)
	i := w.pub[k]
	collect, _ := st.times(w.kinds[c].spec.at, pos)
	set := smallVoteSet(w, rec, i, slotFirst, committee%w.kinds[0].spec.topics, slotStart.Add(collect).UnixNano())
	if st.skip {
		if q := smallCoveringPosition(w, rec, k, i, set); q >= 0 {
			rec.skipped[k].Store(true)
			t.Logf("        slot %d: aggregate of committee %d, position %d (node %d, %s): skipped at %v, its %d votes covered by position %d's %d",
				slotFirst/w.perSlot+1, committee, pos, i, w.class[i], w.offset[k], setCount(set), q, setCount(*rec.aggSet[k-pos+q].Load()))
			return false
		}
	}
	rec.aggSet[k].Store(&set)
	return true
}

// smallSubsetRule is one node's subset rule under ignore=subset: its aggregate-topic validator on a
// kind sent whole.
type smallSubsetRule struct {
	w       *smallWorkload
	rec     *smallRecords
	mu      sync.Mutex
	acc     map[int]bool // the staggered aggregates the node has accepted
	ignored atomic.Int64
}

func newSmallSubsetRules(w *smallWorkload, rec *smallRecords, n int) []*smallSubsetRule {
	out := make([]*smallSubsetRule, n)
	for i := range out {
		out[i] = &smallSubsetRule{w: w, rec: rec, acc: map[int]bool{}}
	}
	return out
}

func (r *smallSubsetRule) validate(_ context.Context, _ peer.ID, msg *pubsub.Message) pubsub.ValidationResult {
	f, ok := r.w.index[trace.DigestOf(msg.Data)]
	if !ok {
		return pubsub.ValidationAccept
	}
	if r.judge(int(r.w.frameMsg[f])) {
		return pubsub.ValidationIgnore
	}
	return pubsub.ValidationAccept
}

// judge is the rule on message k: true to ignore it (an accepted aggregate of its committee covers
// its votes), else it is accepted. A message that is no staggered aggregate is accepted unrecorded.
func (r *smallSubsetRule) judge(k int) bool {
	set := r.rec.aggSet[k].Load()
	if set == nil || r.w.kinds[r.w.kind[k]].spec.stagger.positions == 0 {
		return false
	}
	_, _, pos, first0 := r.w.smallAggPlace(k)
	r.mu.Lock()
	defer r.mu.Unlock()
	for q := range r.w.kinds[r.w.kind[k]].spec.stagger.positions {
		if kq := first0 + q; q != pos && r.acc[kq] && setCovers(*r.rec.aggSet[kq].Load(), *set) {
			r.ignored.Add(1)
			return true
		}
	}
	r.acc[k] = true
	return false
}

// smallStaggerReport is a staggered kind's line for one slot: by position, the aggregates sent and
// skipped and the votes a sent one carries; and the subset rule's ignores over the nodes since the
// last report.
func smallStaggerReport(t cell.TB, w *smallWorkload, rec *smallRecords, rules []*smallSubsetRule, kFirst, kLast int) {
	t.Helper()
	k := w.kinds[w.kind[kFirst]]
	st := k.spec.stagger
	sent, skipped, votes := make([]int, st.positions), make([]int, st.positions), make([]int, st.positions)
	for x := kFirst; x < kLast; x++ {
		_, _, pos, _ := w.smallAggPlace(x)
		switch {
		case rec.skipped[x].Load():
			skipped[pos]++
		case rec.aggSet[x].Load() != nil:
			sent[pos]++
			votes[pos] += setCount(*rec.aggSet[x].Load())
		}
	}
	var sum int64
	for _, r := range rules {
		if r != nil {
			sum += r.ignored.Swap(0)
		}
	}
	t.Logf("        %s", report.StaggerLine(report.Stagger{Kind: k.spec.name, Positions: st.positions, Aggregates: kLast - kFirst,
		Sent: sent, Skipped: skipped, Votes: votes, Applied: rules != nil, Ignores: sum}))
}

// smallVoteCover reads the votes that the sent aggregates of [kFirst, kLast) carry, committee by
// committee: for each node i with in(i) that is a member of the kind's topic, and each vote that an
// aggregate of a committee carries, the first time i held an aggregate of that committee carrying
// it (its own at its release, any other at its arrival there), from the earliest release of such an
// aggregate. A committee's votes are counted by its own aggregates only: a committee without
// simulated votes carries another's (smallAggregate), and its aggregates do not cover that one's.
// It returns the pairs, those held by cutoff, and the line.
func smallVoteCover(w *smallWorkload, rec *smallRecords, kFirst, kLast, n int, cutoff int64, in func(int) bool) (pairs, by int, line string) {
	st := w.kinds[w.kind[kFirst]].spec.stagger
	var ds []time.Duration
	cens, votes := 0, 0
	for c0 := kFirst; c0 < kLast; c0 += st.positions {
		var sent []int
		var union []uint64
		for k := c0; k < c0+st.positions; k++ {
			if s := rec.aggSet[k].Load(); s != nil && !rec.skipped[k].Load() {
				sent = append(sent, k)
				if union == nil {
					union = make([]uint64, len(*s))
				}
				for x := range *s {
					union[x] |= (*s)[x]
				}
			}
		}
		for j := range len(union) * 64 {
			if union[j/64]&(1<<(j%64)) == 0 {
				continue
			}
			votes++
			rel := int64(0)
			for _, k := range sent {
				if at := rec.pub[k].Load(); (*rec.aggSet[k].Load())[j/64]&(1<<(j%64)) != 0 && at != 0 && (rel == 0 || at < rel) {
					rel = at
				}
			}
			for i := range n {
				if !in(i) || !w.isMember(i, c0) {
					continue
				}
				held := int64(0)
				for _, k := range sent {
					if (*rec.aggSet[k].Load())[j/64]&(1<<(j%64)) == 0 {
						continue
					}
					at := rec.arr[i][k].Load()
					if w.pub[k] == i {
						at = rec.pub[k].Load()
					}
					if at != 0 && (held == 0 || at < held) {
						held = at
					}
				}
				if rel == 0 || held == 0 {
					cens++
					continue
				}
				ds = append(ds, time.Duration(held-rel))
				if held <= cutoff {
					by++
				}
			}
		}
	}
	p := smallPairsReading(ds, cens, by, 0, 0, 0)
	return p.N, by, report.VoteCoverLine(votes, p)
}
