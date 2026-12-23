// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

import (
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/wire"
	"github.com/libp2p/go-libp2p/core/peer"
)

// The aggregates on seacast-go with pq-silver's mechanism. The aggregates are an attached
// type, 3, whose chunks are the payload's chunks under a group of the type, as the block's are.
// Silver's claim travels as the attachment of the first
// chunk written to a peer that the type has not been told has the group. Each node runs Silver's rule over its
// aggregate groups, as gattaca-com/pq-silver has it at f06eaec1c2 (crates/gossip/src/handler/seacast/store.rs): of
// the groups of one slot and committee with a vote, one, the primary, is
// forwarded before its level 2, displaced only by a strict superset of its votes; the others are held until their own
// level 2 and then let go unless a group that passed has all their votes. The claim's votes are the aggregate's vote
// set as the slot test keeps it at its release (smallRecords.aggSet), where a real node reads the aggregation bits.
// Level 2 is the group's completion, always passed: the study's aggregates never fail, so Silver's promote is left
// out. A held group's offers are refused and its writes are skipped: Silver puts them off and makes them when the group
// is let go, which the binding's Attached.Write cannot do (the one departure from Silver's rule). The counters say whether
// it acted.

// smallSGTypeAggregate is the aggregates' object type: 3, as seacast-go's tests of the binding's attached types give
// pq-silver's aggregates.
const smallSGTypeAggregate seacast.TypeID = 3

// smallSGClaimLen is the claim's length on the mainnet preset: version, aggregator index, AttestationData (128 B),
// committee bits (2 B), aggregation bits (257 B) and the aggregate's XMSS signature.
const smallSGClaimLen = 2800

// smallSGClaim is the claim every write carries: zeros, since Wavetank signs nothing. It is only read.
var smallSGClaim = make([]byte, smallSGClaimLen)

// smallSGAggStats is the rule's counts over every node: groups ranked at a node's first chunk, those held at their
// rank, those held and then let go at their level 2, those that settled held, the writes skipped and the offers
// refused while their group was held, and the claims written.
type smallSGAggStats struct {
	ranked, heldAtRank, letGo, settledHeld, writesSkipped, offersRefused, claims atomic.Int64
}

// smallSGAggRec is one aggregate group as a node's rule keeps it: its message, committee (its slot's and committee's
// first message), vote set and count, whether it is held and settled (its level 2 done), and whether it was ever held.
type smallSGAggRec struct {
	k, committee  int
	set           []uint64
	votes         int
	held, settled bool
	wasHeld       bool
}

// primary is the one group of its slot and committee forwarded before its level 2.
func (g *smallSGAggRec) primary() bool { return !g.held && !g.settled }

// passed is a group that passed its level 2 and is forwarded.
func (g *smallSGAggRec) passed() bool { return g.settled && !g.held }

// smallSGAggRule is one node's records of its aggregate groups and Silver's rule over them. committeeOf gives a
// message's committee key (its slot's and committee's first message). noHold (SMSG_SG_AGG_RULE=off) keeps the records
// and the claim but holds no group: each is counted as ranked and settled, and forwarded as any other type's.
type smallSGAggRule struct {
	committeeOf func(k int) int
	stats       *smallSGAggStats
	noHold      bool
	mu          sync.Mutex
	groups      map[seacast.GroupID]*smallSGAggRec
}

func newSmallSGAggRule(committeeOf func(int) int, stats *smallSGAggStats) *smallSGAggRule {
	return &smallSGAggRule{committeeOf: committeeOf, stats: stats, groups: map[seacast.GroupID]*smallSGAggRec{}}
}

// ranksWith says whether o ranks with g: o has g's slot and committee, and a vote (pq-silver's ranks_with).
func ranksWith(o, g *smallSGAggRec) bool { return o.committee == g.committee && o.votes > 0 }

// rank is pq-silver's rank: g is forwarded if its votes are a strict superset of the primary's, which is then
// held, or if there is no primary and no group that passed covers it. Otherwise it is held. A group without a vote is
// not ranked, and goes out.
func (r *smallSGAggRule) rank(g *smallSGAggRec) {
	if g.votes == 0 {
		return
	}
	var primary *smallSGAggRec
	covered := false
	for _, o := range r.groups {
		if o == g || !ranksWith(o, g) {
			continue
		}
		if o.primary() {
			primary = o
		}
		covered = covered || (o.passed() && setCovers(o.set, g.set))
	}
	switch {
	case primary != nil && setCovers(g.set, primary.set) && !reflect.DeepEqual(g.set, primary.set):
		primary.held, g.held = true, false
		primary.wasHeld = true
	case primary != nil:
		g.held = true
	default:
		g.held = covered
	}
}

// settleRule is pq-silver's settle with the group passed: it is forwarded unless a group that passed before has
// its votes.
func (r *smallSGAggRule) settleRule(g *smallSGAggRec) {
	held := false
	for _, o := range r.groups {
		if held {
			break
		}
		held = o != g && ranksWith(o, g) && o.passed() && setCovers(o.set, g.set)
	}
	g.settled, g.held = true, held
}

// open records group g of message k with vote set set at the node's first chunk of it, and ranks it; a group the node
// has a record of stays as it is.
func (r *smallSGAggRule) open(g seacast.GroupID, k int, set []uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.groups[g]; ok {
		return
	}
	rec := &smallSGAggRec{k: k, committee: r.committeeOf(k), set: set, votes: setCount(set)}
	r.groups[g] = rec
	if !r.noHold {
		r.rank(rec)
	}
	r.stats.ranked.Add(1)
	if rec.held {
		r.stats.heldAtRank.Add(1)
		rec.wasHeld = true
	}
}

// own records the node's own aggregate as passed at its publish: it is never held.
func (r *smallSGAggRule) own(g seacast.GroupID, k int, set []uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.groups[g] = &smallSGAggRec{k: k, committee: r.committeeOf(k), set: set, votes: setCount(set), settled: true}
}

// settle is group g's level 2, passed, at its completion. A group with no record, or settled already, stays as it is.
func (r *smallSGAggRule) settle(g seacast.GroupID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, ok := r.groups[g]
	if !ok || rec.settled {
		return
	}
	if r.noHold {
		rec.settled = true
		return
	}
	r.settleRule(rec)
	switch {
	case rec.held:
		r.stats.settledHeld.Add(1)
	case rec.wasHeld:
		r.stats.letGo.Add(1)
	}
}

// held says whether g is held now; a group with no record is not.
func (r *smallSGAggRule) held(g seacast.GroupID) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, ok := r.groups[g]
	return ok && rec.held
}

// covered says whether a group that passed, of committee c, has every vote of set (pq-silver's covered).
func (r *smallSGAggRule) covered(c int, set []uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, o := range r.groups {
		if o.committee == c && o.votes > 0 && o.passed() && setCovers(o.set, set) {
			return true
		}
	}
	return false
}

// smallSGAggregate is one node's aggregates type on its binding: payload-like chunks with the claim attached, and the
// node's rule. aggSet gives a message's vote set (nil for an aggregate never sent), groupOf a group's message. linked
// counts the binding's link notices (Linked) of each peer.
type smallSGAggregate struct {
	smallSGPayloadLike
	rule    *smallSGAggRule
	groupOf map[seacast.GroupID]int
	aggSet  func(k int) *[]uint64
	mu      sync.Mutex
	told    map[peer.ID]map[seacast.GroupID]bool
	linked  map[peer.ID]int
}

var (
	_ waggle.Attached  = (*smallSGAggregate)(nil)
	_ waggle.LinkAware = (*smallSGAggregate)(nil)
)

func newSmallSGAggregate(rule *smallSGAggRule, groupOf map[seacast.GroupID]int, aggSet func(int) *[]uint64) *smallSGAggregate {
	return &smallSGAggregate{smallSGPayloadLike: smallSGPayloadLike{t: smallSGTypeAggregate}, rule: rule, groupOf: groupOf,
		aggSet: aggSet, told: map[peer.ID]map[seacast.GroupID]bool{}, linked: map[peer.ID]int{}}
}

// Write is c as the payload's chunk, with the claim when p has not been told of c's group by this node; a held
// group's write is skipped.
func (a *smallSGAggregate) Write(p peer.ID, c seacast.Chunk) (attachment, pieces []byte, ok bool) {
	if a.rule.held(c.Group) {
		a.rule.stats.writesSkipped.Add(1)
		return nil, nil, false
	}
	_, pieces, ok = a.smallSGPayloadLike.Write(p, c)
	if !ok {
		return nil, nil, false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.told[p][c.Group] {
		a.tell(p, c.Group)
		a.rule.stats.claims.Add(1)
		attachment = smallSGClaim
	}
	return attachment, pieces, true
}

// tell records that p has g; the caller holds a.mu.
func (a *smallSGAggregate) tell(p peer.ID, g seacast.GroupID) {
	m := a.told[p]
	if m == nil {
		m = map[seacast.GroupID]bool{}
		a.told[p] = m
	}
	m[g] = true
}

// Read is the payload's chunk in pieces as a chunk of group g, with a claim or none: an attachment of another length
// is a violation. The node's first chunk of a group ranks it.
func (a *smallSGAggregate) Read(p peer.ID, g seacast.GroupID, attachment, pieces []byte) (seacast.Chunk, bool, error) {
	if len(attachment) != 0 && len(attachment) != smallSGClaimLen {
		return seacast.Chunk{}, false, fmt.Errorf("%w: an aggregate chunk's attachment of %d B, not a claim of %d B",
			wire.ErrViolation, len(attachment), smallSGClaimLen)
	}
	c, admit, err := a.smallSGPayloadLike.Read(p, g, nil, pieces)
	if err != nil || !admit {
		return c, admit, err
	}
	if k, ok := a.groupOf[g]; ok {
		var set []uint64
		if s := a.aggSet(k); s != nil {
			set = *s
		}
		a.rule.open(g, k, set)
	}
	return c, true, nil
}

// Offerable refuses a held group's offers.
func (a *smallSGAggregate) Offerable(g seacast.GroupID) bool {
	if a.rule.held(g) {
		a.rule.stats.offersRefused.Add(1)
		return false
	}
	return true
}

// Told records that p has g, so that no claim goes to p with g's chunks.
func (a *smallSGAggregate) Told(g seacast.GroupID, p peer.ID) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.tell(p, g)
}

// Linked forgets what p was told: the claim goes with the next chunk of each group written to it. It counts the notice.
func (a *smallSGAggregate) Linked(p peer.ID) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.told, p)
	a.linked[p]++
}

// relinks is the link notices past each peer's first: an upper bound on the node's relinks (a LinkDown followed by a
// LinkUp to the same peer), and exact at 0. The binding gives a notice at each new link to a peer, before its LinkUp,
// and one when a message to the peer was not handed to Waggle, after which the link fails and comes up again.
func (a *smallSGAggregate) relinks() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	n := 0
	for _, c := range a.linked {
		n += max(c-1, 0)
	}
	return n
}

// smallSGAggCommittee is message k's committee key under the aggregates' stagger: its slot's and committee's first
// message; each message its own without a stagger.
func smallSGAggCommittee(w *smallWorkload) func(int) int {
	return func(k int) int {
		if w.kinds[w.kind[k]].spec.stagger.positions == 0 {
			return k
		}
		_, _, _, first0 := w.smallAggPlace(k)
		return first0
	}
}

// aggLine is the rule's counts at slot s's end, over every node; "" without the aggregates on seacast-go.
func (sg *smallSG) aggLine(s int) string {
	if sg.aggs == nil {
		return ""
	}
	st := &sg.aggStats
	return fmt.Sprintf("seacast-go aggregates, pq-silver's rule, slot %d (counts since setup, over every node): groups ranked %d, held at "+
		"their rank %d, let go at their level 2 %d, settled held %d; while held, writes skipped %d and offers refused %d; "+
		"claims written %d (%d B each)", s+1, st.ranked.Load(), st.heldAtRank.Load(), st.letGo.Load(), st.settledHeld.Load(),
		st.writesSkipped.Load(), st.offersRefused.Load(), st.claims.Load(), smallSGClaimLen)
}
