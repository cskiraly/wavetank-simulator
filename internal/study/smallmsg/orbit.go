// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

// The slot of PQ-Orbit (EIP-8558): who votes, when a vote leaves, when a node passes it on, and slots
// without a block. Every knob is off by default.
//
//	SMSG_PUBLISHERS=mix:<tier>=<w>[,<tier>=<w>...]
//	                         each vote's publisher: a tier drawn with the whole-number weights, then a node
//	                         of it uniformly. SMSG_BG's pubs= takes the same form.
//	SMSG_VOTE_RULES=arrival[,hold]
//	                         arrival: a vote leaves when its voter has the slot's block (SMSG_BG's kind
//	                         "block"), or at SMSG_RELEASE_MS without it.
//	                         hold: a node keeps a vote that left on the block's arrival in validation until
//	                         it has that block itself, so it neither delivers nor forwards the vote before.
//	                         A vote that left without the slot's block is for an older one and isn't held.
//	SMSG_BG's slots=<n>[,<n>...]
//	                         the slots (from 1) in which a kind is sent; the others are missed.
//	SMSG_BG's slotbytes=<n>:<bytes>
//	                         slot n's messages of the kind have this size instead of bytes=.
//	SMSG_BG's after=block    the kind leaves at at= or when its publisher has the slot's block, whichever is
//	                         later: a builder doesn't reveal a payload whose block it hasn't seen. Without the
//	                         block by the slot's end it isn't sent, and counts as undelivered at every node.
//	SMSG_PROPOSER_OWN=1      with proposers of several tiers, each tier's are drawn from a stream of its own,
//	                         the pools' from the one they have alone: a cell where another tier proposes the
//	                         block keeps the builder of the cell where a pool does.
//	SMSG_NODE_LINES=1        each slot's report gets lines with one figure a node, in the nodes' order: the
//	                         bytes its link took in, and when it had each kind of one message a slot.

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
)

// smallMixPart is one tier of a weighted draw of publishers.
type smallMixPart struct {
	tier   string
	weight int
}

// parseSmallMix reads <tier>=<w>[,<tier>=<w>...], each tier once and each weight a whole number above 0.
func parseSmallMix(spec string) ([]smallMixPart, error) {
	var out []smallMixPart
	seen := map[string]bool{}
	for _, part := range strings.Split(spec, ",") {
		name, num, ok := strings.Cut(part, "=")
		w, err := strconv.Atoi(num)
		if !ok || name == "" || seen[name] || err != nil || w < 1 {
			return nil, fmt.Errorf("bad mix entry %q (want <tier>=<weight>, each tier once, weights from 1)", part)
		}
		seen[name] = true
		out = append(out, smallMixPart{name, w})
	}
	return out, nil
}

// drawSmallMix draws a tier by its weight and then a node of it.
func drawSmallMix(mix []smallMixPart, tiers []cell.LinkTier, rng *rand.Rand) int {
	total := 0
	for _, m := range mix {
		total += m.weight
	}
	x := rng.IntN(total)
	for _, m := range mix {
		if x < m.weight {
			lo, hi, _ := cell.TierRange(tiers, m.tier)
			return lo + rng.IntN(hi-lo)
		}
		x -= m.weight
	}
	panic("unreachable: the weights sum to total")
}

// smallSlotsFromFields takes slots= and slotbytes= out of a kind's fields.
func smallSlotsFromFields(kv map[string]string) (slots map[int]bool, bytes map[int]int, err error) {
	if v, ok := kv["slots"]; ok {
		slots = map[int]bool{}
		for _, x := range strings.Split(v, ",") {
			n, e := strconv.Atoi(x)
			if e != nil || n < 1 || slots[n] {
				return nil, nil, fmt.Errorf("bad slots=%q (want slot numbers from 1, comma-separated, each once)", v)
			}
			slots[n] = true
		}
		delete(kv, "slots")
	}
	if v, ok := kv["slotbytes"]; ok {
		a, b, cut := strings.Cut(v, ":")
		n, e1 := strconv.Atoi(a)
		size, e2 := strconv.Atoi(b)
		if !cut || e1 != nil || e2 != nil || n < 1 || size < 1 || slots != nil && !slots[n] {
			return nil, nil, fmt.Errorf("bad slotbytes=%q (want <slot>:<bytes>, a slot in which the kind is sent)", v)
		}
		bytes = map[int]int{n: size}
		delete(kv, "slotbytes")
	}
	return slots, bytes, nil
}

// smallBGSlotsCheck refuses a slots= or slotbytes= entry beyond the cell's SMSG_SLOTS, which would act in no slot.
func smallBGSlotsCheck(t cell.TB, bg []smallKindSpec, slots int) {
	t.Helper()
	for _, k := range bg {
		for n := range k.slots {
			if n > slots {
				t.Fatalf("SMSG_BG kind %s: slots= names slot %d, but the cell has %d (SMSG_SLOTS)", k.name, n, slots)
			}
		}
		for n := range k.slotBytes {
			if n > slots {
				t.Fatalf("SMSG_BG kind %s: slotbytes= names slot %d, but the cell has %d (SMSG_SLOTS)", k.name, n, slots)
			}
		}
	}
}

// bytesIn is the size of the kind's messages in slot s (from 0): slotbytes= if it names the slot, else bytes=.
func (k smallKindSpec) bytesIn(s int) int {
	if b, ok := k.slotBytes[s+1]; ok {
		return b
	}
	return k.bytes
}

// sentIn says whether kind c is sent in slot s (from 0).
func (w *smallWorkload) sentIn(c, s int) bool {
	sl := w.kinds[c].spec.slots
	return sl == nil || sl[s+1]
}

// smallSlotsReport checks a slot against slots= and slotbytes=: nothing of a missed kind was sent or
// arrived, and a sent message has the size asked for. It prints a line for the kinds that have either.
// An aggregate that its aggregator held back as covered (skip=covered) isn't missing, nor is a message of an after=block
// kind whose publisher didn't have the block before end, the slot's end.
func smallSlotsReport(t cell.TB, w *smallWorkload, rec *smallRecords, gate *smallVoteGate, s, first, n int, end time.Time) {
	t.Helper()
	for c := 1; c < len(w.kinds); c++ {
		k := w.kinds[c]
		if k.spec.slots == nil && k.spec.slotBytes == nil {
			continue
		}
		sent, notDue, arrived, size := 0, 0, 0, 0
		for x := first + k.first; x < first+k.first+k.spec.topics*k.spec.count; x++ {
			switch {
			case rec.pub[x].Load() != 0:
				sent++
			case k.spec.stagger.positions > 0 && rec.skipped[x].Load(),
				k.spec.after && w.sentIn(c, s) && gate.blockBefore(rec, w.pub[x], first, end) == 0:
				notDue++
			}
			for i := range n {
				if rec.arr[i][x].Load() != 0 {
					arrived++
				}
			}
			size = w.size[x]
		}
		want := 0
		if w.sentIn(c, s) {
			want = k.spec.topics*k.spec.count - notDue
		}
		t.Logf("        kind %s, slots=: %d messages of %d B sent in slot %d, %d arrivals", k.spec.name, sent, size, s+1, arrived)
		if sent != want || want == 0 && arrived != 0 || size != k.spec.bytesIn(s) {
			t.Errorf("slot %d, kind %s: %d messages of %d B sent and %d arrivals, want %d of %d B", s+1, k.spec.name, sent, size, arrived, want, k.spec.bytesIn(s))
		}
	}
}

// smallSwitch reads a knob that is 1 or unset.
func smallSwitch(t cell.TB, name string) bool {
	t.Helper()
	v := scenario.Getenv(name)
	if v != "" && v != "1" {
		t.Fatalf("bad %s %q (want 1)", name, v)
	}
	return v == "1"
}

// smallProposerStreams is the stream that each tier's proposers are drawn from: all, unless
// SMSG_PROPOSER_OWN=1 gives every tier but the pools one of its own.
func smallProposerStreams(t cell.TB, tiers []string, seed uint64, all *rand.Rand) map[string]*rand.Rand {
	t.Helper()
	own := smallSwitch(t, "SMSG_PROPOSER_OWN")
	out := map[string]*rand.Rand{}
	for _, name := range tiers {
		out[name] = all
		if own && name != "pools" {
			x := uint64(0)
			for _, c := range []byte(name) {
				x = x*31 + uint64(c)
			}
			out[name] = rand.New(rand.NewPCG(seed, 0x5a11_0200_0000+x))
		}
	}
	return out
}

// smallVoteGate is SMSG_VOTE_RULES. Node i's channels are made, closed and waited on in its own bubble.
type smallVoteGate struct {
	w        *smallWorkload
	hold     bool
	kind     int               // the block's kind
	seen     [][]chan struct{} // [node][slot]: closed when the node has the slot's block
	closed   [][]atomic.Bool
	forBlock []atomic.Bool // per message: this vote left on the arrival of its slot's block
	mu       []sync.Mutex  // one a node, over waits
	waits    [][]time.Duration
}

// newSmallVoteGate reads SMSG_VOTE_RULES; nil without it.
func newSmallVoteGate(t cell.TB, w *smallWorkload, cfg smallConfig, n int) *smallVoteGate {
	t.Helper()
	v := scenario.Getenv("SMSG_VOTE_RULES")
	if v == "" {
		return nil
	}
	if v != "arrival" && v != "arrival,hold" {
		t.Fatalf("bad SMSG_VOTE_RULES %q (want arrival or arrival,hold)", v)
	}
	g := &smallVoteGate{w: w, hold: v == "arrival,hold", forBlock: make([]atomic.Bool, len(w.msgs)),
		seen: make([][]chan struct{}, n), closed: make([][]atomic.Bool, n), mu: make([]sync.Mutex, n), waits: make([][]time.Duration, n)}
	for c, k := range w.kinds {
		if k.spec.name == "block" {
			g.kind = c
		}
	}
	if g.kind == 0 || !w.kinds[g.kind].all || w.kinds[g.kind].spec.topics*w.kinds[g.kind].spec.count != 1 || w.kinds[g.kind].sg {
		t.Fatal("SMSG_VOTE_RULES needs SMSG_BG's kind block: one whole message a slot on gossipsub, sent to every node")
	}
	if cfg.spread > 0 || scenario.Getenv("SMSG_EXPIRE") != "" || w.kinds[0].sg {
		t.Fatal("SMSG_VOTE_RULES needs SMSG_SPREAD_MS=0 and neither SMSG_EXPIRE nor votes on seacast-go (SMSG_SG_KINDS)")
	}
	if g.hold && cfg.verify == 0 {
		t.Fatal("SMSG_VOTE_RULES=hold keeps votes in their validator, so it needs SMSG_VERIFY_US")
	}
	for i := range n {
		g.closed[i] = make([]atomic.Bool, cfg.slots)
	}
	return g
}

// open makes node i's channels. Call it in the node's bubble, before its pubsub gets a message.
func (g *smallVoteGate) open(i int) {
	if g == nil {
		return
	}
	g.seen[i] = make([]chan struct{}, len(g.closed[i]))
	for s := range g.seen[i] {
		g.seen[i][s] = make(chan struct{})
	}
}

// has notes that node i has message k, if that is a block.
func (g *smallVoteGate) has(i int, k int32) {
	if g == nil || g.w.kind[k] != g.kind {
		return
	}
	if s := int(k) / g.w.perSlot; !g.closed[i][s].Swap(true) {
		close(g.seen[i][s])
	}
}

// leave waits until vote k leaves its voter: when the voter has the slot's block, or at due without it. It
// returns the time, and false when ctx ended first.
func (g *smallVoteGate) leave(ctx context.Context, k int, due time.Time) (time.Time, bool) {
	seen := g.seen[g.w.pub[k]][k/g.w.perSlot]
	timer := time.NewTimer(time.Until(due))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return due, false
	case <-seen:
	case <-timer.C:
		select {
		case <-seen: // both at one instant: the voter has the block
		default:
			return due, true
		}
	}
	g.forBlock[k].Store(true)
	return time.Now(), true
}

// after waits until message k's publisher has the slot's block and it is at least at. It returns the time, and
// false when the slot's end or ctx's came first: a message must not leave in a later slot. A block that arrives at
// the slot's end is too late, as in blockBefore.
func (g *smallVoteGate) after(ctx context.Context, k int, at, end time.Time) (time.Time, bool) {
	ctx, stop := context.WithDeadline(ctx, end)
	defer stop()
	select {
	case <-ctx.Done():
		return at, false
	case <-g.seen[g.w.pub[k]][k/g.w.perSlot]:
	}
	if d := time.Until(at); d > 0 {
		timer := time.NewTimer(d)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return at, false
		case <-timer.C:
		}
		return at, true
	}
	now := time.Now()
	return now, now.Before(end) // at end, the select above takes either case
}

// validator is node i's validator for the votes: next, after the hold.
func (g *smallVoteGate) validator(i int, self peer.ID, next func(context.Context, peer.ID, *pubsub.Message) pubsub.ValidationResult) func(context.Context, peer.ID, *pubsub.Message) pubsub.ValidationResult {
	if g == nil || !g.hold {
		return next
	}
	return func(ctx context.Context, from peer.ID, m *pubsub.Message) pubsub.ValidationResult {
		if f, ok := g.w.index[trace.DigestOf(m.Data)]; ok && from != self {
			k := int(g.w.frameMsg[f])
			if s := k / g.w.perSlot; g.forBlock[k].Load() && !g.closed[i][s].Load() {
				t0 := time.Now()
				select {
				case <-g.seen[i][s]:
				case <-ctx.Done():
					return pubsub.ValidationIgnore
				}
				g.mu[i].Lock()
				g.waits[i] = append(g.waits[i], time.Since(t0))
				g.mu[i].Unlock()
			}
		}
		return next(ctx, from, m)
	}
}

// blockAt is when node i had the block x, 0 if it hasn't: its own release at the publisher.
func (g *smallVoteGate) blockAt(rec *smallRecords, i, x int) int64 {
	if g.w.pub[x] == i {
		return rec.pub[x].Load()
	}
	return rec.arr[i][x].Load()
}

// blockBefore is when node i had the block of the slot whose messages start at first, 0 if it hadn't before end.
func (g *smallVoteGate) blockBefore(rec *smallRecords, i, first int, end time.Time) int64 {
	if b := g.blockAt(rec, i, first+g.w.kinds[g.kind].first); b < end.UnixNano() {
		return b
	}
	return 0
}

// report checks slot s's votes against the rules and prints when they left, how long they were held, and, for each
// group of nodes, when they arrived after the slot's start.
func (g *smallVoteGate) report(t cell.TB, rec *smallRecords, cut *smallCut, s, first int, slotStart time.Time, slot, release, deadline time.Duration, n int) {
	if g == nil {
		return
	}
	t.Helper()
	w, x := g.w, first+g.w.kinds[g.kind].first
	due := slotStart.Add(release).UnixNano()
	onBlock, without, wrong, early := 0, 0, 0, 0
	for k := first; k < first+w.perSlot; k++ {
		c := w.kind[k]
		if w.isVote(k) || !w.kinds[c].spec.after || !w.sentIn(c, s) {
			continue
		}
		block, left := g.blockBefore(rec, w.pub[k], first, slotStart.Add(slot)), rec.pub[k].Load()
		want := max(slotStart.Add(w.offset[k]).UnixNano(), block)
		if block == 0 {
			want = 0
		}
		switch firstOfKind := k == first || w.kind[k-1] != c; {
		case left != want:
			t.Errorf("slot %d: a message of kind %s left at another time than after=block's", s+1, w.kinds[c].spec.name)
		case firstOfKind && want == 0:
			t.Logf("        kind %s not sent: its publisher didn't have the block by the slot's end (after=block)", w.kinds[c].spec.name)
		case firstOfKind:
			t.Logf("        kind %s left %s after the slot's start (after=block)", w.kinds[c].spec.name, smallMs(time.Duration(want-slotStart.UnixNano())))
		}
	}
	for k := first; k < first+w.votes; k++ {
		left, had, on := rec.pub[k].Load(), g.blockAt(rec, w.pub[k], x), g.forBlock[k].Load()
		want, wantOn := due, false
		if had != 0 && had <= due {
			want, wantOn = had, true
		}
		if left != want || on != wantOn {
			wrong++
		}
		if !on {
			without++
			continue
		}
		onBlock++
		if !g.hold {
			continue
		}
		for i := range n {
			if at := rec.arr[i][k].Load(); i != w.pub[k] && at != 0 {
				if b := g.blockAt(rec, i, x); b == 0 || at < b {
					early++
				}
			}
		}
	}
	t.Logf("        vote rules: %d votes left on the block's arrival, %d at %v without it; at another time %d; delivered at a node before the block %d", onBlock, without, release, wrong, early)
	if s+1 < len(g.closed[0]) { // what the next slot's proposer could put into its block
		p, had := w.pub[x+w.perSlot], 0
		for k := first; k < first+w.votes; k++ {
			if w.pub[k] == p || rec.arr[p][k].Load() != 0 {
				had++
			}
		}
		t.Logf("        the next slot's proposer (%s) has %d of the %d votes at the slot's end", w.class[p], had, w.votes)
	}
	if wrong > 0 || early > 0 {
		t.Errorf("slot %d: %d votes left at another time than the rule's, %d deliveries before the block", s+1, wrong, early)
	}
	for _, name := range w.classes {
		var held []time.Duration
		nodes := 0
		for i := range n {
			if w.class[i] != name {
				continue
			}
			g.mu[i].Lock()
			if len(g.waits[i]) > 0 {
				nodes++
			}
			held = append(held, g.waits[i]...)
			g.waits[i] = nil
			g.mu[i].Unlock()
		}
		p50, _, p99, mx := smallQuantiles(held, 0)
		t.Logf("        votes held for the block [%s]: %d at %d nodes, for p50 %s p99 %s max %s", name, len(held), nodes, smallMs(p50), smallMs(p99), smallMs(mx))
		for _, of := range smallGroups(w, cut, name) {
			var ds []time.Duration
			missing := 0
			// Over every pair of a vote and a node, by what the vote is for: the pairs, and those delivered
			// by the votes' cutoff.
			var pairs, by [2]int
			lim := slotStart.Add(deadline).UnixNano()
			for i := range n {
				if !of.in(i) {
					continue
				}
				for k := first; k < first+w.votes; k++ {
					if w.pub[k] == i || !w.isMember(i, k) {
						continue
					}
					old := 0
					if !g.forBlock[k].Load() {
						old = 1
					}
					pairs[old]++
					if at := rec.arr[i][k].Load(); at != 0 {
						ds = append(ds, time.Duration(at-slotStart.UnixNano()))
						if at <= lim {
							by[old]++
						}
					} else {
						missing++
					}
				}
			}
			q50, q90, q99, qm := smallQuantiles(ds, missing)
			t.Logf("        votes from the slot's start, %s: %d pairs; for the slot's block %d of %d by %v, for an older one %d of %d; p50 %s p90 %s p99 %s max %s; undelivered at the slot's end %d",
				of.who, len(ds)+missing, by[0], pairs[0], deadline, by[1], pairs[1], smallMs(q50), smallMs(q90), smallMs(q99), smallMs(qm), missing)
		}
	}
}

// smallGroup is some nodes of one class, by the name a report's lines give them.
type smallGroup struct {
	who string
	in  func(i int) bool
}

// smallGroups parts a class's nodes into the groups that the slot's reports read apart: the cut-off ones and the
// others when the cell has cut-off nodes, else all of them.
func smallGroups(w *smallWorkload, cut *smallCut, class string) []smallGroup {
	if cut == nil {
		return []smallGroup{{"all " + class, func(i int) bool { return w.class[i] == class }}}
	}
	return []smallGroup{{"cut-off " + class, func(i int) bool { return w.class[i] == class && cut.is[i] }},
		{"other " + class, func(i int) bool { return w.class[i] == class && !cut.is[i] }}}
}

// smallIgnoredLine is what all nodes ignored in a slot at gossipsub's limits a peer and heartbeat, from the counts
// at its start and now.
func smallIgnoredLine(before, now pubsub.ControlLimitStat) string {
	return fmt.Sprintf("limits this slot, all nodes: RPCs with an IHAVE ignored %d, with an IDONTWANT ignored %d, IDONTWANT ids past the limit of an RPC %d",
		now.IHaveRPCs-before.IHaveRPCs, now.IDontWantRPCs-before.IDontWantRPCs, now.IDontWantIDs-before.IDontWantIDs)
}

// smallNodeLines is SMSG_NODE_LINES=1's report of a slot: before and now are the nodes' link bytes at its start and now.
func smallNodeLines(t cell.TB, w *smallWorkload, rec *smallRecords, own []*smallTracer, cut *smallCut, first int, slotStart time.Time, before, now []uint64) {
	t.Helper()
	for _, name := range w.classes {
		for _, of := range smallGroups(w, cut, name) {
			var nodes []int
			for i := range own {
				if of.in(i) {
					nodes = append(nodes, i)
				}
			}
			if len(nodes) == 0 {
				continue
			}
			row := func(what string, figure func(i int) string) {
				var b strings.Builder
				for _, i := range nodes {
					b.WriteByte(' ')
					b.WriteString(figure(i))
				}
				t.Logf("        nodes [%s] %s:%s", of.who, what, b.String())
			}
			row("link bytes", func(i int) string { return strconv.FormatUint(now[i]-before[i], 10) })
			for c, k := range w.kinds {
				var sum int64
				for _, i := range nodes {
					sum += own[i].rxKind[c].Load()
				}
				t.Logf("        nodes [%s] %s bytes received, mean of %d: %d", of.who, k.spec.name, len(nodes), sum/int64(len(nodes)))
				if c == 0 || !k.all || k.spec.topics*k.spec.count != 1 {
					continue
				}
				x := first + k.first
				rel := rec.pub[x].Load()
				released := fmt.Sprintf("released at %d ms", (rel-slotStart.UnixNano())/1e6)
				if rel == 0 {
					if !k.spec.after || rec.skipped[x].Load() {
						continue
					}
					released = "not released" // its publisher never had the block
				}
				row(fmt.Sprintf("%s, %s, ms after the slot's start (p its publisher, x never)", k.spec.name, released), func(i int) string {
					at := rec.arr[i][x].Load()
					switch {
					case rel != 0 && w.pub[x] == i:
						return "p"
					case at == 0:
						return "x"
					}
					return strconv.FormatInt((at-slotStart.UnixNano())/1e6, 10)
				})
			}
		}
	}
}
