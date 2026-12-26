// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

// Cut-off nodes, when the slots start against the heartbeats, and what the slot's proposers uploaded.
//
//	SMSG_CUTOFF_PCT=<p>     p percent of each class's nodes are cut off: every node of the network keeps
//	                        them in its mesh and pushes them nothing (the pubsub fork's WithPushWithheld), so
//	                        only gossip, an IHAVE from outside their mesh and their own IWANT, can bring
//	                        them a message. They forward, gossip and answer like any node. Each slot's
//	                        report gets lines for the cut-off nodes and for the others, by class, over
//	                        the votes and every background kind, and one for each of the slot's proposers
//	                        (below)
//	SMSG_START_GRID=1       slot 1 starts at a whole number of heartbeat intervals on the virtual clock, so the
//	                        heartbeats fall at the same places in the slot in every arm of a seed; without it
//	                        the time the meshes take to settle, which differs between arms, moves them all by
//	                        the same amount. Each slot's report also gets a line for each of its proposers
//	                        (pubs=proposer:<tier>): what it uploaded on gossipsub, and its first heartbeat

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
)

// smallCut is a cell's cut-off nodes; nil without SMSG_CUTOFF_PCT, and every method takes nil.
type smallCut struct {
	is       []bool
	mu       sync.Mutex
	ids      atomic.Pointer[map[peer.ID]bool] // the cut-off nodes' peer IDs, copied on each write
	withheld atomic.Int64
}

// smallNodesPct reads a knob that picks a percentage of the nodes, 1 to 50; 0 without it. The faults it stands for are
// in gossipsub's router, so a cell with a kind on seacast-go refuses it: that kind would run without the fault.
func smallNodesPct(t cell.TB, w *smallWorkload, knob string) int {
	t.Helper()
	v := scenario.Getenv(knob)
	if v == "" {
		return 0
	}
	pct, err := strconv.Atoi(v)
	if err != nil || pct < 1 || pct > 50 {
		t.Fatalf("bad %s %q (want 1 to 50)", knob, v)
	}
	for _, k := range w.kinds {
		if k.sg {
			t.Fatalf("%s acts on gossipsub's router, and kind %s is on seacast-go (SMSG_SG_KINDS)", knob, k.spec.name)
		}
	}
	return pct
}

func newSmallCut(t cell.TB, w *smallWorkload, n int, seed uint64) *smallCut {
	t.Helper()
	pct := smallNodesPct(t, w, "SMSG_CUTOFF_PCT")
	if pct == 0 {
		return nil
	}
	c := &smallCut{is: smallCutOff(w.class, w.classes, pct, seed)}
	c.ids.Store(&map[peer.ID]bool{})
	var of strings.Builder
	for _, name := range w.classes {
		k := 0
		for i := range n {
			if c.is[i] && w.class[i] == name {
				k++
			}
		}
		fmt.Fprintf(&of, " %s %d", name, k)
	}
	t.Logf("      cut-off nodes (SMSG_CUTOFF_PCT=%d): no node pushes them anything;%s", pct, of.String())
	return c
}

// smallCutOff picks pct percent of each class's nodes (rounded, at least one), by a hash of the seed
// and the node's index, so the same nodes are cut off in every arm of a seed.
func smallCutOff(class, classes []string, pct int, seed uint64) []bool {
	is := make([]bool, len(class))
	key := func(i int) uint64 { return network.Mix64(seed ^ 0xC07F0FF0C07F0FF0 ^ uint64(i)<<20) } // lint:ignore uintcast -- a node index.
	for _, name := range classes {
		var of []int
		for i, c := range class {
			if c == name {
				of = append(of, i)
			}
		}
		if len(of) == 0 {
			continue
		}
		sort.Slice(of, func(a, b int) bool { return key(of[a]) < key(of[b]) })
		for _, i := range of[:max(1, int(math.Round(float64(pct*len(of))/100)))] {
			is[i] = true
		}
	}
	return is
}

// onHost notes the cut-off nodes' peer IDs as the hosts come up, then calls next.
func (c *smallCut) onHost(next func(int, host.Host)) func(int, host.Host) {
	if c == nil {
		return next
	}
	return func(i int, h host.Host) {
		if c.is[i] {
			c.mu.Lock()
			ids := map[peer.ID]bool{h.ID(): true}
			for p := range *c.ids.Load() {
				ids[p] = true
			}
			c.ids.Store(&ids)
			c.mu.Unlock()
		}
		if next != nil {
			next(i, h)
		}
	}
}

func (c *smallCut) opts() []pubsub.Option {
	if c == nil {
		return nil
	}
	return []pubsub.Option{pubsub.WithPushWithheld(func(p peer.ID) bool { return (*c.ids.Load())[p] }, &c.withheld)}
}

// report reads slot s's votes and kinds over each class's cut-off nodes and over its others, whose
// pairs sum to the class's own line's.
func (c *smallCut) report(t cell.TB, w smallWorkload, rec *smallRecords, first int, slotStart time.Time, deadline time.Duration, n int) {
	if c == nil {
		return
	}
	t.Helper()
	want := 0
	for _, is := range c.is {
		if is {
			want++
		}
	}
	if got := len(*c.ids.Load()); got != want {
		t.Errorf("cut-off nodes: %d peer IDs known, want %d", got, want)
	}
	t.Logf("        cut-off nodes: pushes withheld (cell so far) %d", c.withheld.Load())
	line := func(what string, from, to int, cutoff int64, in func(int) bool) {
		ds, cens, by, _, _ := smallPairs(w, rec, from, to, n, func(k int) bool { return !rec.skipped[k].Load() }, in, cutoff)
		if len(ds)+cens == 0 {
			return
		}
		p50, p90, p99, mx := smallQuantiles(ds, cens)
		t.Logf("        %s: %d pairs; from release p50 %s p90 %s p99 %s max %s; by the cutoff %d/%d (%.4f); undelivered at the slot's end %d",
			what, len(ds)+cens, smallMs(p50), smallMs(p90), smallMs(p99), smallMs(mx), by, len(ds)+cens, float64(by)/float64(len(ds)+cens), cens)
	}
	for _, name := range w.classes {
		for _, of := range smallGroups(&w, c, name) {
			who, in := of.who, of.in
			line(who+", votes", first, first+w.votes, slotStart.Add(deadline).UnixNano(), in)
			for x := 1; x < len(w.kinds); x++ {
				k := w.kinds[x]
				from := first + k.first
				to := from + k.spec.topics*k.spec.count
				cutoff := slotStart.Add(k.spec.cutoff).UnixNano()
				line(who+", kind "+k.spec.name, from, to, cutoff, in)
				if k.spec.stagger.positions > 0 {
					_, _, l := smallVoteCover(&w, rec, from, to, n, cutoff, in)
					t.Logf("        %s, votes in kind %s: %s", who, k.spec.name, l)
				}
			}
		}
	}
	// Every class's others together: quantiles over the classes' own lines can't be combined.
	for x := 1; x < len(w.kinds); x++ {
		k := w.kinds[x]
		from := first + k.first
		line("other nodes, kind "+k.spec.name, from, from+k.spec.topics*k.spec.count, slotStart.Add(k.spec.cutoff).UnixNano(),
			func(i int) bool { return !c.is[i] })
	}
}

// smallBeats holds when each node's heartbeat first falls: its pubsub's start plus its initial delay.
// Every node writes its own element, before its pubsub starts. Empty in lockstep.
type smallBeats struct {
	first []time.Time
	every time.Duration
}

func newSmallBeats(n int) *smallBeats {
	b := &smallBeats{every: gossipsub.MeshParams().HeartbeatInterval}
	if smallHeartbeatPhase() == "random" {
		b.first = make([]time.Time, n)
	}
	return b
}

func (b *smallBeats) note(i int, seed uint64) {
	if b.first != nil {
		b.first[i] = time.Now().Add(network.HeartbeatPhase(i, seed, b.every))
	}
}

// next is how long after at node i's next heartbeat falls, below one interval.
func (b *smallBeats) next(i int, at time.Time) string {
	if b.first == nil {
		return "unknown"
	}
	d := b.first[i].Sub(at) % b.every
	if d < 0 {
		d += b.every
	}
	return smallMs(d)
}

// smallStartGridWait is how long after now the next whole number of heartbeat intervals on the virtual
// clock falls, under SMSG_START_GRID=1; zero without it.
func smallStartGridWait(t cell.TB, now time.Time) time.Duration {
	t.Helper()
	if !smallSwitch(t, "SMSG_START_GRID") {
		return 0
	}
	hb := gossipsub.MeshParams().HeartbeatInterval
	return (hb - time.Duration(now.UnixNano())%hb) % hb
}

// smallProposerReport is what each of the slot's proposers uploaded on gossipsub in the slot, whether it is one of the
// cut-off nodes, and when its first heartbeat of the slot falls.
func smallProposerReport(t cell.TB, nw *network.Network, w smallWorkload, first int, cut *smallCut, beats *smallBeats, slotStart time.Time) {
	t.Helper()
	seen := map[int]bool{}
	for c := 1; c < len(w.kinds); c++ {
		if !w.kinds[c].spec.proposer {
			continue
		}
		i := w.pub[first+w.kinds[c].first]
		if seen[i] {
			continue
		}
		seen[i] = true
		u := cell.UploadStatsOf(nw.Pubsubs[i])
		t.Logf("        proposer node %d (%s): pushed %d B in %d frames, answered %d B in %d frames, IHAVE ids %d in %d B, written in all %d B; cut off %t; first heartbeat %s after the slot's start",
			i, w.class[i], u.PushBytes, u.PushFrames, u.AnswerBytes, u.AnswerFrames, u.IHaveIDs, u.IHaveBytes, u.AllBytes,
			cut != nil && cut.is[i], beats.next(i, slotStart))
	}
}
