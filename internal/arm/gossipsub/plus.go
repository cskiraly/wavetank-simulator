// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package gossipsub

// Gossipsub-Plus: the whole arm's stock gossipsub with the pull discipline and paced gossip of the research build
// (its arm gx, "paced disciplined gossipsub"). Each piece is an option of the pubsub fork, off unless its knob is set:
//
//	SEGMENT_IWANT_DISCIPLINE_MS=<ms>  at most one IWANT per message id within this window; once it passes the next
//	                                  announcer may be asked (pubsub.WithIWantDiscipline)
//	SEGMENT_OFFER_TABLE=1             every announcer of an unseen id is kept, and one window after each ask the best
//	                                  one not yet tried is asked (pubsub.WithOfferTable); needs the discipline
//	SEGMENT_OFFER_PER_PEER=<n>        the table records a peer for at most n undelivered ids (pubsub.OfferPerPeer
//	                                  unset; pubsub.WithOfferPeerBound); needs the table
//	SEGMENT_OFFER_REFUSALS=1          the cell counts what the table did with the announcements (pubsub.WithOfferOutcomes),
//	                                  an instrument; needs the table
//	SEGMENT_IHAVE_PARK=1              each ask is a promise, due SEGMENT_IHAVE_PARK_PROMISE_MS after it (3/4 of the
//	                                  window unset); a peer that breaks SEGMENT_IHAVE_PARK_K of them (2) has its IHAVEs
//	                                  ignored for SEGMENT_IHAVE_PARK_TTL_MS (30 s) (pubsub.WithIHaveCommitmentPark);
//	                                  needs the discipline
//	SEGMENT_GOSSIP_PACE=<k>           the heartbeat's IHAVEs leave one per heartbeat/k tick (pubsub.WithPacedGossip)
//
// rules.go adds the rules of the Gossipsub-Plus and Gossipsub-PushPull specifications to them.
//
// The research build read the same knobs with the same defaults (Prysm cf4fa522a0, segmentintegrationtest's
// topology_test.go and gossippace_test.go), with two differences, both refusals of a cell that set a knob the build
// ignored: the park without the discipline, and the offer table's bound by group. Its arm gx set all six, with the
// window 200 ms, the bound 18,448 in the full slot, the park at k = 1, a promise of 400 ms and a TTL of 30 s, and 16
// ticks a heartbeat.
//
// The disciplined pulls (one announcer at a time, the next after a timeout, no more asks of a peer that broke its
// promise) are card 5 of "Informed Diffusion: making home builders publish fast" (ethresear.ch topic 26151), which
// builds on go-libp2p-pubsub issue #606 and pull request #625, the one-ask-per-id window of the das-simulator-nim, and
// the post "EIP-8411: What segmented payload diffusion is made of" (ethresear.ch topic 26025).

import (
	"cmp"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
)

// Plus is a cell's Gossipsub-Plus settings, read once, and the counters its nodes share.
type Plus struct {
	Window  time.Duration // SEGMENT_IWANT_DISCIPLINE_MS; 0: no discipline, and nothing else of the arm below
	Table   bool          // SEGMENT_OFFER_TABLE
	PerPeer int           // SEGMENT_OFFER_PER_PEER; 0: the fork's default (pubsub.OfferPerPeer)
	Count   bool          // SEGMENT_OFFER_REFUSALS
	Park    bool          // SEGMENT_IHAVE_PARK
	ParkK   int
	Promise time.Duration
	ParkTTL time.Duration
	Pace    int // SEGMENT_GOSSIP_PACE: ticks a heartbeat; 0: unpaced
	tick    time.Duration
	rules   rules     // rules.go
	Pull    *PushPull // Gossipsub-PushPull, which the study sets before it makes the nodes' options; nil without it
	// Adopts names the nodes that follow all this, in a network where the others are stock gossipsub; the study sets it
	// like Pull. Nil: every node.
	Adopts func(i int) bool
	// OthersPlus makes the nodes that Adopts leaves out follow Gossipsub-Plus, without Pull and at gossipsub's own limits
	// (SEGMENT_MAX_IHAVE_MESSAGES, SEGMENT_MAX_IDONTWANT_MESSAGES and SEGMENT_IHAVE_COUNT are for the others).
	OthersPlus bool
	// OthersLimits gives those nodes the cell's limits too, with OthersPlus. One that says Pull's extension has them anyway.
	OthersLimits bool
	// Trace reports node i's requests under SEGMENT_ASK_ORDER; the study sets it like Pull. Nil: nothing is reported.
	Trace func(i int) pubsub.RequestTrace

	// The counters of every node of the cell, which the options hand the routers.
	Retries, Breaks, Parks atomic.Int64
	Outcomes               [3]atomic.Int64 // by pubsub.OfferOutcome, under SEGMENT_OFFER_REFUSALS
}

// PlusFromEnv reads the Gossipsub-Plus knobs; nil when none is set. A knob that needs another fails the cell without
// it, as does a bad value.
func PlusFromEnv(t TB) *Plus {
	t.Helper()
	p := &Plus{}
	set := false
	if v := scenario.Getenv("SEGMENT_IWANT_DISCIPLINE_MS"); v != "" {
		ms, err := strconv.Atoi(v)
		if err != nil || ms <= 0 {
			t.Fatalf("bad SEGMENT_IWANT_DISCIPLINE_MS %q", v)
		}
		p.Window, set = time.Duration(ms)*time.Millisecond, true
	}
	if scenario.Getenv("SEGMENT_IHAVE_PARK") != "" {
		if p.Window == 0 {
			t.Fatalf("SEGMENT_IHAVE_PARK needs SEGMENT_IWANT_DISCIPLINE_MS: a promise is an ask of the discipline")
		}
		p.Park, p.ParkK = true, 2 // forgive one break: honest late answers exist
		if v := scenario.Getenv("SEGMENT_IHAVE_PARK_K"); v != "" {
			k, err := strconv.Atoi(v)
			if err != nil || k < 1 {
				t.Fatalf("bad SEGMENT_IHAVE_PARK_K %q", v)
			}
			p.ParkK = k
		}
		p.Promise = scenario.Millis("SEGMENT_IHAVE_PARK_PROMISE_MS", p.Window*3/4)
		p.ParkTTL = scenario.Millis("SEGMENT_IHAVE_PARK_TTL_MS", 30*time.Second)
		if p.Promise <= 0 || p.ParkTTL <= 0 {
			t.Fatalf("SEGMENT_IHAVE_PARK needs a positive promise and TTL, not %v and %v", p.Promise, p.ParkTTL)
		}
	}
	if scenario.Getenv("SEGMENT_OFFER_TABLE") != "" {
		if p.Window == 0 {
			t.Fatalf("SEGMENT_OFFER_TABLE needs SEGMENT_IWANT_DISCIPLINE_MS: the table re-asks under the discipline")
		}
		p.Table = true
	}
	if v := scenario.Getenv("SEGMENT_OFFER_PER_PEER"); v != "" {
		if !p.Table {
			t.Fatalf("SEGMENT_OFFER_PER_PEER needs SEGMENT_OFFER_TABLE: without the table there is no bound to set")
		}
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			t.Fatalf("bad SEGMENT_OFFER_PER_PEER %q: want a number of at least 1 (the bound by group needs HAVE bitmaps, "+
				"which stay in the simulator's Prysm checkout)", v)
		}
		p.PerPeer = n
	}
	if scenario.Getenv("SEGMENT_OFFER_REFUSALS") != "" {
		if !p.Table {
			t.Fatalf("SEGMENT_OFFER_REFUSALS needs SEGMENT_OFFER_TABLE: without the table nothing is recorded or refused")
		}
		p.Count = true
	}
	if v := scenario.Getenv("SEGMENT_GOSSIP_PACE"); v != "" {
		k, err := strconv.Atoi(v)
		if err != nil || k < 1 {
			t.Fatalf("bad SEGMENT_GOSSIP_PACE %q (want ticks per heartbeat >= 1)", v)
		}
		p.Pace, p.tick, set = k, MeshParams().HeartbeatInterval/time.Duration(k), true
	}
	if !p.rulesFromEnv(t) && !set {
		return nil
	}
	p.limitsFromEnv(t)
	return p
}

// Opts are node i's options: the limits first, which set every parameter; the discipline before the park and the table,
// which need it; the table before its bound, its count and the rules on requests; the pace before the rules on
// announcements; and Gossipsub-PushPull last. A node that does not adopt the rules has none, or under OthersPlus all but
// the limits and Gossipsub-PushPull; it has the limits where limits says so, and Gossipsub-PushPull's extension alone
// where it says that.
func (p *Plus) Opts(i int) []pubsub.Option {
	if p == nil {
		return nil
	}
	adopts := p.Adopts == nil || p.Adopts(i)
	if !adopts && !p.OthersPlus {
		return nil
	}
	var opts []pubsub.Option
	if p.limits(i, adopts) {
		opts = p.rules.limitOpts()
	}
	if p.Window > 0 {
		opts = append(opts, pubsub.WithIWantDiscipline(p.Window))
		if p.Park {
			opts = append(opts, pubsub.WithIHaveCommitmentPark(p.ParkK, p.Promise, p.ParkTTL, &p.Breaks, &p.Parks))
		}
		if p.Table {
			opts = append(opts, pubsub.WithOfferTable(&p.Retries))
			if p.PerPeer > 0 {
				opts = append(opts, pubsub.WithOfferPeerBound(p.PerPeer))
			}
			if p.Count {
				opts = append(opts, pubsub.WithOfferOutcomes(func(_ string, o pubsub.OfferOutcome) { p.Outcomes[o].Add(1) }))
			}
			var trace pubsub.RequestTrace
			if p.Trace != nil {
				trace = p.Trace(i)
			}
			opts = append(opts, p.rules.requestOpts(trace)...)
		}
	}
	if p.Pace > 0 {
		opts = append(opts, pubsub.WithPacedGossip(p.tick, 0))
	}
	opts = append(opts, p.rules.gossipOpts(i, p.limits(i, adopts))...)
	if !adopts {
		if p.Pull.says(i, false) {
			opts = append(opts, pubsub.WithPushPullExtension())
		}
		return opts
	}
	return append(opts, p.Pull.opts(i)...)
}

// limits reports whether node i has the cell's limits of announcements and of IDONTWANTs.
func (p *Plus) limits(i int, adopts bool) bool {
	return adopts || p.OthersPlus && (p.OthersLimits || p.Pull.says(i, false))
}

// Ordered reports whether the cell sets whom a retry asks (SEGMENT_ASK_ORDER).
func (p *Plus) Ordered() bool { return p != nil && p.rules.ordered }

// PushPull is the cell's Gossipsub-PushPull, nil without it.
func (p *Plus) PushPull() *PushPull {
	if p == nil {
		return nil
	}
	return p.Pull
}

// Runs reads from node i's router ps which of the cell's pieces it runs, of those that can be read: the pace, the rules on
// requests, the retries' order, the publisher's wait, Gossipsub-PushPull with a limit, whether it heeds its peers'
// extension, and the limit of announcements. Whether it says the extension only its peers can tell. wrong names those that it runs and shouldn't, or the reverse, and of is how many the cell has.
func (p *Plus) Runs(i int, ps *pubsub.PubSub) (wrong []string, of int) {
	_, pace := ps.PacedGossipStats()
	_, request := ps.RequestRulesStats()
	_, order := ps.RequestOrderStats()
	_, own := ps.OwnGossipStats()
	_, pull := ps.AnnounceLimitPushes()
	_, extension := ps.PushPullPeers()
	adopts := p.Adopts == nil || p.Adopts(i)
	for _, x := range []struct {
		name              string
		has, others, runs bool
	}{
		{"the pace", p.Pace > 0, true, pace}, {"the rules on requests", p.rules.request != nil, true, request},
		{"the retries' order", p.rules.ordered, true, order}, {"the publisher's wait", p.rules.ownWait, true, own},
		{"push-pull", p.Pull != nil && p.Pull.Limit > 0, false, pull}, {"the extension", p.Pull != nil && p.Pull.Extension, p.Pull.says(i, false), extension},
	} {
		if x.has {
			of++
		}
		if x.runs != (x.has && (adopts || p.OthersPlus && x.others)) {
			wrong = append(wrong, x.name)
		}
	}
	if p.rules.maxIHave > 0 || p.rules.ihaveOnly {
		of++
		limit, ihaveOnly := MeshParams().MaxIHaveMessages, false
		if p.limits(i, adopts) {
			limit, ihaveOnly = cmp.Or(p.rules.maxIHave, limit), p.rules.ihaveOnly
		}
		if n, only, _ := ps.IHaveLimit(); n != limit || only != ihaveOnly {
			wrong = append(wrong, fmt.Sprintf("a limit of %d announcements (IHAVEs alone %t), not of %d (%t)", n, only, limit, ihaveOnly))
		}
	}
	return wrong, of
}

// SetupLine says what the arm runs, for the cell's setup lines; empty without Gossipsub-Plus.
func (p *Plus) SetupLine() string {
	if p == nil {
		return ""
	}
	var parts []string
	if p.Window > 0 {
		parts = append(parts, fmt.Sprintf("IWANT discipline: one ask of an id at a time, window %v (SEGMENT_IWANT_DISCIPLINE_MS)", p.Window))
	}
	if p.Table {
		ids := fmt.Sprintf("%d announcers an id", pubsub.OfferPerID)
		if p.rules.allOffers {
			ids = "every announcer of an id"
		}
		bound, from := pubsub.OfferPerPeer, "the default"
		if p.PerPeer > 0 {
			bound, from = p.PerPeer, "SEGMENT_OFFER_PER_PEER"
		}
		parts = append(parts, fmt.Sprintf("offer table: re-asks the next announcer a window after each ask, at most %d "+
			"undelivered ids a peer (%s) and %s (SEGMENT_OFFER_TABLE)", bound, from, ids))
	}
	if p.Park {
		parts = append(parts, fmt.Sprintf("commitment park: an ask unanswered after %v is a broken promise, %d of them park "+
			"the peer's IHAVEs for %v (SEGMENT_IHAVE_PARK, _K, _PROMISE_MS, _TTL_MS)", p.Promise, p.ParkK, p.ParkTTL))
	}
	if p.Pace > 0 {
		parts = append(parts, fmt.Sprintf("paced gossip: the heartbeat's IHAVEs leave one per %v tick, %d a heartbeat "+
			"(SEGMENT_GOSSIP_PACE)", p.tick, p.Pace))
	}
	parts = append(parts, p.rules.setup()...)
	return "gossipsub-plus: " + strings.Join(parts, "; ")
}

// Lines are the counters over every node since the cell's start: the retries, the offer outcomes, the breaks and
// parks, the paced gossip, and rules.go's, each when its piece runs. nodes are the cell's routers, nil for one not
// built, class each node's class, and classes the classes in the report's order; both are nil in a cell without classes.
func (p *Plus) Lines(nodes []*pubsub.PubSub, class, classes []string) []string {
	if p == nil {
		return nil
	}
	var lines []string
	if p.Table {
		lines = append(lines, fmt.Sprintf("gossipsub-plus (cell so far): offer table %d timer-driven retries", p.Retries.Load()))
	}
	if p.Count {
		lines = append(lines, fmt.Sprintf("gossipsub-plus (cell so far): offer table recorded %d, refused at the per-peer bound %d, at the per-id bound %d",
			p.Outcomes[pubsub.OfferRecorded].Load(), p.Outcomes[pubsub.OfferRefusedPeerBound].Load(), p.Outcomes[pubsub.OfferRefusedIDBound].Load()))
	}
	if p.Park {
		lines = append(lines, fmt.Sprintf("gossipsub-plus (cell so far): commitment enforcement %d broken promises, %d peers parked (node-events)",
			p.Breaks.Load(), p.Parks.Load()))
	}
	if p.Pace > 0 {
		var s pubsub.PacedGossipStat
		for _, n := range nodes {
			if n == nil {
				continue
			}
			if x, ok := n.PacedGossipStats(); ok {
				s.Released += x.Released
				s.Dropped += x.Dropped
				s.Deferred += x.Deferred
				s.Emptied += x.Emptied
			}
		}
		lines = append(lines, fmt.Sprintf("gossipsub-plus (cell so far): paced gossip released %d, dropped stale or to a peer gone %d, "+
			"deferred young %d, nothing left to offer %d", s.Released, s.Dropped, s.Deferred, s.Emptied))
	}
	lines = append(lines, p.rules.lines(nodes, class, classes)...)
	return append(lines, p.Pull.lines(nodes)...)
}
