// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

// The observation horizon: every node read at one instant, the deadline after publish, on the
// happy path and the censored one alike. Before it, a cell's byte counters were read when its
// last node completed (so what arrived afterwards was never counted) or not at all (the timeout
// path returned before aggregating), and no cell had ever reported how long its requests took
// to be answered, how many were still open, or how much of its writers' time the transport held.
// The snapshot is passive: it reads the tracers, the routers' request ledgers and their outbound
// queues, and decides nothing.

import (
	"sort"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/report"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	"github.com/libp2p/go-libp2p/core/peer"
)

// HorizonReads is what the horizon and the upload lines read of a network: each node's instruments, the hosts' ids
// in node order, and the access links' counters (nil when the network has none). The caller builds it from its network
// before the reads; the reads themselves happen where the horizon and the upload lines call the instruments and the
// counters.
type HorizonReads struct {
	Ins   []*trace.Instruments
	IDs   []peer.ID
	Links network.LinkCounters
}

// Horizon is a message's observation horizon: what NewHorizon sets up before the run, what Take reads of every node
// at the deadline, and what Lines prints, per population and for the publisher.
type Horizon struct {
	At     time.Duration // the horizon, relative to publish
	TakeAt time.Time     // the instant it was taken
	Taken  bool
	// per node, at the horizon
	Rx, Ctrl, Dups []int
	// DupStats reads each node's duplicate arrivals against its own first deliveries; Segments
	// is K, the distinct frames anyone was delivered by the horizon.
	DupStats []NodeDups
	Segments int
	Ledgers  []*trace.RequestLedger
	Outbound []map[peer.ID]trace.OutboundStat
	// CoDel's own drops on each node's access link, uplink and downlink summed, with the
	// enqueued count as the denominator. A drop rate with no denominator cannot be acted on,
	// and a cell that never congests must be distinguishable from one whose CoDel was
	// configured never to drop (SIMNET_CODEL_TARGET_MS does exactly that).
	LinkDropped, LinkEnqueued []int
	// the populations reported separately, in report order; Attacker is the injected set, so
	// Take can class the honest nodes by how many attackers sit in their mesh
	PopNames []string
	Pops     map[string][]int
	Attacker map[int]bool
	// Pub is the message's publisher. Base, in a multi-message cell's later messages, is the
	// routers' cumulative counters at the message's publish, so the snapshot reads this message
	// alone: request records from Base.At on, pushes and outbound counters as differences.
	Pub  int
	Base *HorizonBase
	// PubID and PubMesh identify the publisher and its mesh at the horizon, for the source's pulls (sourcePulls).
	PubID   peer.ID
	PubMesh map[peer.ID]bool
	IDs     []peer.ID
	// The cross-check with the specification's toy (xcheck.go): per node its reading, the
	// push degree each node's frames are checked against, and the pull discipline's window.
	XC        []XCheckNode
	Degree    func(int) int
	AskWindow time.Duration
	// StartAt is the publish instant, for the source's timeline; AskFirst and AskRetry are the asks
	// to the publisher that were their asker's first ask for the id, and later ones.
	StartAt            time.Time
	AskFirst, AskRetry int
	// RepairExtra, when set, is the rebuilt chunks node i wrote to each peer outside the fork's queues
	// (the caller sets it for an arm that repairs), with their data bytes, since the message's publish: read
	// into the node's OutboundStat at Take, so that the repair line (repairOf) counts them as the fork's.
	RepairExtra func(i int) map[peer.ID][2]int64
}

// HorizonBase is what the routers had counted before a message was published.
type HorizonBase struct {
	At                        time.Time
	Unasked                   []int
	Outbound                  []map[peer.ID]trace.OutboundStat
	LinkDropped, LinkEnqueued []int
}

// TakeHorizonBase reads the routers' cumulative request and outbound counters at publish, from r.
func TakeHorizonBase(r HorizonReads) *HorizonBase {
	b := &HorizonBase{At: time.Now(), Unasked: make([]int, len(r.Ins)), Outbound: make([]map[peer.ID]trace.OutboundStat, len(r.Ins))}
	for i, in := range r.Ins {
		if l := in.Requests(); l != nil {
			b.Unasked[i] = l.Unasked
		}
		b.Outbound[i] = in.Outbound()
	}
	b.LinkDropped, b.LinkEnqueued = make([]int, len(r.Ins)), make([]int, len(r.Ins))
	if r.Links != nil {
		for i, ls := range r.Links.LinkStats() {
			if i >= len(b.LinkDropped) {
				break
			}
			b.LinkDropped[i] = int(ls.Uplink.PacketsDropped + ls.Downlink.PacketsDropped)    // lint:ignore uintcast -- packet counts.
			b.LinkEnqueued[i] = int(ls.Uplink.PacketsEnqueued + ls.Downlink.PacketsEnqueued) // lint:ignore uintcast -- packet counts.
		}
	}
	return b
}

// Since is node i's ledger and outbound counters with the base taken out. Peaks and the longest
// write stay cumulative over the cell: a difference of maxima means nothing.
func (b *HorizonBase) Since(i int, l *trace.RequestLedger, out map[peer.ID]trace.OutboundStat) (*trace.RequestLedger, map[peer.ID]trace.OutboundStat) {
	if b == nil {
		return l, out
	}
	if l != nil {
		w := &trace.RequestLedger{Unasked: l.Unasked - b.Unasked[i]}
		for _, r := range l.Records {
			t0 := r.Arrived
			if len(r.Asks) > 0 {
				t0 = r.Asks[0].At
			}
			if !t0.Before(b.At) {
				w.Records = append(w.Records, r)
			}
		}
		l = w
	}
	for p, s := range out {
		o, ok := b.Outbound[i][p]
		if !ok {
			continue
		}
		s.WriteBlocked -= o.WriteBlocked
		s.Writes -= o.Writes
		s.RepairFrames -= o.RepairFrames
		s.RepairBytes -= o.RepairBytes
		out[p] = s
	}
	return l, out
}

// NewHorizon is the horizon of a message from publisher pub over n nodes, to be taken at the deadline at (relative to
// publish), with the populations drawn. base is nil for a cell's first message and TakeHorizonBase's reading for its later ones.
func NewHorizon(t TB, n int, at time.Duration, pub int, base *HorizonBase) *Horizon {
	h := &Horizon{At: at, StartAt: time.Now(), Rx: make([]int, n), Ctrl: make([]int, n), Dups: make([]int, n),
		DupStats: make([]NodeDups, n),
		Ledgers:  make([]*trace.RequestLedger, n), Outbound: make([]map[peer.ID]trace.OutboundStat, n),
		LinkDropped: make([]int, n), LinkEnqueued: make([]int, n), Pub: pub, Base: base}
	h.PopNames, h.Pops = Populations(t, n, pub)
	h.Attacker = map[int]bool{}
	for _, i := range h.Pops["attacker"] {
		h.Attacker[i] = true
	}
	return h
}

// PayloadRx is a node's payload bytes received on either path: the segment study's variant B
// (partial messages) carries them in partial messages, variants A (segments on one shared topic)
// and C (a topic per segment) never do.
func PayloadRx(tr *trace.RecordingTracer) int {
	_, _, rx, _ := tr.Counts()
	prx, _, _, _ := tr.PartialCounts()
	return rx + prx
}

// Take reads every node, through r. Runs in the bubble at the horizon; the routers are alive.
func (h *Horizon) Take(r HorizonReads, tracers []*trace.RecordingTracer) {
	for i := range tracers {
		d, _, _, _ := tracers[i].Counts()
		h.Rx[i], h.Ctrl[i], h.Dups[i] = PayloadRx(tracers[i]), tracers[i].ControlSeen().BytesRecv, d
		h.Ledgers[i], h.Outbound[i] = h.Base.Since(i, r.Ins[i].Requests(), r.Ins[i].Outbound())
		if h.RepairExtra != nil && h.Outbound[i] != nil {
			for p, c := range h.RepairExtra(i) {
				s := h.Outbound[i][p]
				s.RepairFrames += c[0]
				s.RepairBytes += c[1]
				h.Outbound[i][p] = s
			}
		}
	}
	h.takeDups(r, tracers)
	h.xcTake(r, tracers)
	h.PubID = r.IDs[h.Pub]
	h.IDs = append(h.IDs, r.IDs...)
	h.PubMesh = map[peer.ID]bool{}
	for _, p := range tracers[h.Pub].MeshPeerIDs() {
		h.PubMesh[p] = true
	}
	// LinkStats is indexed the way the hosts are: simlibp2p builds them in index order and each
	// calls NewEndpoint once.
	if r.Links != nil {
		for i, ls := range r.Links.LinkStats() {
			if i >= len(h.LinkDropped) {
				break
			}
			h.LinkDropped[i] = int(ls.Uplink.PacketsDropped + ls.Downlink.PacketsDropped)    // lint:ignore uintcast -- packet counts.
			h.LinkEnqueued[i] = int(ls.Uplink.PacketsEnqueued + ls.Downlink.PacketsEnqueued) // lint:ignore uintcast -- packet counts.
			if h.Base != nil {
				h.LinkDropped[i] -= h.Base.LinkDropped[i]
				h.LinkEnqueued[i] -= h.Base.LinkEnqueued[i]
			}
		}
	}
	// Exposure classes: honest nodes by the attackers in their mesh at the horizon (a capture
	// attack's victims are the exposed nodes, not a placed set).
	if len(h.Attacker) > 0 {
		idx := make(map[peer.ID]int, len(r.IDs))
		for i, id := range r.IDs {
			idx[id] = i
		}
		for _, i := range h.Pops["honest"] {
			c := 0
			for _, p := range tracers[i].MeshPeerIDs() {
				if h.Attacker[idx[p]] {
					c++
				}
			}
			cls := "x0"
			switch {
			case c >= 5:
				cls = "x5p"
			case c >= 3:
				cls = "x3_4"
			case c >= 1:
				cls = "x1_2"
			}
			h.Pops[cls] = append(h.Pops[cls], i)
		}
		for _, cls := range []string{"x0", "x1_2", "x3_4", "x5p"} {
			if len(h.Pops[cls]) > 0 {
				h.PopNames = append(h.PopNames, cls)
			}
		}
	}
	h.TakeAt = time.Now()
	h.Taken = true
}

// Populations names the node sets the horizon reports separately: honest (every non-publisher
// node not injected as an adversary), attacker (withholders and spoofers), and among the honest
// the link classes when the cell has them — slow (thin links), dc (datacenter) and other. The
// sets follow the injectors' and the harness's meshLinks' own selection (MeshLinkCounts,
// SigmaNodeClasses), so a node is in exactly the class it was built with.
func Populations(t TB, n, pub int) ([]string, map[string][]int) {
	attacker := map[int]bool{}
	for i := range FailWithholdSet(t, n) {
		attacker[i] = true
	}
	for i := range FailSpoofSet(t, n) {
		attacker[i] = true
	}
	dcCount, slowCount := MeshLinkCounts(t, n)
	pops := map[string][]int{}
	add := func(name string, i int) { pops[name] = append(pops[name], i) }
	// Under the heterogeneity sweep there are no index blocks -- every node is its own class --
	// so the classes are read off the same draw the harness's meshLinks used. Both call the generator rather
	// than one of them re-deriving the boundaries: a per-class table that does not describe the
	// cell is the same failure as the wire basis, and it looks like a result.
	sigma := SigmaSweepOn(t, n)
	slowSet, dcSet := SigmaNodeClasses(t, n)
	inClass := map[int]string{}
	if sigma {
		slowCount, dcCount = len(slowSet), len(dcSet)
		for _, i := range slowSet {
			inClass[i] = "slow"
		}
		for _, i := range dcSet {
			inClass[i] = "dc"
		}
	}
	for i := range n {
		if i == pub {
			continue
		}
		if attacker[i] {
			add("attacker", i)
			continue
		}
		add("honest", i)
		switch {
		case i == 0:
			// Node 0 is a receiver only when another node publishes (multi-message cells); it
			// has the base link, whatever the index blocks after it are.
			add("other", i)
		case sigma:
			if c, ok := inClass[i]; ok {
				add(c, i)
			} else {
				add("other", i)
			}
		case i < 1+dcCount:
			add("dc", i)
		case i < 1+dcCount+slowCount:
			add("slow", i)
		default:
			add("other", i)
		}
	}
	names := []string{"honest"}
	if len(pops["attacker"]) > 0 {
		names = append(names, "attacker")
	}
	if dcCount > 0 || slowCount > 0 {
		for _, c := range []string{"slow", "dc", "other"} {
			if len(pops[c]) > 0 {
				names = append(names, c)
			}
		}
	} else {
		delete(pops, "other")
	}
	if _, holders := NarrowHolders(t, n); len(holders) > 0 {
		pops["holder"] = holders
		names = append(names, "holder")
	}
	return names, pops
}

// Lines renders the horizon (report.HorizonLines): per population its bytes, its requests and its outbound
// queues, then the publisher's queues alone. compAt and rxAtComp are the caller's: each node's completion, relative to
// publish (zero when it did not complete), and the payload bytes it had received then.
func (h *Horizon) Lines(compAt []time.Duration, rxAtComp []int) []string {
	if h == nil || !h.Taken {
		return nil
	}
	hr := report.Horizon{AtMs: h.At.Milliseconds()}
	for _, name := range h.PopNames {
		set := h.Pops[name]
		if len(set) == 0 {
			continue
		}
		pop := report.HorizonPop{Name: name, N: len(set)}
		// bytes
		var rx, ctrl, dups, done, post int
		for _, i := range set {
			rx += h.Rx[i]
			ctrl += h.Ctrl[i]
			dups += h.Dups[i]
			if compAt[i] > 0 && compAt[i] <= h.At {
				done++
				post += h.Rx[i] - rxAtComp[i]
			}
		}
		postPer := 0
		if done > 0 {
			postPer = post / done
		}
		pop.Bytes = report.HorizonBytes{Done: done, RxPerNode: rx / len(set), CtrlPerNode: ctrl / len(set), Dups: dups,
			PostPerNode: postPer}
		if h.Segments > 0 {
			d, c := h.dupsOf(set, dups), h.cancelOf(set)
			pop.Dups, pop.Cancel = &d, &c
		}
		// CoDel drops, with their denominator. Zero drops over zero enqueued means the snapshot
		// could not read the link, which is a different fact from an uncongested cell.
		var codelDropped, codelEnqueued int
		for _, i := range set {
			codelDropped += h.LinkDropped[i]
			codelEnqueued += h.LinkEnqueued[i]
		}
		if codelEnqueued > 0 {
			pop.Codel = &report.HorizonCodel{Dropped: codelDropped, Enqueued: codelEnqueued}
		}
		// requests
		var asked, answered, overtaken, open, abandoned, dropped, pushes, asks, adups int
		var service, ages, topShare, answerers []float64
		for _, i := range set {
			l := h.Ledgers[i]
			if l == nil {
				continue
			}
			pushes += l.Unasked
			byPeer := map[peer.ID]int{}
			nodeAnswered := 0
			done := compAt[i] > 0 && compAt[i] <= h.At
			for _, r := range l.Records {
				asked++
				asks += len(r.Asks)
				adups += r.Dups
				for _, a := range r.Asks {
					if a.Dropped {
						dropped++
					}
				}
				if r.Arrived.IsZero() {
					// An unanswered ask on a node that has completed was abandoned, not failed: the
					// node stopped needing it (a code's spare ids, a group's tail after the fact).
					if done {
						abandoned++
						continue
					}
					open++
					ages = append(ages, float64(h.TakeAt.Sub(r.Asks[0].At)))
					continue
				}
				if !r.Solicited {
					overtaken++
					continue
				}
				answered++
				nodeAnswered++
				byPeer[r.From]++
				var askAt time.Time
				for _, a := range r.Asks {
					if a.Peer == r.From && !a.At.After(r.Arrived) {
						askAt = a.At
					}
				}
				service = append(service, float64(r.Arrived.Sub(askAt)))
			}
			if nodeAnswered > 0 {
				top := 0
				for _, c := range byPeer {
					if c > top {
						top = c
					}
				}
				topShare = append(topShare, float64(top)/float64(nodeAnswered))
				answerers = append(answerers, float64(len(byPeer)))
			}
		}
		for _, v := range [][]float64{service, ages, topShare, answerers} {
			sort.Float64s(v)
		}
		asksPerID := 0.0
		if asked > 0 {
			asksPerID = float64(asks) / float64(asked)
		}
		pop.Requests = report.HorizonRequests{Asked: asked, Answered: answered, Overtaken: overtaken, Open: open,
			Abandoned: abandoned, DroppedAsks: dropped, Pushes: pushes, AnsweredDups: adups,
			AgeP50: report.Quantile(ages, 0.5), AsksPerID: asksPerID,
			ServiceP50: report.Quantile(service, 0.5), ServiceP90: report.Quantile(service, 0.9), ServiceP99: report.Quantile(service, 0.99),
			TopShareP50: report.Quantile(topShare, 0.5), AnswerersP50: report.Quantile(answerers, 0.5)}
		// outbound
		pop.Outbound = h.outboundOf(set)
		pop.Repair = h.repairOf(set)
		pop.XCheck = h.xcheckLine(set)
		hr.Pops = append(hr.Pops, pop)
	}
	hr.PubOutbound = h.outboundOf([]int{h.Pub})
	hr.PubXCheck = h.xcheckLine([]int{h.Pub})
	hr.SourcePulls = h.sourcePulls()
	return report.HorizonLines(hr)
}

// sourcePulls reads, from the receivers' request ledgers, the pulls the publisher answered:
// how many ids and from how many askers, how many of those askers sit in its mesh, and whether
// the publisher was the id's first ask or a later one (a retry or a hedge after another
// announcer). Asks to it that another peer's copy overtook are counted apart.
func (h *Horizon) sourcePulls() report.HorizonSourcePulls {
	var answered, first, later, overtaken, asks, meshAskers int
	askers := map[int]bool{}
	for i, l := range h.Ledgers {
		if l == nil || i == h.Pub {
			continue
		}
		for _, r := range l.Records {
			askedPub := false
			for _, a := range r.Asks {
				if a.Peer == h.PubID {
					asks++
					askedPub = true
				}
			}
			if !askedPub {
				continue
			}
			if r.Arrived.IsZero() || r.From != h.PubID || !r.Solicited {
				overtaken++
				continue
			}
			answered++
			askers[i] = true
			if len(r.Asks) > 0 && r.Asks[0].Peer == h.PubID {
				first++
			} else {
				later++
			}
		}
	}
	for i := range askers {
		if i < len(h.IDs) && h.PubMesh[h.IDs[i]] {
			meshAskers++
		}
	}
	return report.HorizonSourcePulls{Asks: asks, Answered: answered, First: first, Later: later, Overtaken: overtaken,
		Askers: len(askers), MeshAskers: meshAskers}
}

// NodeDups is one node's duplicate arrivals by the horizon, each read against the node's own
// first delivery of the same frame: how far behind it landed, and the share of K the node still
// lacked at that instant (0 once complete). It is the instrument for a dispatch-time cancel: the
// first-arrival matrix cannot say when the copies that are not first arrive, and that timing is
// what decides whether such a cancel could have reached them.
type NodeDups struct {
	Events  int
	Offsets []time.Duration
	Wants   []float64
	// The sender's side of each duplicate, Joined through the dispatch ledger of the simulator's
	// earlier pubsub fork, which no router here keeps, so these stay zero and the cancel line (cancelOf)
	// prints them as the carried arms always printed them: Joined is the
	// duplicates whose sender recorded popping that frame to this node; of those, Failed were
	// popped after this node's HAVE had reached the sender (a cancel that did not fire), Blind
	// were popped before this node had its first copy (no Signal could have helped), Signal
	// were popped in between (the have-Signal's latency window), and Pull came from a sender
	// outside this node's mesh — an IWANT answer, which no have-Signal reaches under the
	// protocol. HaveDelay is HAVE arrival at the sender less this node's first delivery; Flight
	// is arrival less pop; SignalGap is pop less first delivery for the Signal class — the speed
	// a have-Signal would need.
	Joined, Failed, Blind, Signal, Pull int
	// FailedStrict is the Failed duplicates whose HAVE reached the sender strictly before the
	// pop; the rest of Failed share the pop's virtual instant, a goroutine-order race.
	FailedStrict                 int
	HaveDelay, Flight, SignalGap []time.Duration
	// LateGap is pop less HAVE arrival for the FailedStrict class: how long the sender had the
	// HAVE before it popped the frame anyway.
	LateGap []time.Duration
}

// takeDups reads every tracer's duplicate log against its first deliveries, for Take. K is the distinct frames anyone
// was delivered by the horizon, so no arm has to say how many it published.
func (h *Horizon) takeDups(r HorizonReads, tracers []*trace.RecordingTracer) {
	firsts := make([]map[trace.Digest]time.Time, len(tracers))
	events := make([][]trace.RecvEvent, len(tracers))
	all := map[trace.Digest]struct{}{}
	for i, tr := range tracers {
		tr.Mu.Lock()
		f := make(map[trace.Digest]time.Time, len(tr.Recvs))
		for _, e := range tr.Recvs {
			if _, seen := f[e.What]; !seen {
				f[e.What] = e.At
			}
		}
		events[i] = append([]trace.RecvEvent(nil), tr.Dups...)
		tr.Mu.Unlock()
		for d := range f {
			all[d] = struct{}{}
		}
		firsts[i] = f
	}
	h.Segments = len(all)
	for i := range tracers {
		f := firsts[i]
		order := make([]time.Time, 0, len(f))
		for _, at := range f {
			order = append(order, at)
		}
		sort.Slice(order, func(a, b int) bool { return order[a].Before(order[b]) })
		nd := NodeDups{Events: len(events[i])}
		for _, e := range events[i] {
			first, ok := f[e.What]
			if !ok {
				continue
			}
			nd.Offsets = append(nd.Offsets, e.At.Sub(first))
			held := sort.Search(len(order), func(j int) bool { return !order[j].Before(e.At) })
			nd.Wants = append(nd.Wants, float64(h.Segments-held)/float64(h.Segments))
		}
		h.DupStats[i] = nd
	}
}

// cancelOf is the set's duplicates read from their senders' side (report.HorizonCancel): the share whose sender
// popped them after the receiver's HAVE had arrived (a cancel that failed), before the receiver
// had its first copy (blind), or in between (the have-signal's window); the have-signal's delay
// as the sender saw it; the pop-to-arrival flight; and, for the window class, how long after
// the first copy the pop came — the latency a have-signal would need to have caught it.
func (h *Horizon) cancelOf(set []int) report.HorizonCancel {
	var events, joined, failed, blind, signal, pull int
	var haveDelay, flight, gap []float64
	for _, i := range set {
		nd := h.DupStats[i]
		events += nd.Events
		joined += nd.Joined
		failed += nd.Failed
		blind += nd.Blind
		signal += nd.Signal
		pull += nd.Pull
		for _, d := range nd.HaveDelay {
			haveDelay = append(haveDelay, float64(d))
		}
		for _, d := range nd.Flight {
			flight = append(flight, float64(d))
		}
		for _, d := range nd.SignalGap {
			gap = append(gap, float64(d))
		}
	}
	for _, v := range [][]float64{haveDelay, flight, gap} {
		sort.Float64s(v)
	}
	return report.HorizonCancel{Events: events, Joined: joined, Failed: failed, Blind: blind, Signal: signal, Pull: pull,
		HaveP50: report.Quantile(haveDelay, 0.5), HaveP90: report.Quantile(haveDelay, 0.9),
		FlightP50: report.Quantile(flight, 0.5), FlightP90: report.Quantile(flight, 0.9),
		GapP50: report.Quantile(gap, 0.5), GapP90: report.Quantile(gap, 0.9)}
}

// dupsOf is the class's duplicate arrivals (report.HorizonDups): the count against the tracer counter (they must
// agree), copies per frame per receiver from events, the offset behind the first copy, and the
// receiver's remaining want set when the copy landed -- the duplicates' curve against what was still wanted, from
// per-arrival events.
func (h *Horizon) dupsOf(set []int, counter int) report.HorizonDups {
	var offs []float64
	var events int
	var offB [5]int  // <50, 50-100, 100-200, 200-500, >=500 ms
	var wantB [6]int // complete, <=1/8, 1/8-1/4, 1/4-1/2, 1/2-3/4, >3/4 of K still wanted
	for _, i := range set {
		nd := h.DupStats[i]
		events += nd.Events
		for _, o := range nd.Offsets {
			ms := o.Milliseconds()
			switch {
			case ms < 50:
				offB[0]++
			case ms < 100:
				offB[1]++
			case ms < 200:
				offB[2]++
			case ms < 500:
				offB[3]++
			default:
				offB[4]++
			}
			offs = append(offs, float64(o))
		}
		for _, w := range nd.Wants {
			switch {
			case w <= 0:
				wantB[0]++
			case w <= 0.125:
				wantB[1]++
			case w <= 0.25:
				wantB[2]++
			case w <= 0.5:
				wantB[3]++
			case w <= 0.75:
				wantB[4]++
			default:
				wantB[5]++
			}
		}
	}
	sort.Float64s(offs)
	return report.HorizonDups{Events: events, Counter: counter, SetLen: len(set), Segments: h.Segments,
		Arrivals: len(offs), Off: offB, Want: wantB, OffP50: report.Quantile(offs, 0.5), OffP90: report.Quantile(offs, 0.9)}
}

// repairOf is the rebuilt chunks (the specification's push_rebuilt, §4.6) written to the nodes in set by every node,
// after the dispatch-time cancel (OutboundStat.RepairFrames), and their data bytes per node of the set: rx/node's
// basis, so the repair's share of the copies is data/node over the object's bytes. Nil when none was written.
func (h *Horizon) repairOf(set []int) *report.HorizonRepair {
	if len(set) == 0 || len(h.IDs) == 0 {
		return nil
	}
	in := make(map[peer.ID]bool, len(set))
	for _, i := range set {
		in[h.IDs[i]] = true
	}
	var frames, bytes int64
	for _, m := range h.Outbound {
		for p, s := range m {
			if in[p] {
				frames += s.RepairFrames
				bytes += s.RepairBytes
			}
		}
	}
	if frames == 0 {
		return nil
	}
	return &report.HorizonRepair{Frames: frames, DataPerNode: bytes / int64(len(set))}
}

// outboundOf is the set's outbound queues (report.HorizonOutbound).
func (h *Horizon) outboundOf(set []int) report.HorizonOutbound {
	var peak, blocked, busiest []float64
	for _, i := range set {
		m := h.Outbound[i]
		if m == nil {
			continue
		}
		var pk, bl, bs int64
		for _, s := range m {
			if s.PeakQueuedBytes > pk {
				pk = s.PeakQueuedBytes
			}
			bl += int64(s.WriteBlocked)
			if int64(s.WriteBlocked) > bs {
				bs = int64(s.WriteBlocked)
			}
		}
		peak = append(peak, float64(pk))
		blocked = append(blocked, float64(bl))
		busiest = append(busiest, float64(bs))
	}
	for _, v := range [][]float64{peak, blocked, busiest} {
		sort.Float64s(v)
	}
	return report.HorizonOutbound{Single: len(set) == 1, PeakP50: report.Quantile(peak, 0.5), PeakP90: report.Quantile(peak, 0.9),
		BlockedP50: report.Quantile(blocked, 0.5), BlockedP90: report.Quantile(blocked, 0.9), BusiestP50: report.Quantile(busiest, 0.5)}
}
