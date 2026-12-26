// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

// The payload cell's variant: its arms, its gate and the driver's parts.

import (
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/diag"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/report"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
)

// MeshVariant is the shared-topic variant (segments on one shared topic): the whole payload, or K segments, or
// K+parity coded segments, all on one gossip topic, optionally over the forked
// phase-forwarding router.
type MeshVariant struct {
	// Fields are ordered widest-first: nogo's maligned check rejects the natural grouping.
	Unit    int // the segment size the arm was cut at; 0 for the whole message
	ArmName string
	Arm     WireArm
	// Warm is an unrelated payload of the same shape, diffused before the measured one so
	// every QUIC connection that will carry the payload has already left slow start. Zero
	// value disables it: the study's figures are all cold-transport runs.
	Warm   WireArm
	Whole  WireArm
	PhaseR int
	// WholePhaseR >= 0 puts the whole arm on phase forwarding at that push degree
	// (SEGMENT_WHOLE_PHASE_R); -1 keeps stock eager push.
	WholePhaseR int
	// Regime, when active, picks each node's push degree and whether it runs the request
	// discipline and the tail hedge from R on its own uplink (the oracle rule).
	Regime RegimeRule
	// Fast marks the relays whose own uplink reaches SEGMENT_A_PHASE_R_FAST_MBPS; they push at
	// fastR instead of phaseR (the uplink-class push degree). Nil when unset.
	Fast   []bool
	FastR  int
	Rate   int
	OneWay time.Duration
	// stopPull keeps a per-node StopPullGate, which the watch goroutine flips when the node
	// completes; gates are created lazily, as PubsubOpts used to be the first place the node index
	// appeared. (The old pubsub fork's request gate that read them isn't in Wavetank.)
	gates  map[int]*StopPullGate
	gateMu sync.Mutex

	// FastNode0 makes node 0 a fast relay like any other node of its uplink: in a cell whose
	// publishers are spread (TestSmallMessages) node 0 is not the source.
	FastNode0 bool
	StopPull  bool
	// PhaseMatch, when set, is the phase arm's topic matcher, and the per-message pull rules go with
	// it (WithPhaseScopedPull): another topic's ids are pushed and asked as stock gossipsub's. Nil
	// forwards every topic by its phase, as every driver but TestSmallMessages does.
	PhaseMatch func(topic string) bool
	// pubID is the publisher's peer id, recorded at setup for the first-hop line.
	pubID peer.ID
	// nw is the network, recorded at setup for the reports.
	nw *network.Network
	// Uplinks is each node's uplink in bits per second as MeshLinksLogged built it; geo the cell's
	// latency model, recorded at setup (CellGeoFor).
	Uplinks []int
	geo     diag.CellGeo
	// build makes message m's wire forms (MultiMessage); pub is the current message's
	// publisher.
	build func(t TB, m int) (whole, segs WireArm, unit int)
	pub   int
	// askTracers is each node's ask log under SEGMENT_ASK_TRACE (internal/diag), by node index.
	askTracers map[int]*diag.AskTracer
	// pullTracers is the traced nodes' pull logs under SEGMENT_PULL_TRACE (internal/diag).
	pullTracers map[int]*diag.PullTracer
	// tracers are the cell's, recorded at settle.
	tracers []*trace.RecordingTracer
	// msgNum is the current message's number.
	msgNum int
	// Pair is the cell's Pair state under SEGMENT_PAIR (pair_test.go), nil otherwise; buildJoint
	// codes a Pair as one group (SEGMENT_PAIR=joint).
	Pair       *Pair
	buildJoint func(t TB, m int) (WireArm, int)
	// das is the column proxy under SEGMENT_DAS (internal/cell/das.go), nil otherwise.
	das *DasState
	// payGo is the payload on seacast-go's path under SEGMENT_SEACASTGO_PAYLOAD (internal/arm/seacastgo), nil
	// otherwise.
	payGo *SeacastGoPath
	// Plus is the whole arm's Gossipsub-Plus settings and counters (gossipsub.PlusFromEnv), nil on stock gossipsub
	// and on the phase arm.
	Plus *gossipsub.Plus
}

// StopPullGate is the cell's side of the decline-on-complete gate: the watch goroutine records
// what its node holds and flips done at completion, and a multi-message cell files the groups its
// node completed. In the simulator's Prysm checkout the old pubsub fork's request gate
// (WithRequestGate) read it to decline segment IWANTs, ahead of completion too under h > 0; that gate
// isn't in Wavetank, so declined and capped stay 0 (the stop-pull line still prints them).
type StopPullGate struct {
	Declined atomic.Int64
	Capped   atomic.Int64
	K, H     int
	Inflight map[string]time.Time
	// Past holds the groups of a multi-message cell's earlier messages the node completed; their
	// late announcements are declined as the current group's are once done.
	Past map[string]bool
	mu   sync.Mutex
	Held atomic.Int32
	Done atomic.Bool
}

// NextMessage files the finished message's group, if the node completed it, and opens the gate
// for the next one.
func (g *StopPullGate) NextMessage(group string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.Done.Load() && group != "" {
		if g.Past == nil {
			g.Past = make(map[string]bool)
		}
		g.Past[group] = true
	}
	g.Done.Store(false)
	g.Held.Store(0)
	clear(g.Inflight)
}

// CompleteGroup files one group of a pair cell as past as soon as the node completes it, so its
// late announcements are declined while the other group is still pulled.
func (g *StopPullGate) CompleteGroup(group string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.Past == nil {
		g.Past = make(map[string]bool)
	}
	g.Past[group] = true
}

// Delivered records one more held shard; the id's ask, if any, no longer holds a slot.
func (g *StopPullGate) Delivered(mid string, held int) {
	g.Held.Store(int32(held))
	if g.H == 0 {
		return
	}
	g.mu.Lock()
	delete(g.Inflight, mid)
	g.mu.Unlock()
}

func (v *MeshVariant) Gate(i int) *StopPullGate {
	v.gateMu.Lock()
	defer v.gateMu.Unlock()
	if v.gates == nil {
		v.gates = make(map[int]*StopPullGate)
	}
	g, ok := v.gates[i]
	if !ok {
		g = &StopPullGate{K: v.GroupNeed(), Inflight: make(map[string]time.Time)}
		v.gates[i] = g
	}
	return g
}

func (v *MeshVariant) Name() string { return v.ArmName }

// GroupNeed is one group's completion count: the arm's, or one half's in a pair cell.
func (v *MeshVariant) GroupNeed() int {
	if v.Pair != nil {
		return v.Pair.Need
	}
	return v.Arm.CompleteAt()
}

// Horizonless leaves the horizon's lines out under the column proxy, whose nodes want different sets.
func (v *MeshVariant) Horizonless() bool { return v.das != nil }

// CompletionFaulty is the set of faulty nodes the completion gate reports apart. In the simulator's
// Prysm checkout it was the column proxy's under a DAS fault (SEGMENT_DAS_FAULT), which ran only on
// old SEACAST's machine; Wavetank has no faulty set.
func (v *MeshVariant) CompletionFaulty() map[int]bool { return nil }

// IncompleteNode is CompletionClasser's: in the DAS cell the column proxy's class and missing
// columns of node i (DasState.IncompleteNode), in any other "no class".
func (v *MeshVariant) IncompleteNode(i int) string {
	if v.das == nil {
		return "no class"
	}
	return v.das.IncompleteNode(i)
}

// TakeHorizon reads seacast-go's path at the horizon under SEGMENT_SEACASTGO_PAYLOAD. (The column
// proxy's own horizon was old SEACAST's path's counters; on the whole arm it read nothing.)
func (v *MeshVariant) TakeHorizon(time.Duration) {
	if v.payGo != nil {
		v.payGo.TakeHorizon()
	}
}

// XcMesh is the cross-check dump's graph on seacast-go's Waggle arm: each node's push_out relation; nil otherwise.
func (v *MeshVariant) XcMesh(t TB) [][]int {
	if v.payGo == nil || !v.payGo.Waggle {
		return nil
	}
	return v.payGo.WaggleMesh(t)
}

// HorizonLines is nil: the column proxy's horizon lines were old SEACAST's path's (nil on the whole arm).
func (v *MeshVariant) HorizonLines() []string { return nil }

// WrittenRepair is the rebuilt chunks node i wrote to each peer on seacast-go's path (HorizonRepairer),
// nil off it: the fork counts its own in OutboundStat.
func (v *MeshVariant) WrittenRepair(i int) map[peer.ID][2]int64 {
	if v.payGo == nil {
		return nil
	}
	return v.payGo.RepairTo(i)
}

// XcDasDump hands the cross-check dump the column proxy's state (cell's xcDasDumper, in xcdump.go),
// nil off the proxy.
func (v *MeshVariant) XcDasDump() XcDas {
	if v.das == nil {
		return nil
	}
	return v.das
}

// ShapeEdges adds the column proxy's custodian links to the cell's graph (EdgeShaper).
func (v *MeshVariant) ShapeEdges(edges []network.Edge) []network.Edge {
	if v.das == nil {
		return edges
	}
	return v.das.Shape(edges)
}

func (v *MeshVariant) WireForm() WireForm {
	return WireForm{Msgs: len(v.Arm.Msgs), Need: v.GroupNeed(), Unit: v.Unit, Total: v.Arm.Total, IDBytes: IDWidth(v.Arm.Msgs[0])}
}

// PushDegree is node i's push degree as PubsubOpts gives it to the phase router, the bound the
// cross-check holds each relay's pushes of one frame to (PushDegreeOf); 0 off the phase arm.
func (v *MeshVariant) PushDegree(i int) int {
	if v.ArmName != "phase" {
		return 0
	}
	r := v.PhaseR
	if v.Regime.Active {
		r = v.Regime.Degree(i)
	}
	if v.Fast != nil && (i != 0 || v.FastNode0) && v.Fast[i] {
		r = v.FastR
	}
	return r
}

// PubsubOpts is node i's options. What Wavetank keeps of the simulator's Prysm checkout's: the phase
// arm's gossipsub parameters and seacast-go's payload path on it, the column proxy's tracers and the
// ask and pull tracers. The old pubsub fork's mechanisms are not in Wavetank:
// phase forwarding and its policies, the request gate, the tail hedge, group-completion push, the
// HAVE bitmaps' projection, pair order, origin HAVE, disclosure and dilution, the hose, dispatch
// credits, the link filter, rarest-first pull, the rarity drain, the pull budget and the pull
// observer; so are the source privacy cards' stagger and spy tracer, and old SEACAST's payload and
// column paths. The phase arm stays only as the seacast-go cells' base (gossipsub.PhaseParamsOpts): its cells
// put the payload on seacast-go and carry no other message on gossipsub.
func (v *MeshVariant) PubsubOpts(t TB, i int) []pubsub.Option {
	var opts []pubsub.Option
	if v.ArmName == "phase" {
		r := v.PhaseR
		if v.Regime.Active {
			r = v.Regime.Degree(i)
		}
		if v.Fast != nil && (i != 0 || v.FastNode0) && v.Fast[i] {
			r = v.FastR
		}
		if v.PhaseMatch != nil && v.payGo != nil {
			// Each sets the phase matcher: the small-messages cells' topics, or the topics a SEACAST
			// path leaves to phase forwarding. One or the other.
			t.Fatal("a phase topic matcher (small messages) beside SEGMENT_SEACASTGO_PAYLOAD")
		}
		switch {
		case v.payGo != nil:
			// SEGMENT_SEACASTGO_PAYLOAD: the payload's topic on seacast-go's node through the router hooks
			// (internal/arm/seacastgo); the node's RNode is r as here. The other topics run plain
			// gossipsub (decision 3), where the phase arm's cells publish nothing else: the background
			// traffic and a pair's second payload would be, so they are refused.
			if scenario.Millis("SEGMENT_BG_INTERVAL_MS", 0) > 0 || v.Pair != nil {
				t.Fatal("SEGMENT_ARMS=phase with SEGMENT_SEACASTGO_PAYLOAD runs without background traffic and pairs in Wavetank: " +
					"the old pubsub fork's phase forwarding carried them, and it stays in the simulator's Prysm checkout")
			}
			opts = append(gossipsub.PhaseParamsOpts(t), v.payGo.Opts(i, r, v.Uplinks[i])...)
		case v.PhaseMatch != nil:
			// TestSmallMessages' phase arm, which runs only with every kind on seacast-go (it refuses
			// the rest): the gossipsub parameters alone.
			opts = gossipsub.PhaseParamsOpts(t)
		default:
			t.Fatal("SEGMENT_ARMS=phase runs in Wavetank only as the seacast-go cells' base: with SEGMENT_SEACASTGO_PAYLOAD here, " +
				"or with every kind on seacast-go in TestSmallMessages (the old pubsub fork's phase forwarding stays in the simulator's Prysm checkout)")
		}
	}
	if v.ArmName == "whole" {
		// Gossipsub-Plus: the IWANT discipline, the offer table, the commitment park and paced gossip, each when its
		// knob is set; none on stock gossipsub.
		opts = append(opts, v.Plus.Opts(i)...)
	}
	if v.das != nil {
		opts = append(opts, pubsub.WithRawTracer(v.das.Tracers[i]))
	}
	if scenario.Getenv("SEGMENT_ASK_TRACE") != "" {
		a := diag.NewAskTracer()
		v.gateMu.Lock()
		if v.askTracers == nil {
			v.askTracers = make(map[int]*diag.AskTracer)
		}
		v.askTracers[i] = a
		v.gateMu.Unlock()
		opts = append(opts, pubsub.WithRawTracer(a))
	}
	if diag.PullTraceNodes(t)[i] {
		pt := &diag.PullTracer{}
		v.gateMu.Lock()
		if v.pullTracers == nil {
			v.pullTracers = make(map[int]*diag.PullTracer)
		}
		v.pullTracers[i] = pt
		v.gateMu.Unlock()
		opts = append(opts, pubsub.WithRawTracer(pt))
	}
	return opts
}

func (v *MeshVariant) Setup(t TB, nw *network.Network, p DiffusionParams) DiffusionRun {
	if v.das != nil {
		// The column proxy joins each node to its columns' topics instead of the segment topic.
		v.pubID, v.nw, v.msgNum = nw.Hosts[v.pub].ID(), nw, 1
		v.geo = CellGeoFor(t, nw.Len(), v.OneWay)
		// (SEGMENT_DAS_PAYLOAD, the segment topic beside the columns on the phase path, stays in the
		// simulator's Prysm checkout with the phase arm's DAS cells.)
		v.das.Join(t, nw)
		t.Logf("      %s", v.das.GraphLine())
		for _, pt := range v.pullTracers {
			pt.SetMessage(v.pullArm().Known, v.pullArm().IDs()) // the column proxy's cells return below, before the general setup
		}
		return &MeshRun{v: v, nw: nw, cancelSubs: v.das.Cancel, n: nw.Len()}
	}
	topics, subs, cancelSubs := JoinAndSubscribeAll(t, nw, false)
	v.pubID = nw.Hosts[v.pub].ID()
	v.nw = nw
	v.geo = CellGeoFor(t, nw.Len(), v.OneWay)
	// (The source privacy cards' stem, routes, stagger and publish replay stay in the simulator's Prysm
	// checkout.)
	v.msgNum = 1
	for _, a := range v.askTracers {
		a.SetMessage(v.Arm.Known, v.Arm.IDs())
	}
	for _, pt := range v.pullTracers {
		pt.SetMessage(v.pullArm().Known, v.pullArm().IDs())
	}
	r := &MeshRun{v: v, nw: nw, Topics: topics, Subs: subs, cancelSubs: cancelSubs, n: nw.Len()}
	if v.payGo != nil {
		// SEGMENT_SEACASTGO_PAYLOAD: every node's driver attached, the subscriptions drained; the cell's end stops the
		// nodes' heartbeats before the subscriptions go.
		v.payGo.Setup(t, nw, subs)
		r.cancelSubs = func() { v.payGo.Stop(); cancelSubs() }
	}
	if v.Pair != nil && v.Pair.Mode == "topics" {
		var cancelB func()
		r.topicsB, r.subsB, cancelB = v.Pair.joinB(t, nw)
		r.cancelSubs = func() { cancelB(); cancelSubs() }
	}
	return r
}

// SetFirstPublisher makes pub the first message's publisher (SEGMENT_PUBLISHER=<node>).
func (v *MeshVariant) SetFirstPublisher(pub int) { v.pub = pub }

// NextMessage switches the variant to message m of a multi-message cell, published by node pub:
// the message's own payload, and every per-message instrument and gate started afresh. What the
// network learnt stays: meshes, transport windows, the hose window, scores.
func (v *MeshVariant) NextMessage(t TB, m, pub int) {
	group := ""
	if ids := v.Arm.IDs(); len(ids) > 0 {
		if k, ok := workload.KeyOfID(ids[0]); ok {
			group = string(k.Group[:])
		}
	}
	if v.das != nil {
		b := DasBuild(t, v.das.Cfg, m)
		v.Arm = b.MsgArm(v.das.Cfg)
		v.das.NewMessage(b)
	} else {
		whole, segs, _ := v.build(t, m)
		v.Whole = whole
		v.Arm = whole
		if v.ArmName != "whole" {
			v.Arm = segs
		}
		if v.payGo != nil {
			v.payGo.Note(t, m, v.Arm.CompleteAt(), v.Arm.Total, v.Arm.Msgs)
		}
	}
	if v.Pair != nil {
		v.Pair.set(t, v, v.Arm, m)
	}
	v.pub = pub
	v.pubID = v.nw.Hosts[pub].ID()
	v.gateMu.Lock()
	for _, g := range v.gates {
		g.NextMessage(group)
	}
	v.gateMu.Unlock()
	for _, a := range v.askTracers {
		a.SetMessage(v.Arm.Known, v.Arm.IDs())
	}
	for _, pt := range v.pullTracers {
		pt.SetMessage(v.pullArm().Known, v.pullArm().IDs())
	}
	v.msgNum = m
}

func (v *MeshVariant) OnTimeout(TB, int, int) {
	// No A-specific diagnostics; the driver reports and fails censored cells itself.
}

func (v *MeshVariant) Report(t TB, s DiffusionStats) {
	if v.Pair != nil {
		t.Logf("        %s", v.Pair.Line(s.StartAt, s.Pub, s.N))
	}
	if v.Plus != nil && v.nw != nil {
		for _, l := range v.Plus.Lines(v.nw.Pubsubs, nil, nil) {
			t.Logf("        %s", l)
		}
	}
	if v.das != nil && s.Tracers != nil {
		for _, l := range v.das.Line(s, v.nw, UploadStatsOf) {
			t.Logf("        %s", l)
		}
	}
	if v.payGo != nil {
		for _, l := range v.payGo.Lines(t, s.Msg) {
			t.Logf("        %s", l)
		}
	}
	if len(v.pullTracers) > 0 && v.nw != nil {
		hosts := make([]peer.ID, len(v.nw.Hosts))
		for i, h := range v.nw.Hosts {
			hosts[i] = h.ID()
		}
		for _, l := range diag.PullTraceReport(t, v.pullTracers, hosts, s.StartAt, v.pullArm().CompleteAt()) {
			t.Logf("        %s", l)
		}
	}
	if out := diag.DiffusionOut(); DiffusionCurves() && out != "" && len(v.Arm.Msgs) > 0 {
		ids := v.Arm.IDs()
		if s.Msg > 1 {
			out = fmt.Sprintf("%s.m%d", out, s.Msg)
		}
		mx := diag.DiffusionMatrix{Arm: v.ArmName, N: s.N, Segments: len(v.Arm.Msgs), Need: v.Arm.CompleteAt(), Publisher: s.Pub}
		for _, tr := range s.Tracers {
			got, heard := diag.SegmentDiffusion(tr, v.Arm.Known, v.Arm.Msgs, ids, s.StartAt)
			mx.FirstGot = append(mx.FirstGot, got)
			mx.Heard = append(mx.Heard, heard)
		}
		if err := diag.WriteDiffusionMatrix(out, mx); err != nil {
			t.Fatalf("writing the diffusion matrix: %v", err)
		}
		t.Logf("      per-segment curves: %d nodes x %d segments -> %s", len(mx.FirstGot), mx.Segments, out)
	}
	t.Logf("      %s", report.SetupTimelineLine(s.TPeer, s.TMesh, s.TPre))
	floor := time.Duration(float64(8*v.Whole.Total*8) / float64(v.Rate) * float64(time.Second))
	t.Logf("%s", report.PhaseLine(report.Phase{RateMbps: v.Rate / simlibp2p.OneMbps, OneWay: v.OneWay, N: s.N,
		Arm: v.ArmName, Completed: s.Completed, Virtual: s.Virt, Floor: floor,
		Completion: report.CompletionStats(s.CompTimes, s.N-1, s.Deadline), Dups: s.Dups, IDontWantSent: s.IDontWantSent,
		PublisherTx: s.PublisherTx, RxPerNode: s.RxBytes / s.N, CtrlPerNode: s.CtrlRx / s.N, Wall: s.Wall,
		Drops: s.Drops, Degree: ConnectivityDegree(t, s.N), Mesh: s.MeshSummary}))
	// The publisher's control ledger decomposes its upload: an IWANT received is a copy served
	// on top of the D mesh pushes. One id per IWANT entry on the whole-message arm, so entries
	// read directly as copies there.
	c := s.PubControl
	t.Logf("        %s", report.PubControlLine(report.PubControl{IHaveSent: c.IhaveSent, IWantRecv: c.IwantRecv,
		IWantIDsRecv: c.IwantIdsRecv, IDontWantRecv: c.IdontwantRecv}))
	if v.StopPull {
		v.gateMu.Lock()
		var declined, capped int64
		var flipped int
		for _, g := range v.gates {
			declined += g.Declined.Load()
			capped += g.Capped.Load()
			if g.Done.Load() {
				flipped++
			}
		}
		v.gateMu.Unlock()
		// h is 0 on Wavetank: only the old pubsub fork's request gate took the predictive cap
		// (SEGMENT_STOP_PULL_H); a later cleanup removes it. Nothing is declined or capped either, the
		// gate no longer being installed in any router.
		t.Logf("        stop-pull: %d IWANTs declined after completion, %d capped ahead of it (h=%d), %d nodes flipped", declined, capped, 0, flipped)
	}
	if v.pubID != "" {
		t.Logf("        %s", FirstHopLine(v.Arm, s, v.pubID, "publisher"))
	}
	if len(v.askTracers) > 0 && s.Tracers != nil {
		ats := make([]*diag.AskTracer, s.N)
		for i, a := range v.askTracers {
			ats[i] = a
		}
		idx := make(map[peer.ID]int, s.N)
		var relays []int
		for i, h := range v.nw.Hosts {
			idx[h.ID()] = i
			if i != s.Pub {
				relays = append(relays, i)
			}
		}
		t.Logf("        %s", diag.AskLine("publisher", []int{s.Pub}, ats, s.Tracers, idx, s.CompAt, s.StartAt))
		t.Logf("        %s", diag.AskLine("relays", relays, ats, s.Tracers, idx, s.CompAt, s.StartAt))
	}
	for _, l := range UploadLines(t, HorizonReadsOf(v.nw), v.pub) {
		t.Logf("        %s", l)
	}
	if l := PushShareLine(t, HorizonReadsOf(v.nw), v.pub); l != "" {
		t.Logf("        %s", l)
	}
	if s.Tracers != nil {
		// Frames pushed or answered back to the source; zero when relays skip it as the author.
		f, b := s.Tracers[s.Pub].RecvFrames()
		t.Logf("        publisher rx: frames %d bytes %d", f, b)
	}
	if scenario.Getenv("SEGMENT_PER_SEGMENT_STATS") != "" && len(v.Arm.Known) > 1 && s.Tracers != nil {
		last, got := PerSegmentSpread(v.Arm, s)
		sorted := append([]time.Duration(nil), last...)
		sort.Slice(sorted, func(a, b int) bool { return sorted[a] < sorted[b] })
		short := 0
		for _, g := range got {
			if g < s.N-1 {
				short++
			}
		}
		t.Logf("        per-segment last arrival: min %v med %v p90 %v max %v over %d segments; %d segments not received by every node",
			sorted[0].Round(time.Millisecond), sorted[len(sorted)/2].Round(time.Millisecond),
			sorted[len(sorted)*9/10].Round(time.Millisecond), sorted[len(sorted)-1].Round(time.Millisecond),
			len(sorted), short)
	}
}

// PerSegmentSpread computes, per known message, when the last node to receive it did so and how
// many nodes received it at all — the per-segment diffusion profile that per-node completion
// (a max over segments) cannot show. Under stop-pull or coding not every node receives every
// segment, so the receive count travels with the time.
func PerSegmentSpread(arm WireArm, s DiffusionStats) ([]time.Duration, []int) {
	last := make([]time.Duration, len(arm.Msgs))
	got := make([]int, len(arm.Msgs))
	for i, tr := range s.Tracers {
		if i == s.Pub {
			continue // the publisher holds everything by construction
		}
		tr.Mu.Lock()
		seen := make(map[trace.Digest]bool, len(arm.Msgs))
		for _, e := range tr.Recvs {
			idx, ok := arm.Known[e.What]
			if !ok || seen[e.What] {
				continue
			}
			seen[e.What] = true
			got[idx]++
			if d := e.At.Sub(s.StartAt); d > last[idx] {
				last[idx] = d
			}
		}
		tr.Mu.Unlock()
	}
	return last, got
}

// FirstHopLine counts the nodes other than the publisher that received at least one of the arm's
// frames straight from pub, first copies and duplicates alike, and how many frames each took from
// it; name is pub's role in the line.
func FirstHopLine(arm WireArm, s DiffusionStats, pub peer.ID, name string) string {
	var per []int
	for i, tr := range s.Tracers {
		if i == s.Pub {
			continue
		}
		tr.Mu.Lock()
		c := 0
		for _, evs := range [][]trace.RecvEvent{tr.Recvs, tr.Dups} {
			for _, e := range evs {
				if _, ok := arm.Known[e.What]; ok && e.From == pub {
					c++
				}
			}
		}
		tr.Mu.Unlock()
		if c > 0 {
			per = append(per, c)
		}
	}
	if len(per) == 0 {
		return "first-hop: 0 nodes received frames from the " + name
	}
	sort.Ints(per)
	sum := 0
	for _, c := range per {
		sum += c
	}
	return fmt.Sprintf("first-hop: %d nodes received %d frames from the %s; per node min %d med %d max %d",
		len(per), sum, name, per[0], per[len(per)/2], per[len(per)-1])
}
