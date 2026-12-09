// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package harness

// The payload cell: what happens on a realistic mesh, and how large a network can this harness drive?
//
// Every other timing arm uses a line, which isolates one mechanism at the cost of a degree far
// below Dlo, so gossipsub never forms a real mesh. This drives a random 8-regular graph -- degree
// equal to Prysm's D -- with a real 1 MiB mainnet-like payload, and measures the time for *every*
// node to hold a complete envelope.
//
// It also answers the harness question directly: 150 nodes completes, at about 15 s of wall clock
// per cell, so nothing here is near a ceiling. The earlier TestTopologyScaleCost figure of 30
// nodes for 2677 goroutines was not evidence for this -- it pushed a five-byte message, so it
// showed the topology comes up rather than that a payload can be driven through it.
//
// Caveat: one seed. The plan calls for several, and the N=20 point below sits off the trend,
// which is the sort of thing a single seed cannot distinguish from noise.
//
// The shared cell driver is cell.RunDiffusion; this file supplies only the strategy of the
// segment study's variant A (segments on one shared topic): one topic, whole/segmented/coded
// arms with optional phase forwarding, plus this variant's own co-resident background traffic,
// D-copy floor, and publisher control ledger.

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/report"
	"github.com/cskiraly/wavetank-simulator/internal/require"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
)

func TestQ6RealisticMesh(t *testing.T) {
	// Small sizes run by default; the large ones cost too much for the package's Bazel budget.
	sizes := []int{30}
	rates := []int{defaultRate}
	if scenario.Getenv("SEGMENT_SLOW_TESTS") != "" {
		// n=500 is the working size: the ratio is established there, a two-arm cell costs about
		// three minutes, and peak RSS stays near 3.5 GiB. n=1000 runs and confirms (4.09x) but
		// costs 26 minutes for the pair and pushes a 16 GiB machine into GC thrash, where the
		// wall-clock scaling exponent jumps from ~1.7 to ~3.4. Diameter grows as log_8(N), so
		// doubling past 500 adds a third of a hop and reveals nothing new.
		sizes = []int{30, 500}
		// Sweep around the default so the publisher's D-copy floor can be separated from the
		// mechanism: at 20 Mbps that floor alone is 2.39 s, which is the entire segmented
		// completion time.
		rates = []int{20 * simlibp2p.OneMbps, defaultRate, 500 * simlibp2p.OneMbps}
	}
	latencies := []time.Duration{defaultLatency}
	if scenario.Getenv("SEGMENT_LATENCY_SWEEP") != "" {
		latencies = []time.Duration{5 * time.Millisecond, defaultLatency}
	}
	if v := scenario.Getenv("SEGMENT_MESH_SIZES"); v != "" {
		sizes = nil
		for _, f := range strings.Split(v, ",") {
			k, err := strconv.Atoi(strings.TrimSpace(f))
			if err != nil {
				t.Fatalf("bad SEGMENT_MESH_SIZES %q: %v", v, err)
			}
			sizes = append(sizes, k)
		}
	}
	if v := scenario.Getenv("SEGMENT_MESH_MBPS"); v != "" {
		rates = nil
		for _, f := range strings.Split(v, ",") {
			k, err := strconv.Atoi(strings.TrimSpace(f))
			if err != nil {
				t.Fatalf("bad SEGMENT_MESH_MBPS %q: %v", v, err)
			}
			rates = append(rates, k*simlibp2p.OneMbps)
		}
	}
	// Asymmetric, upload-bound base: a single run labelled by its uplink (see meshLinks).
	if cell.EnvMbps("SEGMENT_UP_MBPS", 0) > 0 || cell.EnvMbps("SEGMENT_DOWN_MBPS", 0) > 0 {
		rates = []int{cell.EnvMbps("SEGMENT_UP_MBPS", defaultRate)}
	}
	qc := q6CellFromEnv(t)
	// The memory savers and the sampler (memprof_test.go) stay off unless SEGMENT_INTERN,
	// SEGMENT_STREAMED_READ, SEGMENT_CHUNKED_WRITE, SEGMENT_INTERN_EARLY or SEGMENT_MEMPROF is set.
	// The sampler starts outside every bubble, before the first one.
	startMemProf(t)
	memKnobs(t)

	run := 0
	for _, oneWay := range latencies {
		for _, rate := range rates {
			for _, n := range sizes {
				for _, armName := range qc.arms {
					run++
					memPhase(fmt.Sprintf("run%d", run))
					cell.RunDiffusion(t, synctestBubble(t), harnessParams(cell.DiffusionParams{
						N:        n,
						Rate:     rate,
						Latency:  oneWay,
						Deadline: cell.FailureDeadline(t),
						Seed:     cell.MeshGraphSeed(t),
					}), qc.variant(t, armName, rate, oneWay, n))
					// memCheck's lines say "slot"; here each is one run of this loop, in order.
					memCheck(t, run)
				}
			}
		}
	}
}

// q6Variant is variant A (segments on one shared topic): the whole payload, or K segments, or
// K+parity coded segments, all on one gossip topic, optionally over the forked
// phase-forwarding router.
type q6Variant struct {
	// Fields are ordered widest-first: nogo's maligned check rejects the natural grouping.
	unit    int // the segment size the arm was cut at; 0 for the whole message
	armName string
	arm     wireArm
	// warm is an unrelated payload of the same shape, diffused before the measured one so
	// every QUIC connection that will carry the payload has already left slow start. Zero
	// value disables it: the study's figures are all cold-transport runs.
	warm   wireArm
	whole  wireArm
	phaseR int
	// wholePhaseR >= 0 puts the whole arm on phase forwarding at that push degree
	// (SEGMENT_WHOLE_PHASE_R); -1 keeps stock eager push.
	wholePhaseR int
	// regime, when active, picks each node's push degree and whether it runs the request
	// discipline and the tail hedge from R on its own uplink (the oracle rule).
	regime cell.RegimeRule
	// fast marks the relays whose own uplink reaches SEGMENT_A_PHASE_R_FAST_MBPS; they push at
	// fastR instead of phaseR (the uplink-class push degree). Nil when unset.
	fast   []bool
	fastR  int
	rate   int
	oneWay time.Duration
	// stopPull keeps a per-node stopPullGate, which the watch goroutine flips when the node
	// completes; gates are created lazily, as PubsubOpts used to be the first place the node index
	// appeared. (The old pubsub fork's request gate that read them isn't in Wavetank.)
	gates  map[int]*stopPullGate
	gateMu sync.Mutex

	// fastNode0 makes node 0 a fast relay like any other node of its uplink: in a cell whose
	// publishers are spread (TestSmallMessages) node 0 is not the source.
	fastNode0 bool
	stopPull  bool
	// phaseMatch, when set, is the phase arm's topic matcher, and the per-message pull rules go with
	// it (WithPhaseScopedPull): another topic's ids are pushed and asked as stock gossipsub's. Nil
	// forwards every topic by its phase, as every driver but TestSmallMessages does.
	phaseMatch func(topic string) bool
	// pubID is the publisher's peer id, recorded at setup for the first-hop line.
	pubID peer.ID
	// nw is the network, recorded at setup for the reports.
	nw *simNetwork
	// uplinks is each node's uplink in bits per second as meshLinks built it; geo the cell's
	// latency model, recorded at setup (topodump_test.go).
	uplinks []int
	geo     cellGeo
	// build makes message m's wire forms (cell.MultiMessage); pub is the current message's
	// publisher.
	build func(t *testing.T, m int) (whole, segs wireArm, unit int)
	pub   int
	// askTracers is each node's ask log under SEGMENT_ASK_TRACE (asktrace_test.go), by node index.
	askTracers map[int]*askTracer
	// pullTracers is the traced nodes' pull logs under SEGMENT_PULL_TRACE (asktrace_test.go).
	pullTracers map[int]*pullTracer
	// tracers are the cell's, recorded at settle.
	tracers []*recordingTracer
	// msgNum is the current message's number.
	msgNum int
	// pair is the cell's pair state under SEGMENT_PAIR (pair_test.go), nil otherwise; buildJoint
	// codes a pair as one group (SEGMENT_PAIR=joint).
	pair       *pairState
	buildJoint func(t *testing.T, m int) (wireArm, int)
	// das is the column proxy under SEGMENT_DAS (das_test.go), nil otherwise.
	das *dasState
	// payGo is the payload on seacast-go's path under SEGMENT_SEACASTGO_PAYLOAD (internal/arm/seacastgo), nil otherwise.
	payGo *seacastGoPath
}

// stopPullGate is the harness's side of the decline-on-complete gate: the watch goroutine records
// what its node holds and flips done at completion, and a multi-message cell files the groups its
// node completed. In the simulator's Prysm checkout the old pubsub fork's request gate
// (WithRequestGate) read it to decline segment IWANTs, ahead of completion too under h > 0; that gate
// isn't in Wavetank, so declined and capped stay 0 (the stop-pull line still prints them).
type stopPullGate struct {
	declined atomic.Int64
	capped   atomic.Int64
	k, h     int
	inflight map[string]time.Time
	// past holds the groups of a multi-message cell's earlier messages the node completed; their
	// late announcements are declined as the current group's are once done.
	past map[string]bool
	mu   sync.Mutex
	held atomic.Int32
	done atomic.Bool
}

// nextMessage files the finished message's group, if the node completed it, and opens the gate
// for the next one.
func (g *stopPullGate) nextMessage(group string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.done.Load() && group != "" {
		if g.past == nil {
			g.past = make(map[string]bool)
		}
		g.past[group] = true
	}
	g.done.Store(false)
	g.held.Store(0)
	clear(g.inflight)
}

// completeGroup files one group of a pair cell as past as soon as the node completes it, so its
// late announcements are declined while the other group is still pulled.
func (g *stopPullGate) completeGroup(group string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.past == nil {
		g.past = make(map[string]bool)
	}
	g.past[group] = true
}

// delivered records one more held shard; the id's ask, if any, no longer holds a slot.
func (g *stopPullGate) delivered(mid string, held int) {
	g.held.Store(int32(held))
	if g.h == 0 {
		return
	}
	g.mu.Lock()
	delete(g.inflight, mid)
	g.mu.Unlock()
}

func (v *q6Variant) gate(i int) *stopPullGate {
	v.gateMu.Lock()
	defer v.gateMu.Unlock()
	if v.gates == nil {
		v.gates = make(map[int]*stopPullGate)
	}
	g, ok := v.gates[i]
	if !ok {
		g = &stopPullGate{k: v.groupNeed(), inflight: make(map[string]time.Time)}
		v.gates[i] = g
	}
	return g
}

func (v *q6Variant) Name() string { return v.armName }

// groupNeed is one group's completion count: the arm's, or one half's in a pair cell.
func (v *q6Variant) groupNeed() int {
	if v.pair != nil {
		return v.pair.need
	}
	return v.arm.completeAt()
}

// Horizonless leaves the horizon's lines out under the column proxy, whose nodes want different sets.
func (v *q6Variant) Horizonless() bool { return v.das != nil }

// CompletionFaulty is the set of faulty nodes the completion gate reports apart. In the simulator's
// Prysm checkout it was the column proxy's under a DAS fault (SEGMENT_DAS_FAULT), which ran only on
// old SEACAST's machine; Wavetank has no faulty set.
func (v *q6Variant) CompletionFaulty() map[int]bool { return nil }

// IncompleteNode names a node's class (honest or faulty; supernode, row reconstructor, sampler or
// ordinary) and the custody columns it has not completed, for the completion gate's line.
func (v *q6Variant) IncompleteNode(i int) string {
	d := v.das
	if d == nil {
		return "no class"
	}
	// (The faulty, sampler, reconstructor and row-subnet classes were old SEACAST's and its rows'.)
	class := "honest"
	if d.super[i] {
		class += " supernode"
	} else {
		class += " ordinary"
	}
	var short []string
	d.mu.Lock()
	for _, c := range d.custody[i] {
		if _, ok := d.colAt[i][c]; !ok {
			short = append(short, strconv.Itoa(c))
		}
	}
	d.mu.Unlock()
	if len(short) == 0 {
		// Complete in the store but not signalled (the gate's smoke): its custody, for the trace.
		var cs []string
		for _, c := range d.custody[i] {
			cs = append(cs, strconv.Itoa(c))
		}
		return fmt.Sprintf("%s; custody complete, not signalled: %s", class, strings.Join(cs, ","))
	}
	return fmt.Sprintf("%s; custody columns not complete: %s of %d", class, strings.Join(short, ","), len(d.custody[i]))
}

// TakeHorizon reads seacast-go's path at the horizon under SEGMENT_SEACASTGO_PAYLOAD. (The column
// proxy's own horizon was old SEACAST's path's counters; on the whole arm it read nothing.)
func (v *q6Variant) TakeHorizon(time.Duration) {
	if v.payGo != nil {
		v.payGo.TakeHorizon()
	}
}

// xcMesh is the cross-check dump's graph on seacast-go's Waggle arm: each node's push_out relation; nil otherwise.
func (v *q6Variant) xcMesh(t *testing.T) [][]int {
	if v.payGo == nil || !v.payGo.Waggle {
		return nil
	}
	return v.payGo.WaggleMesh(t)
}

// HorizonLines is nil: the column proxy's horizon lines were old SEACAST's path's (nil on the whole arm).
func (v *q6Variant) HorizonLines() []string { return nil }

// WrittenRepair is the rebuilt chunks node i wrote to each peer on seacast-go's path (cell.HorizonRepairer),
// nil off it: the fork counts its own in OutboundStat.
func (v *q6Variant) WrittenRepair(i int) map[peer.ID][2]int64 {
	if v.payGo == nil {
		return nil
	}
	return v.payGo.RepairTo(i)
}

// xcDasDump hands the cross-check dump the column proxy's state (xcheck_test.go's xcDasDumper),
// nil off the proxy.
func (v *q6Variant) xcDasDump() *dasState { return v.das }

// ShapeEdges adds the column proxy's custodian links to the cell's graph (cell.EdgeShaper).
func (v *q6Variant) ShapeEdges(edges []edge) []edge {
	if v.das == nil {
		return edges
	}
	return v.das.shape(edges)
}

func (v *q6Variant) WireForm() cell.WireForm {
	return cell.WireForm{Msgs: len(v.arm.msgs), Need: v.groupNeed(), Unit: v.unit, Total: v.arm.total, IDBytes: cell.IDWidth(v.arm.msgs[0])}
}

// pushDegree is node i's push degree as PubsubOpts gives it to the phase router, the bound the
// cross-check holds each relay's pushes of one frame to (xcheck_test.go); 0 off the phase arm.
func (v *q6Variant) pushDegree(i int) int {
	if v.armName != "phase" {
		return 0
	}
	r := v.phaseR
	if v.regime.Active {
		r = v.regime.Degree(i)
	}
	if v.fast != nil && (i != 0 || v.fastNode0) && v.fast[i] {
		r = v.fastR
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
func (v *q6Variant) PubsubOpts(tb cell.TB, i int) []pubsub.Option {
	t := testT(tb)
	var opts []pubsub.Option
	if v.armName == "phase" {
		r := v.phaseR
		if v.regime.Active {
			r = v.regime.Degree(i)
		}
		if v.fast != nil && (i != 0 || v.fastNode0) && v.fast[i] {
			r = v.fastR
		}
		if v.phaseMatch != nil && v.payGo != nil {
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
			if scenario.Millis("SEGMENT_BG_INTERVAL_MS", 0) > 0 || v.pair != nil {
				t.Fatal("SEGMENT_ARMS=phase with SEGMENT_SEACASTGO_PAYLOAD runs without background traffic and pairs in Wavetank: " +
					"the old pubsub fork's phase forwarding carried them, and it stays in the simulator's Prysm checkout")
			}
			opts = append(gossipsub.PhaseParamsOpts(t), v.payGo.Opts(i, r, v.uplinks[i])...)
		case v.phaseMatch != nil:
			// TestSmallMessages' phase arm, which runs only with every kind on seacast-go (it refuses
			// the rest): the gossipsub parameters alone.
			opts = gossipsub.PhaseParamsOpts(t)
		default:
			t.Fatal("SEGMENT_ARMS=phase runs in Wavetank only as the seacast-go cells' base: with SEGMENT_SEACASTGO_PAYLOAD here, " +
				"or with every kind on seacast-go in TestSmallMessages (the old pubsub fork's phase forwarding stays in the simulator's Prysm checkout)")
		}
	}
	if v.das != nil {
		opts = append(opts, pubsub.WithRawTracer(v.das.tracers[i]))
	}
	if scenario.Getenv("SEGMENT_ASK_TRACE") != "" {
		a := newAskTracer()
		v.gateMu.Lock()
		if v.askTracers == nil {
			v.askTracers = make(map[int]*askTracer)
		}
		v.askTracers[i] = a
		v.gateMu.Unlock()
		opts = append(opts, pubsub.WithRawTracer(a))
	}
	if pullTraceNodes(t)[i] {
		pt := &pullTracer{}
		v.gateMu.Lock()
		if v.pullTracers == nil {
			v.pullTracers = make(map[int]*pullTracer)
		}
		v.pullTracers[i] = pt
		v.gateMu.Unlock()
		opts = append(opts, pubsub.WithRawTracer(pt))
	}
	return opts
}

func (v *q6Variant) Setup(tb cell.TB, nw *simNetwork, p cell.DiffusionParams) cell.DiffusionRun {
	t := testT(tb)
	if v.das != nil {
		// The column proxy joins each node to its columns' topics instead of the segment topic.
		v.pubID, v.nw, v.msgNum = nw.Hosts[v.pub].ID(), nw, 1
		v.geo = cellGeoFor(t, nw.Len(), v.oneWay)
		// (SEGMENT_DAS_PAYLOAD, the segment topic beside the columns on the phase path, stays in the
		// simulator's Prysm checkout with the phase arm's DAS cells.)
		v.das.join(t, nw, v)
		t.Logf("      %s", v.das.graphLine())
		for _, pt := range v.pullTracers {
			pt.setMessage(v.pullArm()) // the column proxy's cells return below, before the general setup
		}
		return &q6Run{v: v, nw: nw, cancelSubs: v.das.cancel, n: nw.Len()}
	}
	topics, subs, cancelSubs := joinAndSubscribeAll(t, nw, false)
	v.pubID = nw.Hosts[v.pub].ID()
	v.nw = nw
	v.geo = cellGeoFor(t, nw.Len(), v.oneWay)
	// (The source privacy cards' stem, routes, stagger and publish replay stay in the simulator's Prysm
	// checkout.)
	v.msgNum = 1
	for _, a := range v.askTracers {
		a.setMessage(v.arm)
	}
	for _, pt := range v.pullTracers {
		pt.setMessage(v.pullArm())
	}
	r := &q6Run{v: v, nw: nw, topics: topics, subs: subs, cancelSubs: cancelSubs, n: nw.Len()}
	if v.payGo != nil {
		// SEGMENT_SEACASTGO_PAYLOAD: every node's driver attached, the subscriptions drained; the cell's end stops the
		// nodes' heartbeats before the subscriptions go.
		v.payGo.Setup(t, nw, subs)
		r.cancelSubs = func() { v.payGo.Stop(); cancelSubs() }
	}
	if v.pair != nil && v.pair.mode == "topics" {
		var cancelB func()
		r.topicsB, r.subsB, cancelB = v.pair.joinB(t, nw)
		r.cancelSubs = func() { cancelB(); cancelSubs() }
	}
	return r
}

// SetFirstPublisher makes pub the first message's publisher (SEGMENT_PUBLISHER=<node>).
func (v *q6Variant) SetFirstPublisher(pub int) { v.pub = pub }

// NextMessage switches the variant to message m of a multi-message cell, published by node pub:
// the message's own payload, and every per-message instrument and gate started afresh. What the
// network learnt stays: meshes, transport windows, the hose window, scores.
func (v *q6Variant) NextMessage(tb cell.TB, m, pub int) {
	t := testT(tb)
	group := ""
	if ids := segmentIDs(v.arm); len(ids) > 0 {
		if k, ok := workload.KeyOfID(ids[0]); ok {
			group = string(k.Group[:])
		}
	}
	if v.das != nil {
		b := dasBuild(t, v.das.cfg, m)
		v.arm = b.msgArm(v.das.cfg)
		v.das.newMessage(b)
	} else {
		whole, segs, _ := v.build(t, m)
		v.whole = whole
		v.arm = whole
		if v.armName != "whole" {
			v.arm = segs
		}
		if v.payGo != nil {
			v.payGo.Note(t, m, v.arm.completeAt(), v.arm.total, v.arm.msgs)
		}
	}
	if v.pair != nil {
		v.pair.set(t, v, v.arm, m)
	}
	v.pub = pub
	v.pubID = v.nw.Hosts[pub].ID()
	v.gateMu.Lock()
	for _, g := range v.gates {
		g.nextMessage(group)
	}
	v.gateMu.Unlock()
	for _, a := range v.askTracers {
		a.setMessage(v.arm)
	}
	for _, pt := range v.pullTracers {
		pt.setMessage(v.pullArm())
	}
	v.msgNum = m
}

func (v *q6Variant) OnTimeout(cell.TB, int, int) {
	// No A-specific diagnostics; the driver reports and fails censored cells itself.
}

func (v *q6Variant) Report(tb cell.TB, s cell.DiffusionStats) {
	t := testT(tb)
	if v.pair != nil {
		t.Logf("        %s", v.pair.line(s.StartAt, s.Pub, s.N))
	}
	if v.das != nil && s.Tracers != nil {
		for _, l := range v.das.line(s, v.nw) {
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
		for _, l := range pullTraceReport(t, v.pullTracers, hosts, s.StartAt, v.pullArm().completeAt()) {
			t.Logf("        %s", l)
		}
	}
	if out := diffusionOut(); cell.DiffusionCurves() && out != "" && len(v.arm.msgs) > 0 {
		ids := segmentIDs(v.arm)
		if s.Msg > 1 {
			out = fmt.Sprintf("%s.m%d", out, s.Msg)
		}
		mx := diffusionMatrix{Arm: v.armName, N: s.N, Segments: len(v.arm.msgs), Need: v.arm.completeAt(), Publisher: s.Pub}
		for _, tr := range s.Tracers {
			got, heard := segmentDiffusion(tr, v.arm, ids, s.StartAt)
			mx.FirstGot = append(mx.FirstGot, got)
			mx.Heard = append(mx.Heard, heard)
		}
		if err := writeDiffusionMatrix(out, mx); err != nil {
			t.Fatalf("writing the diffusion matrix: %v", err)
		}
		t.Logf("      per-segment curves: %d nodes x %d segments -> %s", len(mx.FirstGot), mx.Segments, out)
	}
	t.Logf("      %s", report.SetupTimelineLine(s.TPeer, s.TMesh, s.TPre))
	floor := time.Duration(float64(8*v.whole.total*8) / float64(v.rate) * float64(time.Second))
	t.Logf("%s", report.PhaseLine(report.Phase{RateMbps: v.rate / simlibp2p.OneMbps, OneWay: v.oneWay, N: s.N,
		Arm: v.armName, Completed: s.Completed, Virtual: s.Virt, Floor: floor,
		Completion: completionStats(s.CompTimes, s.N-1, s.Deadline), Dups: s.Dups, IDontWantSent: s.IDontWantSent,
		PublisherTx: s.PublisherTx, RxPerNode: s.RxBytes / s.N, CtrlPerNode: s.CtrlRx / s.N, Wall: s.Wall,
		Drops: s.Drops, Degree: cell.ConnectivityDegree(t, s.N), Mesh: s.MeshSummary}))
	// The publisher's control ledger decomposes its upload: an IWANT received is a copy served
	// on top of the D mesh pushes. One id per IWANT entry on the whole-message arm, so entries
	// read directly as copies there.
	c := s.PubControl
	t.Logf("        %s", report.PubControlLine(report.PubControl{IHaveSent: c.IhaveSent, IWantRecv: c.IwantRecv,
		IWantIDsRecv: c.IwantIdsRecv, IDontWantRecv: c.IdontwantRecv}))
	if v.stopPull {
		v.gateMu.Lock()
		var declined, capped int64
		var flipped int
		for _, g := range v.gates {
			declined += g.declined.Load()
			capped += g.capped.Load()
			if g.done.Load() {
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
		t.Logf("        %s", firstHopLine(v.arm, s, v.pubID, "publisher"))
	}
	if len(v.askTracers) > 0 && s.Tracers != nil {
		ats := make([]*askTracer, s.N)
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
		t.Logf("        %s", askLine("publisher", []int{s.Pub}, ats, s.Tracers, idx, s.CompAt, s.StartAt))
		t.Logf("        %s", askLine("relays", relays, ats, s.Tracers, idx, s.CompAt, s.StartAt))
	}
	for _, l := range cell.UploadLines(t, horizonReadsOf(v.nw), v.pub) {
		t.Logf("        %s", l)
	}
	if l := cell.PushShareLine(t, horizonReadsOf(v.nw), v.pub); l != "" {
		t.Logf("        %s", l)
	}
	if s.Tracers != nil {
		// Frames pushed or answered back to the source; zero when relays skip it as the author.
		f, b := s.Tracers[s.Pub].RecvFrames()
		t.Logf("        publisher rx: frames %d bytes %d", f, b)
	}
	if scenario.Getenv("SEGMENT_PER_SEGMENT_STATS") != "" && len(v.arm.known) > 1 && s.Tracers != nil {
		last, got := perSegmentSpread(v.arm, s)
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

// perSegmentSpread computes, per known message, when the last node to receive it did so and how
// many nodes received it at all — the per-segment diffusion profile that per-node completion
// (a max over segments) cannot show. Under stop-pull or coding not every node receives every
// segment, so the receive count travels with the time.
func perSegmentSpread(arm wireArm, s cell.DiffusionStats) ([]time.Duration, []int) {
	last := make([]time.Duration, len(arm.msgs))
	got := make([]int, len(arm.msgs))
	for i, tr := range s.Tracers {
		if i == s.Pub {
			continue // the publisher holds everything by construction
		}
		tr.Mu.Lock()
		seen := make(map[digest]bool, len(arm.msgs))
		for _, e := range tr.Recvs {
			idx, ok := arm.known[e.What]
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

// firstHopLine counts the nodes other than the publisher that received at least one of the arm's
// frames straight from pub, first copies and duplicates alike, and how many frames each took from
// it; name is pub's role in the line.
func firstHopLine(arm wireArm, s cell.DiffusionStats, pub peer.ID, name string) string {
	var per []int
	for i, tr := range s.Tracers {
		if i == s.Pub {
			continue
		}
		tr.Mu.Lock()
		c := 0
		for _, evs := range [][]recvEvent{tr.Recvs, tr.Dups} {
			for _, e := range evs {
				if _, ok := arm.known[e.What]; ok && e.From == pub {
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

// q6Run is variant A's live cell state.
type q6Run struct {
	v          *q6Variant
	nw         *simNetwork
	topics     []*pubsub.Topic
	subs       []*pubsub.Subscription
	cancelSubs func()
	n          int
	// topicsB and subsB are the second topic of a SEGMENT_PAIR=topics cell.
	topicsB []*pubsub.Topic
	subsB   []*pubsub.Subscription
}

func (r *q6Run) Settle(tb cell.TB, tracers []*recordingTracer) string {
	t := testT(tb)
	// Assert the mesh rather than trusting the sleep inside the join, and record the sizes: they
	// are the evidence that connectivity degree and mesh degree now differ, which is what makes
	// non-mesh peers exist.
	if r.v.das != nil {
		r.v.tracers = tracers
		return r.v.das.settle(t, tracers)
	}
	if r.subsB != nil {
		return summariseMesh(awaitMeshMany(t, tracers, 2, false))
	}
	// On the run's network, so that a partitioned cell's partitions check the mesh together.
	sum := summariseMesh(awaitMeshOn(t, r.nw, tracers, false))
	r.v.tracers = tracers
	if r.v.payGo != nil && r.v.payGo.Waggle {
		// SEGMENT_SEACASTGO_WAGGLE: the binding's observers feed the tracers from here on.
		r.v.payGo.SettleWaggle(tracers)
	}
	if out := topoDumpOut(); out != "" {
		line, err := writeTopoDump(out, r.nw, r.v.uplinks, r.v.geo)
		if err != nil {
			t.Fatalf("writing the topology dump: %v", err)
		}
		t.Logf("      %s", line)
	}
	if out := cell.MeshDumpOut(); out != "" {
		lines, err := writeMeshDump(out, r.nw, tracers, r.v.geo)
		if err != nil {
			t.Fatalf("writing the mesh dump: %v", err)
		}
		for _, line := range lines {
			t.Logf("      %s", line)
		}
	}
	return sum
}

func (r *q6Run) Cancel() { r.cancelSubs() }

// warmUp diffuses the warm arm and drains it from every subscription.
//
// Draining matters: the driver's watch goroutines read the same subscriptions afterwards, so a
// warm-up message left queued would be counted as the measured payload arriving instantly.
func (r *q6Run) warmUp(t *testing.T, ctx context.Context) {
	t.Helper()
	want := len(r.v.warm.msgs)
	var batch pubsub.MessageBatch
	for _, m := range r.v.warm.msgs {
		require.NoError(t, r.topics[0].AddToBatch(ctx, &batch, m))
	}
	require.NoError(t, r.nw.Pubsubs[0].PublishBatch(&batch))
	for i := 1; i < r.n; i++ {
		seen := make(map[digest]struct{}, want)
		for len(seen) < want {
			msg, err := r.subs[i].Next(ctx)
			require.NoError(t, err)
			d := digestOf(msg.Data)
			if _, ok := r.v.warm.known[d]; !ok {
				t.Fatalf("node %d received a non-warm-up message during warm-up", i)
			}
			seen[d] = struct{}{}
		}
	}
	settle(false)
}

// PrePublish starts variant A's own co-resident background load: it competes for uplinks
// and queues during the whole diffusion. Cancelled with the run context via the driver's
// deferred cancel, which drains its goroutines before wg.Wait.
func (r *q6Run) PrePublish(tb cell.TB, ctx context.Context, wg *sync.WaitGroup) {
	t := testT(tb)
	if len(r.v.warm.msgs) > 0 {
		r.warmUp(t, ctx)
	}
	bgSent, bgStop := startBackgroundTraffic(t, r.nw, ctx, wg)
	_ = bgStop // the run context's deferred cancel stops the goroutines; wg.Wait drains them.
	if bgSent != nil {
		t.Cleanup(func() {
			t.Logf("background traffic: %d B published/node-avg", bgSent.Load()/int64(r.n))
		})
		// Lead-in: let the background process reach steady state before the measured
		// publish, so the payload meets loaded queues rather than a cold start. Virtual
		// time, so the wait is free; without it, calibrated per-node intervals longer
		// than the diffusion window round the whole load down to zero.
		if d := scenario.Millis("SEGMENT_BG_LEADIN_MS", 0); d > 0 {
			time.Sleep(d)
		}
	}
}

// watchNode reads one node's subscription until the arm's completion count of distinct known
// messages has arrived, driving the node's stop-pull gate and tail hedge on the way. False means
// the context ended first. q6Run.Watch runs it for every receiver in-process; the Shadow node
// runs it once, for itself.
func (v *q6Variant) watchNode(ctx context.Context, idx int, ps *pubsub.PubSub, sub *pubsub.Subscription) bool {
	// (The old pubsub fork's signals from here are not in Wavetank: the HAVE bitmaps' claims ahead of
	// decode and at completion, the tail hedge's entry and progress, the predictive gate's replay and
	// the rebuilt frames' hand-over.)
	arm := v.arm
	seen := make(map[digest]bool, len(arm.msgs))
	for len(seen) < arm.completeAt() {
		msg, err := sub.Next(ctx)
		if err != nil {
			return false
		}
		if _, ok := arm.known[digestOf(msg.Data)]; ok {
			seen[digestOf(msg.Data)] = true
			if v.stopPull {
				v.gate(idx).delivered(msg.ID, len(seen))
			}
		}
	}
	if v.stopPull {
		v.gate(idx).done.Store(true)
	}
	return true
}

func (r *q6Run) Watch(ctx context.Context, wg *sync.WaitGroup, start time.Time, signal func(int, time.Duration)) {
	if r.v.payGo != nil {
		// SEGMENT_SEACASTGO_PAYLOAD: a node completes when its node completes the group (seacast-go's EvCompleted).
		r.v.payGo.Watch(ctx, wg, r.v.msgNum, r.v.pub, start, signal)
		return
	}
	// (The source privacy cards' stem, routes and stagger stay in the simulator's Prysm checkout.)
	if r.v.das != nil {
		r.v.das.arm(wg, start)
	}
	// SEGMENT_TEST_SILENT_FAULTY (the honest-only gate's smoke, test only): the lowest-numbered faulty node
	// under a DAS fault never signals its completion, so the gate's wait ends on the honest nodes at the
	// horizon and cancels that node's watcher.
	silent := -1
	if scenario.Getenv("SEGMENT_TEST_SILENT_FAULTY") != "" {
		for i := range r.v.CompletionFaulty() {
			if i != r.v.pub && (silent < 0 || i < silent) {
				silent = i
			}
		}
		// SEGMENT_TEST_SILENT_NODE picks the node instead (any class), to split a smoke's effect by node.
		if n, err := strconv.Atoi(scenario.Getenv("SEGMENT_TEST_SILENT_NODE")); err == nil {
			silent = n
		}
	}
	for i := range r.n {
		if i == r.v.pub {
			continue
		}
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ok := false
			if r.v.das != nil {
				ok = r.v.das.watchNode(ctx, r.v, idx, r.nw.Pubsubs[idx], r.nw.Hosts[idx].ID())
			} else if r.v.pair != nil && r.v.pair.mode == "joint" {
				ok = r.v.pair.watchJoint(ctx, r.v, idx, r.nw.Pubsubs[idx], r.subs[idx])
			} else if r.v.pair != nil {
				subs := []*pubsub.Subscription{r.subs[idx]}
				if r.subsB != nil {
					subs = append(subs, r.subsB[idx])
				}
				ok = r.v.pair.watchNode(ctx, r.v, idx, r.nw.Pubsubs[idx], subs)
			} else {
				ok = r.v.watchNode(ctx, idx, r.nw.Pubsubs[idx], r.subs[idx])
			}
			if ok && idx == silent {
				// The gate's smoke: this faulty node's completion is held back and (hold) its watcher
				// kept until its context ends, as a faulty node that never completes keeps it.
				if scenario.Getenv("SEGMENT_TEST_SILENT_FAULTY") == "hold" {
					<-ctx.Done()
				}
				return
			}
			if ok {
				signal(idx, time.Since(start))
			}
		}(i)
	}
}

func (r *q6Run) Publish(ctx context.Context, tb cell.TB) error {
	t := testT(tb)
	if r.v.payGo != nil {
		// SEGMENT_SEACASTGO_PAYLOAD: the publisher's node publishes the group through its driver.
		return r.v.payGo.Publish(ctx, r.v.msgNum, r.v.pub)
	}
	arm := r.v.arm
	if r.v.das != nil {
		return r.v.das.publish(ctx, r.nw)
	}
	if r.v.pair != nil {
		var topicB *pubsub.Topic
		if r.topicsB != nil {
			topicB = r.topicsB[r.v.pub]
		}
		return r.v.pair.publish(ctx, r.v, r.topics[r.v.pub], topicB, r.nw.Pubsubs[r.v.pub])
	}
	omit := failPublishOmit(t, len(arm.msgs))
	if perPeer := cell.SrcPerPeer(t); perPeer > 0 {
		if omit != nil {
			t.Fatal("SEGMENT_SRC_PER_PEER excludes SEGMENT_FAIL_PUBLISH_WITHHOLD")
		}
		omit = srcPerPeerOmit(t, len(arm.msgs), perPeer*len(r.v.tracers[r.v.pub].MeshPeerIDs()))
	}
	// The last-piece screen's placement: the last w ids leave from h placed holders, not from
	// the publisher; they are published right after the batch, so the placed copies exist from
	// the start and only the source differs.
	narrowW, holders := cell.NarrowHolders(t, r.n)
	narrowFrom := len(arm.msgs) - narrowW
	if narrowW > 0 {
		if narrowW >= len(arm.msgs) {
			t.Fatalf("SEGMENT_FAIL_PUBLISH_NARROW: %d of %d ids", narrowW, len(arm.msgs))
		}
		t.Logf("failure exposure: the last %d ids published by %d placed holders %v, not by the publisher", narrowW, len(holders), holders)
		omitNarrow := make(map[int]bool, len(omit)+narrowW)
		for i := range omit {
			omitNarrow[i] = omit[i]
		}
		for mi := narrowFrom; mi < len(arm.msgs); mi++ {
			omitNarrow[mi] = true
		}
		omit = omitNarrow
	}
	seedHolders := func() error {
		for mi := narrowFrom; narrowW > 0 && mi < len(arm.msgs); mi++ {
			for _, h := range holders {
				if err := r.topics[h].Publish(ctx, arm.msgs[mi]); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := r.v.publishFrom(ctx, r.topics[r.v.pub], r.nw.Pubsubs[r.v.pub], omit); err != nil {
		return err
	}
	return seedHolders()
}

// publishFrom sends the arm's messages from one node, the ids in omit left out: as one batch, or
// sequentially under SEGMENT_PUBLISH_MODE=fcfs. q6Run.Publish wraps it with the last-piece
// screen's placed holders; the Shadow node, one process per node, calls it directly.
// SEGMENT_PUBLISH_MODE=fcfs is the batch-publishing counterfactual: segments published
// sequentially in index order, each fanning to the full mesh before the next enters —
// the in-order cut-through pipeline, with none of the batch's first-copy prioritisation
// or peer rotation. Segment k's first copy leaves the source ~D times later than under
// the batch, so this prices the batch's reordering/path-diversity contribution.
func (v *q6Variant) publishFrom(ctx context.Context, topic *pubsub.Topic, ps *pubsub.PubSub, omit map[int]bool) error {
	idx := make([]int, len(v.arm.msgs))
	for mi := range idx {
		idx[mi] = mi
	}
	return v.publishFrames(ctx, topic, ps, idx, omit)
}

// publishFrames is publishFrom for the arm's messages at the indices idx, in that order.
func (v *q6Variant) publishFrames(ctx context.Context, topic *pubsub.Topic, ps *pubsub.PubSub, idx []int, omit map[int]bool) error {
	if scenario.Getenv("SEGMENT_PUBLISH_MODE") == "fcfs" {
		for _, mi := range idx {
			if omit[mi] {
				continue
			}
			if err := topic.Publish(ctx, v.arm.msgs[mi]); err != nil {
				return err
			}
		}
		return nil
	}
	var batch pubsub.MessageBatch
	for _, mi := range idx {
		if omit[mi] {
			continue
		}
		if err := topic.AddToBatch(ctx, &batch, v.arm.msgs[mi]); err != nil {
			return err
		}
	}
	return ps.PublishBatch(&batch)
}

// pullArm is the payload the pull tracer follows: the cell's own arm. (The payload beside the
// columns, SEGMENT_DAS_PAYLOAD, stays in the simulator's Prysm checkout.)
func (v *q6Variant) pullArm() wireArm { return v.arm }
