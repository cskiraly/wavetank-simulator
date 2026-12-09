// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

// The diffusion driver, which every mesh variant shares.
//
// Every variant runs the same experiment: bring up a random-regular mesh with a per-node
// tracer, settle it, publish a payload's worth of gossip messages from node 0, wait for every
// other node to complete, then aggregate the tracers into one summary line. Only the transport
// strategy differs -- how the payload is split into units, which topics a node joins, how a
// node decides it is complete, and where failure is injected. RunDiffusion owns everything
// common (config wiring, the network, the cell's bubble, the completion fan-in, and the metric
// aggregation); each variant supplies the rest through the Variant and DiffusionRun interfaces.
//
// The completion-signal callback is the key unifier: every variant's receive goroutines call
// signal(node, at) when their node completes, so the driver's fan-in is identical whether a
// variant scans one subscription or many.

import (
	"context"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/report"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
	"github.com/marcopolo/simnet"
)

// DiffusionParams is the resolved configuration for one cell, and the harness's parts the driver calls, each at its
// place in the run: TestQ6RealisticMesh hands them in (harnessParams), and a caller that never runs the driver leaves
// them nil.
type DiffusionParams struct {
	N        int
	Rate     int
	Latency  time.Duration
	Deadline time.Duration
	Seed     uint64

	// The instruments' registry, and a network's readings from it (the horizon's and the upload window's).
	Instruments    *trace.Registry
	HorizonReadsOf func(nw *network.Network) HorizonReads
	// The late-repair log's writes and pops since the last take (SEGMENT_REPAIR_LATE).
	TakeRepairWrites func() []RepairWrite
	TakeRepairPops   func() []RepairPop
	// The network, built from its links, its graph, the latency and each node's options, with its stop; the links
	// and the graph it is built from. NewSimNetwork and MeshLinks print lines of the cell's log.
	NewSimNetwork func(t TB, links []simlibp2p.NodeLinkSettingsAndCount, edges []network.Edge, latency simlibp2p.LatencyFunc, perNodeOpts func(i int) []pubsub.Option) (*network.Network, func())
	MeshLinks     func(t TB, n, defaultRate int) []simlibp2p.NodeLinkSettingsAndCount
	MeshGraph     func(t TB, n int) []network.Edge
	// The transport: the initial congestion window, set before the bubble, and the link-level warm-up, which returns
	// the line to print, or false when it is off.
	ApplyInitialCWND func(t TB)
	TransportWarmUp  func(t TB, ctx context.Context, nw *network.Network) (string, bool)
	// The cross-check's dump (SEGMENT_XC_DUMP), whether the dump is the whole cell, and a variant's push degree.
	XcDumpOpen   func(t TB) XcDumper
	XcDumpOnly   func(t TB) bool
	PushDegreeOf func(v Variant) func(int) int
	// The heap profile after message msg (SEGMENT_HEAP_PROFILE).
	HeapProfile func(t TB, msg int)
}

// CompletionClasser is an optional variant hook: a variant whose faulty nodes are reported apart
// from the completion gate. The gate waits for every node until the horizon, as it always has, and
// after it for the honest nodes only, so a faulty node that never completes (a liar cut off by its
// own claim) ends neither the block nor the cell; its completion is reported on its own line.
type CompletionClasser interface {
	// CompletionFaulty is the set of faulty nodes, nil or empty when the cell has none.
	CompletionFaulty() map[int]bool
	// IncompleteNode names node i's class and what it lacks, for the line of incomplete nodes.
	IncompleteNode(i int) string
}

// CompletionEvent is one node reaching its completion predicate, at a virtual time relative to
// publish start.
type CompletionEvent struct {
	Node int
	At   time.Duration
}

// Variant is a transport strategy: it names itself, contributes per-node pubsub options, builds
// the run for a cell, and formats the variant-specific log output.
type Variant interface {
	Name() string
	// PubsubOpts returns per-node options; the driver adds the tracer itself.
	PubsubOpts(t TB, i int) []pubsub.Option
	// Setup joins/subscribes topology and builds publishable units, returning the run.
	Setup(t TB, nw *network.Network, p DiffusionParams) DiffusionRun
	// OnTimeout logs the variant's timeout message, inside the bubble.
	OnTimeout(t TB, completed, n int)
	// Report emits the variant-specific summary line(s), outside the bubble.
	Report(t TB, s DiffusionStats)
}

// DiffusionRun is one variant's live state for a cell.
type DiffusionRun interface {
	// Settle waits for the variant's meshes to form and returns a summary for the log line.
	Settle(t TB, tracers []*trace.RecordingTracer) string
	// Cancel cancels the variant's subscriptions; deferred inside the bubble.
	Cancel()
	// Watch spawns receive goroutines on wg; each calls signal(node, at) once its node completes.
	Watch(ctx context.Context, wg *sync.WaitGroup, start time.Time, signal func(node int, at time.Duration))
	// Publish sends the payload's units from node 0.
	Publish(ctx context.Context, t TB) error
}

// PrePublisher is an optional run hook run after mesh settle and before publish, used for a
// variant's co-resident background traffic. It may advance virtual time (mesh formation), which
// is why it runs before the driver captures the completion start.
type PrePublisher interface {
	PrePublish(t TB, ctx context.Context, wg *sync.WaitGroup)
}

// EdgeShaper is an optional variant hook: a variant whose nodes keep links a random regular graph
// does not give them (the column proxy's custodian links) adds them to the cell's graph before the
// network is built.
type EdgeShaper interface {
	ShapeEdges(edges []network.Edge) []network.Edge
}

// Horizonless is an optional variant hook: true leaves the horizon's lines out of the report.
type Horizonless interface {
	Horizonless() bool
}

// HorizonExtra is an optional variant hook: the variant reads its own state at the horizon (in
// the bubble, at the deadline) and prints its own lines for it after the run.
type HorizonExtra interface {
	TakeHorizon(at time.Duration)
	HorizonLines() []string
}

// HorizonRepairer is an optional variant hook: the rebuilt chunks node i wrote to each peer outside
// the fork's queues since the message's publish, and their data bytes, which the horizon's repair
// line counts beside the fork's (nil for none).
type HorizonRepairer interface {
	WrittenRepair(i int) map[peer.ID][2]int64
}

// XcDumper is the cross-check's dump as the driver writes it (the harness's xcDump): the resolved network and the
// assignment before the bubble, the network as built once the mesh has settled, each message's records at its
// publish, and the file's close. A nil dump writes nothing.
type XcDumper interface {
	Resolved(t TB, p DiffusionParams, base, edges []network.Edge, v Variant)
	Net(t TB, p DiffusionParams, links []simlibp2p.NodeLinkSettingsAndCount, edges []network.Edge, degree func(int) int)
	PublishRecords(t TB, m, pub int, nw *network.Network, tracers []*trace.RecordingTracer, v Variant)
	Close(t TB)
}

// ShapedGraph is the base graph with the variant's links added, the base left as it was.
func ShapedGraph(t TB, n int, v Variant, base []network.Edge) []network.Edge {
	t.Helper()
	edges := append(make([]network.Edge, 0, len(base)), base...)
	if es, ok := v.(EdgeShaper); ok {
		edges = es.ShapeEdges(edges)
	}
	return edges
}

// AnnounceRetryCeiling is one tick past the longest sleep pubsub's announceRetry can take
// (`1+rand.Intn(1000)` ms, upstream pubsub.go). See the drain in RunDiffusion.
const AnnounceRetryCeiling = 1001 * time.Millisecond

// RunDiffusion runs one cell of the shared diffusion experiment for the given variant, its network in bubble.
func RunDiffusion(t TB, bubble Bubble, p DiffusionParams, v Variant) {
	t.Helper()
	wall := time.Now()
	// Before the bubble: the window is read when each connection builds its sender.
	p.ApplyInitialCWND(t)
	stats := DiffusionStats{N: p.N, Deadline: p.Deadline}
	warmOnly := false
	plan := MessagePlanFromEnv(t, p.N, p.Deadline)
	// IDONTWANT spoofers claim every id and so are never sent it: the wait is for everyone else.
	spoofers := FailSpoofSet(t, p.N)
	need := func(pub int) int {
		k := p.N - 1
		for i := range spoofers {
			if i != pub {
				k--
			}
		}
		return k
	}
	if len(spoofers) > 0 {
		t.Logf("      completion waits for %d nodes: %d IDONTWANT spoofers are reported by class, not waited for", need(0), len(spoofers))
	}
	// A classing variant's faulty nodes are waited for until the horizon only; the gate is the
	// honest nodes' completion (needHonest), which equals need when there are none.
	cls, _ := v.(CompletionClasser)
	var faulty map[int]bool
	if cls != nil {
		faulty = cls.CompletionFaulty()
	}
	needHonest := func(pub int) int {
		k := need(pub)
		for i := range faulty {
			if i != pub && !spoofers[i] {
				k--
			}
		}
		return k
	}
	if len(faulty) > 0 {
		t.Logf("      completion gate: %d honest nodes; %d faulty nodes are waited for until the horizon (%v), then reported on their own line, not gated", needHonest(0), need(0)-needHonest(0), p.Deadline)
	}
	mm, multi := v.(MultiMessage)
	if len(plan.Pubs) > 1 && !multi {
		t.Fatalf("SEGMENT_MESSAGES: the %s variant has no multi-message support", v.Name())
	}
	if plan.Pubs[0] != 0 {
		fp, ok := v.(FirstPublisher)
		if !ok {
			t.Fatalf("the %s variant publishes the first message from node 0 only", v.Name())
		}
		fp.SetFirstPublisher(plan.Pubs[0])
	}
	// Built once, before the bubble: the network and the cross-check's dump read the same links
	// and graph, with the variant's links added (EdgeShaper). The dump's resolved records come
	// first, and with SEGMENT_XC_DUMP_ONLY they are the whole cell: nothing is built or run.
	links, base := p.MeshLinks(t, p.N, p.Rate), p.MeshGraph(t, p.N)
	edges := ShapedGraph(t, p.N, v, base)
	xc := p.XcDumpOpen(t)
	defer xc.Close(t)
	xc.Resolved(t, p, base, edges, v)
	if p.XcDumpOnly(t) {
		t.Logf("      xcheck dump only: the resolved network (%d nodes, %d base links, %d added) and the assignment, no run", p.N, len(base), len(edges)-len(base))
		return
	}
	var sums []MessageSummary
	bubble.Test(func(t TB) {
		bubbleStart := time.Now()
		// Let pubsub's untracked retry goroutines finish before the bubble closes.
		//
		// announce() spawns announceRetry as a bare goroutine whenever a peer's outbound queue is
		// full: it sleeps up to a second with no context, then exits through p.ctx, which the
		// network's stop() cancels. Nothing waits for it. Any cell that congests queues on purpose
		// -- an adversary, competing traffic -- therefore leaves sleepers behind, and because
		// bubble.Wait (synctest.Wait) returns *without* advancing the clock, teardown cannot drain
		// them: the bubble returns with goroutines still asleep and panics as a deadlock, reported far
		// from its cause. Advancing past the retry ceiling wakes each one onto a cancelled context.
		//
		// Registered before stop's own defer so that it runs after it, and virtual, so it costs
		// nothing and happens entirely after the last measurement.
		defer func() {
			time.Sleep(AnnounceRetryCeiling)
			bubble.Wait()
		}()
		tracers := make([]*trace.RecordingTracer, p.N)
		for i := range tracers {
			tracers[i] = trace.NewRecordingTracer()
			if MeshDumpOut() != "" {
				tracers[i].TrackGrafts()
			}
			if DiffusionCurves() {
				tracers[i].TrackAnnounce()
			}
		}
		nw, stop := p.NewSimNetwork(t, links, edges, simnet.StaticLatency(p.Latency), func(i int) []pubsub.Option {
			opts := []pubsub.Option{pubsub.WithRawTracer(tracers[i]), p.Instruments.ObserveRequests()}
			opts = append(opts, StructuredIDOpts()...)
			opts = append(opts, gossipsub.PaceOpts(t, i, p.Seed)...)
			opts = append(opts, v.PubsubOpts(t, i)...)
			// After the variant's options, whose WithGossipSubParams would reset it.
			return append(opts, gossipsub.PhaseLastOpts(i, p.Seed)...)
		})
		var wg sync.WaitGroup
		defer stop()
		defer wg.Wait()

		// Virtual-time checkpoints. Every figure in the study starts the clock at publish, so
		// what the network spent getting there is invisible unless it is recorded here.
		tPeered := time.Now()

		r := v.Setup(t, nw, p)
		defer r.Cancel()
		stats.MeshSummary = r.Settle(t, tracers)
		tMeshed := time.Now()
		xc.Net(t, p, links, edges, p.PushDegreeOf(v))

		ctx, cancel := context.WithTimeout(context.Background(), network.NetworkOpTimeout)
		defer cancel()

		// Link-level transport warm-up, before any variant hook: it must not interleave with
		// background load, and it is the only warm-up that leaves protocol state untouched.
		if line, ok := p.TransportWarmUp(t, ctx, nw); ok {
			// SEGMENT_WARMUP_ONLY stops here, before anything is published. With QLOGDIR set,
			// each connection's final qlog state is then exactly its state at publish time,
			// which is the only clean way to read back the congestion window and smoothed RTT
			// a warm-up actually left behind.
			if scenario.Getenv("SEGMENT_WARMUP_ONLY") != "" {
				warmOnly = true
			}
			t.Logf("      %s", line)
		}

		if pp, ok := r.(PrePublisher); ok {
			pp.PrePublish(t, ctx, &wg)
		}
		// A warm-up arm moves a whole payload's worth of bytes before the measured one, so its
		// traffic has to leave the counters or every byte metric doubles. Mesh membership is
		// kept: the mesh really is formed.
		if scenario.Getenv("SEGMENT_WARMUP") != "" {
			for _, tr := range tracers {
				tr.ResetCounters()
			}
		}
		if warmOnly {
			return
		}
		tReady := time.Now()
		stats.TPeer = tPeered.Sub(bubbleStart)
		stats.TMesh = tMeshed.Sub(tPeered)
		stats.TPre = tReady.Sub(tMeshed)

		var prevStart time.Time
		for m := 1; m <= len(plan.Pubs); m++ {
			var base *HorizonBase
			if m > 1 {
				// A gap after the previous publish; the network idles on heartbeats meanwhile.
				time.Sleep(time.Until(prevStart.Add(plan.Gap)))
				mm.NextMessage(t, m, plan.Pubs[m-1])
				for _, tr := range tracers {
					tr.ResetCounters()
				}
				stats = DiffusionStats{N: p.N, Deadline: p.Deadline}
				// The mesh as it stands at this publish: it has had a gap of heartbeats to churn.
				stats.MeshSummary = network.SummariseMesh(MeshSizes(tracers))
				base = TakeHorizonBase(p.HorizonReadsOf(nw))
				var cancelM context.CancelFunc
				ctx, cancelM = context.WithTimeout(context.Background(), network.NetworkOpTimeout)
				defer cancelM()
			}
			stats.Pub, stats.Msg, stats.Msgs = plan.Pubs[m-1], m, len(plan.Pubs)

			// The announce-rate histogram describes the measured diffusion, not the settle heartbeats.
			p.Instruments.Rate().Reset()
			done := make(chan CompletionEvent, p.N)
			UploadNewWindow(p.HorizonReadsOf(nw).Ins) // the settle heartbeats and the previous gap are not this message's
			linkBase, socketBase := network.DownlinkBytes(nw), network.SocketBytes(nw)
			start := time.Now()
			prevStart = start
			// The horizon is taken on this goroutine at the deadline, while every subscription is
			// still up: as a timer case of the completion loop, or as a wait after the last
			// completion. A timer goroutine would race the deferred unsubscribe and read pruned
			// meshes and a network that has left the topic.
			stats.CompAt = make([]time.Duration, p.N)
			stats.RxAtComp = make([]int, p.N)
			stats.Horizon = NewHorizon(t, p.N, p.Deadline, stats.Pub, base)
			stats.Horizon.Degree, stats.Horizon.AskWindow = p.PushDegreeOf(v), XcAskWindow()
			if hr, ok := v.(HorizonRepairer); ok {
				stats.Horizon.RepairExtra = hr.WrittenRepair
			}
			horizonTimer := time.NewTimer(p.Deadline)
			defer horizonTimer.Stop()
			takeHorizon := func() {
				if !stats.Horizon.Taken {
					if RepairLateOn() {
						ids := make([]peer.ID, len(nw.Hosts))
						for i, hst := range nw.Hosts {
							ids[i] = hst.ID()
						}
						stats.RepairLate = ResolveRepairWrites(p.TakeRepairWrites(), ids, start)
						stats.RepairPops = p.TakeRepairPops()
					}
					stats.Horizon.Take(p.HorizonReadsOf(nw), tracers)
					if hx, ok := v.(HorizonExtra); ok {
						hx.TakeHorizon(time.Since(start))
					}
				}
			}
			signal := func(node int, at time.Duration) { done <- CompletionEvent{Node: node, At: at} }
			// The watchers run on their own context: a faulty node the gate stopped waiting for
			// has its watcher cancelled when the wait ends, before the next message's watcher reads
			// the same subscriptions. Every other watcher has returned by then (it returns at its
			// node's completion), so the cancel changes nothing else.
			wctx, wcancel := context.WithCancel(ctx)
			defer wcancel()
			r.Watch(wctx, &wg, start, signal)
			xc.PublishRecords(t, m, stats.Pub, nw, tracers, v)
			p.TakeRepairWrites() // the last block's writes after its horizon belong to no block
			p.TakeRepairPops()   // nor its pops
			if err := r.Publish(ctx, t); err != nil {
				t.Fatal(err)
			}

			timedOut := false
			// The wait ends when every node completed, or, past the horizon, when every honest one
			// did (the faulty ones are then reported, not waited for).
			honestOnly := func() bool {
				return len(faulty) > 0 && stats.Horizon.Taken && stats.HonestDone >= needHonest(stats.Pub)
			}
			for !timedOut && stats.Completed < need(stats.Pub) && !honestOnly() {
				select {
				case ev := <-done:
					if spoofers[ev.Node] {
						continue // a spoofer's claim starves itself; it is reported by class, not waited for
					}
					if faulty[ev.Node] {
						stats.FaultyDone++
					} else {
						stats.HonestDone++
					}
					stats.Completed++
					stats.CompTimes = append(stats.CompTimes, ev.At)
					stats.CompAt[ev.Node] = ev.At
					stats.RxAtComp[ev.Node] = PayloadRx(tracers[ev.Node])
				case <-ctx.Done():
					stats.Virt = time.Since(start)
					// The bubble settled before anything is read, as the completed path does below: a
					// sampler's watcher woken by the same deadline may still be in its router's status
					// round trip, and the report read its snapshot before it landed (an unrepaired
					// cell at seed 8 read 792 of 800 samples, once in 300 snapshots).
					bubble.Wait()
					// Aggregate here too: a censored cell without byte counters reads as "nothing
					// moved"; these are the counters at the harness timeout, the horizon's the ones at
					// the deadline.
					AggregateTracers(tracers, &stats)
					stats.LinkRx = network.LinkRxSince(nw, linkBase)
					stats.SocketRx = network.SocketRxSince(nw, socketBase)
					stats.Tracers = tracers
					stats.StartAt = start
					takeHorizon()
					v.OnTimeout(t, stats.Completed, p.N)
					timedOut = true
				case <-horizonTimer.C:
					takeHorizon()
				}
			}
			if !timedOut {
				stats.Virt = time.Since(start)
				bubble.Wait()
				AggregateTracers(tracers, &stats)
				stats.LinkRx = network.LinkRxSince(nw, linkBase)
				stats.SocketRx = network.SocketRxSince(nw, socketBase)
				stats.Tracers = tracers
				stats.StartAt = start
				// Bytes to completion are aggregated above, as every figure reads them; the horizon, if
				// still ahead, is waited for here, before the deferred unsubscribe.
				if !stats.Horizon.Taken {
					<-horizonTimer.C
					takeHorizon()
				}
			}
			if scenario.Getenv("SEGMENT_TEST_COMP_TRACE") != "" {
				// Test only: the latest completions, for the gate's smoke trace.
				type nc struct {
					node int
					at   time.Duration
				}
				var cs []nc
				for i, at := range stats.CompAt {
					if at > 0 {
						cs = append(cs, nc{i, at})
					}
				}
				sort.Slice(cs, func(a, b int) bool { return cs[a].at > cs[b].at })
				t.Logf("        completion trace: %d completed; latest %v", len(cs), cs[:min(5, len(cs))])
			}
			if cls != nil && (len(faulty) > 0 || timedOut) {
				stats.CompletionLine = CompletionLineOf(cls.IncompleteNode, faulty, spoofers, stats, need(stats.Pub)-needHonest(stats.Pub), needHonest(stats.Pub))
			}
			if !timedOut && stats.Completed < need(stats.Pub) {
				// The gate ended the wait on the honest nodes: the faulty ones still incomplete
				// stop being watched here, before the next message's watchers start.
				wcancel()
				bubble.Wait()
			}
			if len(plan.Pubs) > 1 {
				// Each message is reported inside the bubble, while the routers it reads are alive;
				// a single-message cell reports after it, as it always has.
				cold := ""
				if m == 1 {
					cold = ", cold"
				}
				t.Logf("=== message %d/%d, publisher node %d%s", m, len(plan.Pubs), stats.Pub, cold)
				ReportCell(t, v, stats, p.HeapProfile)
				sums = append(sums, Summarise(stats))
			}
			if timedOut {
				return
			}
		}
	})
	stats.Wall = time.Since(wall)
	if warmOnly {
		t.Logf("      warm-up only: stopped before publish (SEGMENT_WARMUP_ONLY)")
		return
	}
	if len(plan.Pubs) > 1 {
		t.Logf("%s; wall %v", MessagesLine(plan, sums), stats.Wall.Round(time.Millisecond))
	} else {
		ReportCell(t, v, stats, p.HeapProfile)
	}
	// Fail after reporting, outside the bubble: a t.Errorf inside bubble.Test (synctest.Test)
	// propagates as FailNow when the bubble exits, which would skip the censored report entirely.
	switch {
	case len(faulty) == 0 && stats.Completed < need(stats.Pub):
		t.Errorf("TIMEOUT: message %d: only %d/%d completed", stats.Msg, stats.Completed, need(stats.Pub))
	case len(faulty) > 0 && stats.HonestDone < needHonest(stats.Pub):
		t.Errorf("TIMEOUT: message %d: only %d/%d honest nodes completed (faulty %d/%d, not gated)", stats.Msg, stats.HonestDone, needHonest(stats.Pub), stats.FaultyDone, need(stats.Pub)-needHonest(stats.Pub))
	}
}

// ReportCell emits one message's report: the variant's lines, then the driver's own, the heap profile first.
func ReportCell(t TB, v Variant, stats DiffusionStats, heapProfile func(t TB, msg int)) {
	v.Report(t, stats)
	heapProfile(t, stats.Msg)
	if stats.LinkRx > 0 && stats.N > 0 {
		t.Logf("        %s", report.LinkRxLine(stats.LinkRx/stats.N))
		t.Logf("        %s", report.SocketRxLine(stats.SocketRx/stats.N))
	}
	if w, ok := v.(WireFormer); ok {
		t.Logf("        %s", w.WireForm())
	}
	if stats.CompletionLine != "" {
		t.Logf("        %s", stats.CompletionLine)
	}
	// The horizon reads every node against one group of K frames; a variant whose nodes want
	// different sets (the column proxy) reports its own and leaves these out.
	if hl, ok := v.(Horizonless); !ok || !hl.Horizonless() {
		for _, line := range stats.Horizon.Lines(stats.CompAt, stats.RxAtComp) {
			t.Logf("        %s", line)
		}
	}
	if stats.RepairLate != nil {
		t.Logf("        %s", stats.RepairLate.Line(stats.CompAt, stats.Pub))
		t.Logf("        %s", RepairPopLine(stats.RepairPops))
	}
	if hx, ok := v.(HorizonExtra); ok {
		for _, line := range hx.HorizonLines() {
			t.Logf("        %s", line)
		}
	}
}

// Multi-message cells: M payloads diffused one after another on one standing network, a slot
// apart, so every mechanism with memory (transport windows, the hose window, IWANT discipline,
// holder evidence) is measured warm as well as cold. Message 1 is the single-message cell (same
// payload, network and mesh; equal within the cell's run-to-run spread, since goroutine
// scheduling is not pinned); each later one has its own content, and every instrument is
// windowed to it.
// Messages within a cell share the topology, the link draw and the meshes, so they are samples
// within a network: seeds stay the unit of network-to-network variance.
//
//	SEGMENT_MESSAGES=M              messages per cell (1)
//	SEGMENT_MESSAGE_GAP_MS (12000)  publish to publish, virtual time; must exceed the deadline
//	SEGMENT_PUBLISHER=fixed|rotate|<node>
//	                                node 0 publishes every message, or message k's publisher is
//	                                node (k-1)·n/M, spreading the source over the network, or
//	                                node <node> publishes every message, the first included
//
// What carries over from one message to the next with the default gap of a slot: the IHAVE park
// (30 s) and the seen cache (minutes) outlive it; IDONTWANT and HAVE entries age out on
// heartbeats within it; peer scores and strikes persist. Distinct payloads keep the seen cache
// and the HAVE bitmaps from suppressing a later message; the rest is the network's memory, as on
// mainnet with the same parameters.

// MultiMessage is the optional variant hook a multi-message cell needs: before message m >= 2
// the variant switches to that message's payload and publisher, and restarts its own
// per-message instruments.
type MultiMessage interface {
	NextMessage(t TB, m, pub int)
}

// FirstPublisher is the optional variant hook a plan whose first message is not node 0's needs:
// the variant takes pub as message 1's publisher before its setup.
type FirstPublisher interface {
	SetFirstPublisher(pub int)
}

func MessagePlanFromEnv(t TB, n int, deadline time.Duration) MessagePlan {
	t.Helper()
	m := 1
	if v := scenario.Getenv("SEGMENT_MESSAGES"); v != "" {
		k, err := strconv.Atoi(v)
		if err != nil || k < 1 {
			t.Fatalf("bad SEGMENT_MESSAGES %q (want >= 1)", v)
		}
		m = k
	}
	p := MessagePlan{Gap: 12 * time.Second}
	if v := scenario.Getenv("SEGMENT_MESSAGE_GAP_MS"); v != "" {
		k, err := strconv.Atoi(v)
		if err != nil || k < 1 {
			t.Fatalf("bad SEGMENT_MESSAGE_GAP_MS %q", v)
		}
		p.Gap = time.Duration(k) * time.Millisecond
	}
	switch v := scenario.Getenv("SEGMENT_PUBLISHER"); v {
	case "", "fixed":
	case "rotate":
		p.Rotate = true
	default:
		k, err := strconv.Atoi(v)
		if err != nil || k < 0 || k >= n {
			t.Fatalf("bad SEGMENT_PUBLISHER %q (want fixed, rotate or a node index below %d)", v, n)
		}
		p.Node = k
	}
	if m > 1 && p.Gap <= deadline {
		// The horizon is read at the deadline after publish; the next message must not start first.
		t.Fatalf("SEGMENT_MESSAGE_GAP_MS %v must exceed the deadline %v", p.Gap, deadline)
	}
	if p.Rotate || p.Node != 0 {
		// Knobs that single out node 0 as the source would no longer describe the publisher.
		v := scenario.Getenv("SEGMENT_PUBLISHER")
		for _, k := range []string{"SEGMENT_BUILDER_UP_MBPS", "SEGMENT_DISPATCH_CREDITS_SOURCE", "SEGMENT_HOSE_SOURCE_ONLY"} {
			if scenario.Getenv(k) != "" {
				t.Fatalf("SEGMENT_PUBLISHER=%s cannot run with %s, which is about node 0 as the source", v, k)
			}
		}
		if len(FailWithholdSet(t, n)) > 0 || len(FailSpoofSet(t, n)) > 0 {
			t.Fatalf("SEGMENT_PUBLISHER=%s cannot run with injected attackers", v)
		}
		if w, _ := NarrowHolders(t, n); w > 0 {
			t.Fatalf("SEGMENT_PUBLISHER=%s cannot run with SEGMENT_FAIL_PUBLISH_NARROW", v)
		}
	}
	if p.Node != 0 {
		// The pair and the uplink-class push degree also read node 0 as the source.
		for _, k := range []string{"SEGMENT_PAIR", "SEGMENT_A_PHASE_R_FAST"} {
			if scenario.Getenv(k) != "" {
				t.Fatalf("SEGMENT_PUBLISHER=%d cannot run with %s, which is about node 0 as the source", p.Node, k)
			}
		}
	}
	for k := range m {
		pub := p.Node
		if p.Rotate {
			pub = k * n / m
		}
		p.Pubs = append(p.Pubs, pub)
	}
	return p
}

// MeshSizes is every node's mesh degree now, without waiting for it to settle.
func MeshSizes(tracers []*trace.RecordingTracer) []int {
	sizes := make([]int, len(tracers))
	for i, tr := range tracers {
		sizes[i] = tr.MeshPeers()
	}
	return sizes
}

// WireFormer is implemented by the variants whose wire form the driver reports.
type WireFormer interface {
	WireForm() WireForm
}

// DiffusionCurves reports whether this cell records per-segment curves.
func DiffusionCurves() bool { return scenario.Getenv("SEGMENT_DIFFUSION") != "" }

// MeshDumpOut is the dump's path, "log" for the summary alone, empty when the instrument is off.
func MeshDumpOut() string { return scenario.Getenv("SEGMENT_MESH_DUMP") }

// RepairLateOn says whether the repair writes are logged (SEGMENT_REPAIR_LATE).
func RepairLateOn() bool { return scenario.Getenv("SEGMENT_REPAIR_LATE") != "" }

// XcAskWindow is the pull discipline's window, 0 when the cell runs none.
func XcAskWindow() time.Duration {
	ms, err := strconv.Atoi(scenario.Getenv("SEGMENT_IWANT_DISCIPLINE_MS"))
	if err != nil || ms <= 0 {
		return 0
	}
	return time.Duration(ms) * time.Millisecond
}
