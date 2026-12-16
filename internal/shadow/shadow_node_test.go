// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package shadow_test

// Shadow cross-check: one harness node per process under the Shadow simulator.
//
// TestShadowNode is the node. It resolves the cell from the same environment a cell's runner
// hands the in-process harness -- the arm builders, the knob-to-option mapping, the tracer and the
// completion rule are the ones behind the published figures -- and replaces only what the
// simulator provides. The generic half (the node's schedule and host on real sockets, TCP+yamux or
// UDP+quic-go, the topology export format and the report line) is eth-networking-lab's shadowsim
// package; this file is the study's half: which cell, which arm, what counts as complete.
//
// TestShadowExport writes the cell's topology -- the graph, the per-node links and the one-way
// latency matrix -- for eth-networking-lab's shadowsim/tools/gen_shadow.py to turn into Shadow's
// network graph, so the simulated network is the harness's network by construction rather than by
// re-implementation.

import (
	"context"
	"io"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cskiraly/eth-networking-lab/shadowsim"
	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/diag"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/require"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	p2pnet "github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
)

// shadowN is the cell's node count: SEGMENT_MESH_SIZES, one entry, as a cell's runner sets it.
func shadowN(t *testing.T) int {
	t.Helper()
	v := scenario.Getenv("SEGMENT_MESH_SIZES")
	k, err := strconv.Atoi(v)
	if err != nil || k < 2 {
		t.Fatalf("SEGMENT_MESH_SIZES must be one node count >= 2 for a Shadow cell, got %q", v)
	}
	return k
}

// shadowSchedule is this node's timetable from the SHADOW_* variables; the hold defaults to the
// cell's failure deadline plus a margin.
func shadowSchedule(t *testing.T) shadowsim.Schedule {
	t.Helper()
	s, err := shadowsim.ScheduleFromEnv(shadowN(t), cell.FailureDeadline(t)+5*time.Second)
	require.NoError(t, err)
	return s
}

// shadowEdges is the cell's graph: the harness's mesh graph, or a line or star under SHADOW_EDGES
// for the known-answer cells, which the mesh builder's degree floor would refuse.
func shadowEdges(t *testing.T, n int) []network.Edge {
	t.Helper()
	switch scenario.Getenv(shadowsim.EnvEdges) {
	case "":
		return cell.MeshGraph(t, n)
	case "line":
		return network.Line(n)
	case "star":
		return network.Star(n)
	default:
		t.Fatalf("bad %s %q", shadowsim.EnvEdges, scenario.Getenv(shadowsim.EnvEdges))
	}
	return nil
}

// shadowRefuse fails on the driver features a one-process node cannot honour, rather than
// running a cell that silently differs from its in-process twin: the warm-up arm and the
// background load (both need the driver's drain between nodes), the last-piece screen's placed
// holders (other nodes publish) and the authority gates (armed by the driver at the publish
// instant). The link-level warm-up (SEGMENT_WARMUP_BYTES, at the schedule's warm instant) and
// the initial-window knob (SEGMENT_INITIAL_CWND_PACKETS, the quic-go fork) are honoured.
func shadowRefuse(t *testing.T, n int, seed uint64) {
	t.Helper()
	for _, k := range []string{"SEGMENT_WARMUP", "SEGMENT_BG_INTERVAL_MS"} {
		if scenario.Getenv(k) != "" {
			t.Fatalf("%s is not supported under Shadow", k)
		}
	}
	if w, _ := cell.NarrowHolders(t, n); w > 0 {
		t.Fatal("SEGMENT_FAIL_PUBLISH_NARROW is not supported under Shadow")
	}
}

// shadowRun is one node's part of a variant once it has joined: the publisher's publish, a
// receiver's watch (the publisher's only drains), and the teardown.
type shadowRun struct {
	publish func(ctx context.Context, t *testing.T) error
	watch   func(ctx context.Context, onDone func())
	cancel  func()
	extra   func() map[string]int64 // the variant's own counters for the record; nil for none
}

// shadowCell is the cell's variant as one node sees it. SHADOW_VARIANT (arms.sh's VARIANT)
// selects it: a (default) is the segment study's shared-topic variant (segments on one shared topic) on
// the payload cell's knobs. (b, the partial-messages variant's announce-then-pull over partial messages, and
// c, the topic-per-segment variant, stay in the simulator's Prysm checkout.) label is the
// record's arm field, arm the wire form the record counts.
type shadowCell struct {
	label    string
	arm      cell.WireArm
	v        cell.Variant // PubsubOpts, per node
	join     func(t *testing.T, ps *pubsub.PubSub, self peer.ID, idx int, seed uint64) shadowRun
	declined func(idx int) int64
}

func shadowCellFromEnv(t *testing.T, n, idx int) shadowCell {
	t.Helper()
	rate := cell.EnvMbps("SEGMENT_UP_MBPS", network.DefaultRate)
	switch scenario.Getenv("SHADOW_VARIANT") {
	case "", "a":
		cfg := cell.ConfigFromEnv(t)
		if len(cfg.Arms) != 1 {
			t.Fatalf("a Shadow cell runs one arm, SEGMENT_ARMS names %d", len(cfg.Arms))
		}
		v := cfg.Variant(t, cfg.Arms[0], rate, network.DefaultLatency, n)
		return shadowCell{
			label: cfg.Arms[0], arm: v.Arm, v: v,
			join: func(t *testing.T, ps *pubsub.PubSub, _ peer.ID, idx int, _ uint64) shadowRun {
				topic, err := ps.Join(workload.Topic())
				require.NoError(t, err)
				sub, err := topic.Subscribe(pubsub.WithBufferSize(network.SubscriptionBuffer))
				require.NoError(t, err)
				return shadowRun{
					publish: func(ctx context.Context, t *testing.T) error {
						return v.PublishFrom(ctx, topic, ps, cell.FailPublishOmitLogged(t, len(v.Arm.Msgs)))
					},
					watch: func(ctx context.Context, onDone func()) {
						if idx == 0 {
							return // the publisher's subscription is read by nobody, as in the driver
						}
						go func() {
							if v.WatchNode(ctx, idx, ps, sub) {
								onDone()
							}
						}()
					},
					cancel: sub.Cancel,
				}
			},
			declined: func(idx int) int64 {
				if v.StopPull {
					return v.Gate(idx).Declined.Load()
				}
				return 0
			},
		}
	case "b", "c":
		// The partial-messages and topic-per-segment variants stay in the simulator's Prysm checkout.
		t.Fatalf("SHADOW_VARIANT=%s is not in Wavetank: the partial-messages and topic-per-segment variants stay in the simulator's Prysm checkout", scenario.Getenv("SHADOW_VARIANT"))
	default:
		t.Fatalf("bad SHADOW_VARIANT %q (a|b|c)", scenario.Getenv("SHADOW_VARIANT"))
	}
	return shadowCell{}
}

// snapshotInterval is how often the counters are sampled after the publish.
const snapshotInterval = 100 * time.Millisecond

func snapshot(tr *trace.RecordingTracer, since time.Duration) shadowsim.Snapshot {
	dups, _, rx, tx := tr.Counts()
	prx, ptx, _, _ := tr.PartialCounts() // the partial-messages variant's bytes, as in the final line
	rx, tx = rx+prx, tx+ptx
	c := tr.ControlSeen()
	d, u := tr.Losses()
	return shadowsim.Snapshot{
		T: since.Seconds(), Dups: dups, RxBytes: rx, TxBytes: tx, CtrlRx: c.BytesRecv, CtrlTx: c.BytesSent,
		IhaveSent: c.IhaveSent, IwantSent: c.IwantSent, IwantRecv: c.IwantRecv, IwantIdsRecv: c.IwantIdsRecv,
		IdwSent: c.IdontwantSent, IdwRecv: c.IdontwantRecv, Drops: d + u,
	}
}

func TestShadowNode(t *testing.T) {
	if !shadowsim.IsNode() {
		t.Skip("SHADOW_NODE=1 runs one Shadow node process")
	}
	start := time.Now()
	e := shadowSchedule(t)
	if !start.Before(e.PublishAt) {
		t.Fatalf("publish instant %v is not after this node's start %v", e.PublishAt, start)
	}
	sc := shadowCellFromEnv(t, e.N, e.Index)
	v := sc.v
	seed := cell.MeshGraphSeed(t)
	edges := shadowEdges(t, e.N)
	shadowRefuse(t, e.N, seed)

	priv, err := shadowsim.Identity(seed, e.Index)
	require.NoError(t, err)
	// quic-go's default initial window is process-global and read when connections are made, so
	// the knob (the fork's; loud without it) is applied before the host exists, as the driver does.
	cell.ApplyInitialCWND(t)
	h, err := shadowsim.NewHost(priv, e.Transport, e.IP(e.Index), e.Port)
	require.NoError(t, err)
	defer h.Close()
	warmBytes := cell.WarmupBytes(t)
	if warmBytes > 0 {
		// Every node reads and discards what its peers push at the warm instant.
		h.SetStreamHandler(cell.WarmupProtocol, func(s p2pnet.Stream) {
			_, _ = io.Copy(io.Discard, s)
			_ = s.Close()
		})
	}
	tracer := trace.NewRecordingTracer()
	if cell.DiffusionCurves() {
		tracer.TrackAnnounce()
	}

	// The option order is the harness's (network.New, then the driver): signing off, the
	// production configuration, the study's substrate options, then this node's own -- the
	// tracer, request observation, the id function and the arm's options, as the driver hands
	// them per node.
	subOpts, perNode := cell.InstrumentedSubstrateOpts(t, e.N, cell.MeshLinksLogged(t, e.N, network.DefaultRate), nil, func(i int) []pubsub.Option {
		opts := []pubsub.Option{pubsub.WithRawTracer(tracer), cell.Instruments.ObserveRequests()}
		opts = append(opts, cell.StructuredIDOpts()...)
		return append(opts, v.PubsubOpts(t, i)...)
	})
	opts := []pubsub.Option{
		pubsub.WithMessageSigning(false),
		pubsub.WithStrictSignatureVerification(false),
	}
	opts = append(opts, gossipsub.ProductionOpts()...)
	opts = append(opts, subOpts...)
	opts = append(opts, perNode(e.Index)...)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ps, err := pubsub.NewGossipSub(ctx, h, opts...)
	require.NoError(t, err)
	t.Logf("node %d/%d %s %s listening on %v", e.Index, e.N, e.Transport, sc.arm.Name, h.Addrs())

	// Dial the edges this node owns (the lower index dials, as the harness's edge order does),
	// all at once, retrying while the far end is still coming up. Every dial is finished before
	// the subscription goes out, as in the harness, where every edge is up before any node joins.
	shadowsim.SleepUntil(start.Add(e.DialAt))
	pairs := make([][2]int, len(edges))
	for i, ed := range edges {
		pairs[i] = [2]int{ed.A, ed.B}
	}
	peerOf := func(j int) (peer.AddrInfo, error) {
		return shadowsim.AddrInfo(seed, e.Transport, e.IP(j), e.Port, j)
	}
	// The deadline is the cell's, not a constant: a real host sets up a few hundred connection
	// endpoints per second, so a large mesh needs longer than the 30s default.
	require.NoError(t, shadowsim.DialEdges(ctx, h, e.Index, pairs, peerOf, e.DialTimeout, e.DialSlots))
	t.Logf("node %d: %d connections up at %.3fs", e.Index, len(h.Network().Peers()), shadowsim.SimSeconds(time.Now()))

	shadowsim.SleepUntil(start.Add(e.SubscribeAt))
	run := sc.join(t, ps, h.ID(), e.Index, seed)
	defer run.cancel()

	// Receivers watch from subscription on: completion is dated from the publish instant, which
	// every node knows in advance. The publisher only drains its own subscriptions.
	var compAt atomic.Int64
	var completed atomic.Bool
	run.watch(ctx, func() {
		compAt.Store(int64(time.Since(e.PublishAt)))
		completed.Store(true)
	})

	// The link-level warm-up, cell's (internal/cell/warmup.go): at the warm instant every
	// node pushes the bytes down each of its connections, one peer at a time in a per-node
	// rotation, then idles until the publish so the links drain. Neither stack shrinks its
	// window over the idle gap (quic-go by design; Shadow's Reno only on a timeout). The
	// self-check goes into the record's extras: links warmed, elapsed, the second-half rate, and
	// whether the warm-up ran into the drain before the publish.
	var warmExtra map[string]int64
	if warmBytes > 0 {
		if e.WarmAt.IsZero() {
			t.Fatal("SEGMENT_WARMUP_BYTES needs SHADOW_WARM_AT (the generator's --warm-lead)")
		}
		shadowsim.SleepUntil(e.WarmAt)
		buf := make([]byte, cell.WarmupChunk)
		for i := range buf {
			buf[i] = byte(i * 31)
		}
		ws := cell.WarmupStats{Bytes: warmBytes}
		w0 := time.Now()
		peers := h.Network().Peers()
		for k := range peers {
			p := peers[(k+e.Index)%len(peers)]
			first, second, ok := cell.WarmOnePeer(ctx, h, p, buf, warmBytes)
			if !ok {
				continue
			}
			ws.Links++
			ws.FirstHalf += first
			ws.SecondHalf += second
		}
		ws.Elapsed = time.Since(w0)
		overrun := time.Now().Add(cell.WarmupDrain).After(e.PublishAt)
		note := ""
		if overrun {
			note = " (OVERRUN: not drained before the publish)"
		}
		t.Logf("node %d: transport warm-up %d links x %dKiB, first half %.1f Mbps, second half %.1f Mbps, %v%s",
			e.Index, ws.Links, warmBytes>>10, ws.FirstHalfRate()/1e6, ws.SecondHalfRate()/1e6, ws.Elapsed, note)
		warmExtra = map[string]int64{"warm_links": int64(ws.Links), "warm_ms": ws.Elapsed.Milliseconds(),
			"warm_bps2": int64(ws.SecondHalfRate()), "warm_overrun": map[bool]int64{true: 1}[overrun]}
	}

	shadowsim.SleepUntil(e.PublishAt)
	meshAtPublish := tracer.MeshPeers()
	peersAtPublish := len(h.Network().Peers())
	if e.Index == 0 {
		require.NoError(t, run.publish(ctx, t))
		t.Logf("published %s: %d messages, %d bytes, complete at %d", sc.arm.Name, len(sc.arm.Msgs), sc.arm.Total, sc.arm.CompleteAt())
	}

	// Sample the counters on the simulated clock until the end of the hold.
	var snaps []shadowsim.Snapshot
	for k := 1; ; k++ {
		at := e.PublishAt.Add(time.Duration(k) * snapshotInterval)
		if at.After(e.PublishAt.Add(e.Hold)) {
			break
		}
		shadowsim.SleepUntil(at)
		snaps = append(snaps, snapshot(tracer, time.Since(e.PublishAt)))
	}
	shadowsim.SleepUntil(e.PublishAt.Add(e.Hold))
	end := time.Now()
	dups, rejects, rx, tx := tracer.Counts()
	// The segments of the partial-messages variant ride the partial-message extension, which the
	// message counters do not see; the byte totals include them so rx/node and the publisher's bytes mean the same
	// on every variant, and the split is kept in the extras.
	prx, ptx, _, _ := tracer.PartialCounts()
	// Payload and bitmap signalling both go into the wire total -- every byte crossed the
	// link -- but they are carried out separately in the extras, because the copies figure is
	// payload and the signalling is this variant's control cost. Summed into one counter they
	// put the partial-messages variant on a different basis from the shared-topic variant, whose control bytes have
	// always been reported apart from its copies.
	mrx, mtx, _, _ := tracer.PartialMetaCounts()
	rx, tx = rx+prx+mrx, tx+ptx+mtx
	c := tracer.ControlSeen()
	dropped, undeliverable := tracer.Losses()
	var wire cell.WireForm
	if w, ok := sc.v.(cell.WireFormer); ok {
		wire = w.WireForm()
	}
	st := shadowsim.Stat{
		Index: e.Index, Transport: e.Transport, Arm: sc.label, ArmName: sc.arm.Name,
		ArmMsgs: wire.Msgs, ArmNeed: wire.Need, ArmTotalBytes: wire.Total, UnitBytes: wire.Unit, IDBytes: wire.IDBytes,
		Completed: completed.Load(), CompS: float64(compAt.Load()) / 1e9,
		MeshAtPublish: meshAtPublish, PeersAtPublish: peersAtPublish, MeshAtEnd: tracer.MeshPeers(),
		Dups: dups, Rejects: rejects, RxBytes: rx, TxBytes: tx,
		CtrlRx: c.BytesRecv, CtrlTx: c.BytesSent,
		IhaveSent: c.IhaveSent, IhaveRecv: c.IhaveRecv, IwantSent: c.IwantSent, IwantRecv: c.IwantRecv,
		IwantIdsSent: c.IwantIdsSent, IwantIdsRecv: c.IwantIdsRecv, IdwSent: c.IdontwantSent, IdwRecv: c.IdontwantRecv,
		GraftSent: c.GraftSent, PruneSent: c.PruneSent,
		DroppedRPCs: dropped, Undeliverable: undeliverable,
		StartS: shadowsim.SimSeconds(start), PublishS: shadowsim.SimSeconds(e.PublishAt), EndS: shadowsim.SimSeconds(end),
		Snapshots: snaps,
	}
	st.Declined = sc.declined(e.Index)
	if cell.DiffusionCurves() {
		st.FirstGotS, st.FirstHeardS = diag.SegmentDiffusion(tracer, sc.arm.Known, sc.arm.Msgs, sc.arm.IDs(), e.PublishAt)
	}
	if run.extra != nil {
		st.Extra = run.extra()
	}
	if prx+ptx+mrx+mtx > 0 {
		if st.Extra == nil {
			st.Extra = map[string]int64{}
		}
		st.Extra["partial_rx"], st.Extra["partial_tx"] = int64(prx), int64(ptx)
		st.Extra["partial_meta_rx"], st.Extra["partial_meta_tx"] = int64(mrx), int64(mtx)
	}
	if warmExtra != nil {
		if st.Extra == nil {
			st.Extra = map[string]int64{}
		}
		for k, v := range warmExtra {
			st.Extra[k] = v
		}
	}
	require.NoError(t, st.Write(os.Stdout))
}

// TestShadowExport writes the cell's topology for gen_shadow.py: the graph (for the record;
// the nodes dial it themselves), the per-node access links and the one-way latency between every
// pair, all from the harness's own generators at the cell's seed.
func TestShadowExport(t *testing.T) {
	path := scenario.Getenv("SHADOW_EXPORT")
	if path == "" {
		t.Skip("SHADOW_EXPORT=<file> writes the cell's topology for the Shadow generator")
	}
	n := shadowN(t)
	top := shadowsim.Topology{N: n, Seed: cell.MeshGraphSeed(t), Model: scenario.Getenv("SEGMENT_LATENCY_MODEL")}
	if scenario.Getenv(shadowsim.EnvEdges) == "" {
		top.Degree = cell.ConnectivityDegree(t, n)
	}
	for _, ed := range shadowEdges(t, n) {
		top.Edges = append(top.Edges, [2]int{ed.A, ed.B})
	}
	for _, l := range cell.MeshLinksLogged(t, n, network.DefaultRate) {
		for range l.Count {
			top.UpBps = append(top.UpBps, l.LinkSettings.Uplink.BitsPerSecond)
			top.DownBps = append(top.DownBps, l.LinkSettings.Downlink.BitsPerSecond)
		}
	}
	require.Equal(t, n, len(top.UpBps), "link groups cover every node")
	pair := func(i, j int) time.Duration { return network.DefaultLatency }
	switch top.Model {
	case "", "uniform":
		top.Model = "uniform"
	case "geo":
		var summary string
		_, summary, pair = network.GeoLatencyPair(t, top.Seed, n)
		t.Logf("latency model geo: %s", summary)
	default:
		t.Fatalf("bad SEGMENT_LATENCY_MODEL %q", top.Model)
	}
	top.SetLatency(pair)
	top.SetIPs(scenario.Getenv(shadowsim.EnvIPPrefix))
	require.NoError(t, top.Write(path))
	t.Logf("wrote %s: %d nodes, %d edges, degree %d, %s latency", path, n, len(top.Edges), top.Degree, top.Model)
}
