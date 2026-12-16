// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package diag_test

// The diagnostics' readers on fixed inputs, which no other golden pins: the ask tracer and its line, the pull tracer
// with its knob, its line and the events it writes, the segment ids and the per-segment diffusion curves with the
// file they are written to, the peer traces (their events, the summary and an edge, pubsub's log lines and the
// outbound streams), and the topology dump's regions and uplinks. Each tracer is fed a fixed script of RawTracer
// events inside a bubble, so that its times are virtual. What needs a running network is left to the smoke cells:
// the mesh and topology dumps' files, a connection's direction and RTT, and the heap profile, whose sizes vary from
// run to run.
//
// go test -run '^TestDiagGolden' ./internal/diag -update-goldens writes the file afresh.

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/consensus"
	"github.com/cskiraly/wavetank-simulator/internal/diag"
	"github.com/cskiraly/wavetank-simulator/internal/golden"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	p2pnet "github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
	"github.com/marcopolo/simnet"
)

// diagGoldenHost is a host as the peer traces read it: an ID and the peers its network is connected to.
type diagGoldenHost struct {
	host.Host
	id  peer.ID
	net diagGoldenNet
}

func (h diagGoldenHost) ID() peer.ID             { return h.id }
func (h diagGoldenHost) Network() p2pnet.Network { return h.net }

type diagGoldenNet struct {
	p2pnet.Network
	peers []peer.ID
}

func (n diagGoldenNet) Peers() []peer.ID { return n.peers }

// diagFrames is an RPC that carries the arm's frames at the given indices.
func diagFrames(arm cell.WireArm, idx ...int) *pubsub.RPC {
	topic := workload.Topic()
	rpc := &pubsub.RPC{}
	for _, i := range idx {
		rpc.Publish = append(rpc.Publish, &pb.Message{Data: arm.Msgs[i], Topic: &topic})
	}
	return rpc
}

// diagHexIDs is each id in hex, one a line.
func diagHexIDs(b *strings.Builder, label string, ids []string) {
	fmt.Fprintf(b, "%s: %d ids\n", label, len(ids))
	for i, id := range ids {
		fmt.Fprintf(b, "  %d: %x\n", i, id)
	}
}

// TestDiagGolden pins the diagnostics' readers on fixed inputs (the file's head says which).
func TestDiagGolden(t *testing.T) {
	var b strings.Builder
	dir := t.TempDir()
	pullOut := filepath.Join(dir, "pull.tsv")
	diffOut := filepath.Join(dir, "diff.json")
	t.Setenv("SEGMENT_STRUCTURED_IDS", "1")
	t.Setenv("SEGMENT_PULL_TRACE", "")
	t.Setenv("SEGMENT_PULL_TRACE_OUT", "")
	t.Setenv("SMSG_PEER_TRACE", "")

	// The arms: 4 KiB in frames of 1 KiB, and a second message's in another group.
	arm := cell.SegmentedArmPrefixed(t, network.MainnetLikePayload(4<<10, 7), 1<<10, consensus.Slot(2048), true)
	other := cell.SegmentedArmPrefixed(t, network.MainnetLikePayload(4<<10, 8), 1<<10, consensus.Slot(2049), true)
	ids, otherIDs := arm.IDs(), other.IDs()
	fmt.Fprintf(&b, "== segmentIDs\narm: %d frames, completes at %d\n", len(arm.Msgs), arm.CompleteAt())
	diagHexIDs(&b, "structured", ids)
	diagHexIDs(&b, "the other group's", otherIDs)
	t.Setenv("SEGMENT_STRUCTURED_IDS", "")
	diagHexIDs(&b, "content-hash (SEGMENT_STRUCTURED_IDS unset)", arm.IDs())
	t.Setenv("SEGMENT_STRUCTURED_IDS", "1")

	const me, p1 = peer.ID(""), peer.ID("p1")
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		step := func(ms int) { time.Sleep(time.Duration(ms) * time.Millisecond) }

		// The ask tracer. A test cannot set an RPC's sender, so every ask comes from the empty peer.
		b.WriteString("== ask tracer\n")
		a := diag.NewAskTracer()
		a.RecvRPC(golden.Control(&pb.ControlMessage{Iwant: golden.IWant(ids[0])})) // before SetMessage: not logged
		a.SetMessage(arm.Known, ids)
		a.SendRPC(diagFrames(arm, 0, 1), me) // frames 0 and 1 queued to the asker
		a.SendRPC(nil, me)
		a.SendRPC(golden.Frames(workload.Topic(), "not a frame"), me)
		step(5)
		a.RecvRPC(golden.Control(&pb.ControlMessage{Iwant: golden.IWant(ids[0], ids[2], otherIDs[0], "not an id")}))
		step(5)
		a.RecvRPC(golden.Control(&pb.ControlMessage{Iwant: golden.IWant(ids[0])})) // a repeat, queued
		a.RecvRPC(golden.Control(&pb.ControlMessage{Ihave: golden.IHave(workload.Topic(), ids[3])}))
		a.RecvRPC(nil)
		a.Mu.Lock()
		for i, e := range a.Asks {
			fmt.Fprintf(&b, "ask %d: from %q at %v byIndex %v current %v repeat %v queued %v\n", i, string(e.From),
				e.At.Sub(start), e.ByIndex, e.Current, e.Repeat, e.Queued)
		}
		a.Mu.Unlock()
		tracers := []*trace.RecordingTracer{trace.NewRecordingTracer(), trace.NewRecordingTracer()}
		tracers[0].Graft(me, workload.Topic())
		idx := map[peer.ID]int{me: 1}
		compAt := []time.Duration{0, 7 * time.Millisecond}
		ats := []*diag.AskTracer{a, nil}
		b.WriteString(diag.AskLine("publisher", []int{0}, ats, tracers, idx, compAt, start) + "\n")
		b.WriteString(diag.AskLine("relays", []int{1}, ats, tracers, idx, compAt, start) + "\n")
		b.WriteString(diag.AskLine("none", nil, ats, tracers, idx, compAt, start) + "\n")
		tracers[0].Prune(me, workload.Topic())
		b.WriteString(diag.AskLine("publisher, out of mesh", []int{0, 1}, ats, tracers, idx, compAt, start) + "\n")

		// The pull tracer.
		b.WriteString("== pull tracer\n")
		pt, quiet := &diag.PullTracer{}, &diag.PullTracer{}
		pt.RecvRPC(golden.Control(&pb.ControlMessage{Ihave: golden.IHave(workload.Topic(), ids[0])})) // no group yet
		pt.SetMessage(arm.Known, ids)
		quiet.SetMessage(arm.Known, ids)
		step(1)
		pt.RecvRPC(golden.Control(&pb.ControlMessage{Ihave: golden.IHave(workload.Topic(), ids[0], ids[1], otherIDs[0])}))
		step(2)
		pt.SendRPC(golden.Control(&pb.ControlMessage{Iwant: golden.IWant(ids[1], otherIDs[1])}), p1)
		pt.SendRPC(nil, p1)
		step(3)
		pt.RecvRPC(diagFrames(arm, 1))
		pt.RecvRPC(golden.Control(&pb.ControlMessage{Iwant: golden.IWant(ids[3])}))
		step(4)
		pt.SendRPC(diagFrames(arm, 1), p1)
		pt.SendRPC(golden.Control(&pb.ControlMessage{Iwant: golden.IWant(ids[2])}), me)
		pt.RecvRPC(diagFrames(other, 0))
		pt.RecvRPC(nil)
		t.Setenv("SEGMENT_PULL_TRACE", "5,3")
		t.Setenv("SEGMENT_PULL_TRACE_OUT", pullOut)
		nodes := diag.PullTraceNodes(t)
		var ns []int
		for n := range nodes {
			ns = append(ns, n)
		}
		sort.Ints(ns)
		fmt.Fprintf(&b, "pullTraceNodes(5,3): %v\n", ns)
		for _, l := range diag.PullTraceReport(t, map[int]*diag.PullTracer{3: pt, 5: quiet}, []peer.ID{me, p1}, start, arm.CompleteAt()) {
			b.WriteString(l + "\n")
		}
		out, err := os.ReadFile(pullOut)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&b, "SEGMENT_PULL_TRACE_OUT:\n%s", out)
		t.Setenv("SEGMENT_PULL_TRACE", "")
		fmt.Fprintf(&b, "pullTraceNodes(unset) is nil: %v\n", diag.PullTraceNodes(t) == nil)

		// The diffusion curves: frame 1 delivered at 3 ms and asked for after; frame 2 offered at 5 ms and never
		// held; frame 0 named by an IDONTWANT at 6 ms and delivered at 8 ms; frame 3 never seen.
		b.WriteString("== diffusion curves\n")
		publishAt := time.Now()
		rt, plain := trace.NewRecordingTracer(), trace.NewRecordingTracer()
		rt.TrackAnnounce()
		step(3)
		for _, r := range []*trace.RecordingTracer{rt, plain} {
			r.DeliverMessage(&pubsub.Message{Message: diagFrames(arm, 1).Publish[0], ReceivedFrom: p1})
		}
		step(2)
		ctl := golden.Control(&pb.ControlMessage{Ihave: golden.IHave(workload.Topic(), ids[2]), Iwant: golden.IWant(ids[1])})
		rt.RecvRPC(ctl)
		plain.RecvRPC(ctl)
		step(1)
		dw := golden.Control(&pb.ControlMessage{Idontwant: []*pb.ControlIDontWant{{MessageIDs: []string{ids[0]}}}})
		rt.RecvRPC(dw)
		plain.RecvRPC(dw)
		step(2)
		rt.DeliverMessage(&pubsub.Message{Message: diagFrames(arm, 0).Publish[0], ReceivedFrom: p1})
		rt.DeliverMessage(&pubsub.Message{Message: diagFrames(other, 0).Publish[0], ReceivedFrom: p1})
		got, heard := diag.SegmentDiffusion(rt, arm.Known, arm.Msgs, ids, publishAt)
		fmt.Fprintf(&b, "tracked: got %v heard %v\n", got, heard)
		got2, heard2 := diag.SegmentDiffusion(plain, arm.Known, arm.Msgs, ids, publishAt)
		fmt.Fprintf(&b, "not tracked: got %v heard %v\n", got2, heard2)
		got3, heard3 := diag.SegmentDiffusion(rt, nil, nil, nil, publishAt)
		fmt.Fprintf(&b, "empty arm: got %v (nil %v) heard %v (nil %v)\n", got3, got3 == nil, heard3, heard3 == nil)
		t.Setenv("SEGMENT_DIFFUSION_OUT", diffOut)
		fmt.Fprintf(&b, "diffusionOut is the knob: %v\n", diag.DiffusionOut() == diffOut)
		mx := diag.DiffusionMatrix{Arm: "phase", N: 2, Segments: len(arm.Msgs), Need: arm.CompleteAt(), Publisher: 0,
			FirstGot: [][]float64{{0, 0, 0, 0}, got}, Heard: [][]float64{{0, 0, 0, 0}, heard}}
		if err := diag.WriteDiffusionMatrix(diffOut, mx); err != nil {
			t.Fatal(err)
		}
		js, err := os.ReadFile(diffOut)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&b, "writeDiffusionMatrix: %s\n", js)
	})

	// The peer traces, in a bubble of their own.
	synctest.Test(t, func(t *testing.T) {
		step := func() { time.Sleep(time.Millisecond) }
		b.WriteString("== peer traces\n")
		fmt.Fprintf(&b, "newPeerTraces(unset) is nil: %v\n", diag.NewPeerTraces(t, 3) == nil)
		var off *diag.PeerTraces
		fmt.Fprintf(&b, "off: onHost nil %v, opts %d\n", off.OnHost() == nil, len(off.Opts(0)))
		t.Setenv("SMSG_PEER_TRACE", "1")
		pt := diag.NewPeerTraces(t, 3)
		fmt.Fprintf(&b, "newPeerTraces(1): %d nodes, opts %d\n", len(pt.Nodes), len(pt.Opts(0)))
		n0, n1, n2 := peer.ID("n0"), peer.ID("n1"), peer.ID("n2")
		for _, tr := range pt.Nodes {
			tr.Start = time.Now()
		}
		tr0, tr1 := pt.Nodes[0], pt.Nodes[1]
		st0, st1 := &diag.PeerStreamTracer{Tr: tr0}, &diag.PeerStreamTracer{Tr: tr1}
		h0 := &diag.PeerLogHandler{Tr: tr0}
		tr0.Add(n1, "connection opened", "outbound c1")
		tr1.Add(n0, "connection opened", "inbound c1")
		step()
		tr0.Add(n1, "connection opened", "outbound c2")
		tr0.Add(n2, "connection opened", "inbound c3")
		st0.OnNewOutboundStream(n1, "/meshsub/1.2.0")
		st1.OnNewOutboundStream(n0, "/meshsub/1.2.0")
		step()
		tr0.Add(n2, "identify failed", "stream reset")
		rec := slog.NewRecord(time.Time{}, slog.LevelDebug, "error opening new stream to peer", 0)
		rec.AddAttrs(slog.Any("peer", n2), slog.String("err", "boom"))
		if err := h0.Handle(context.Background(), rec); err != nil {
			t.Fatal(err)
		}
		drop := slog.NewRecord(time.Time{}, slog.LevelDebug, "a line about nothing kept", 0)
		drop.AddAttrs(slog.Any("peer", n1))
		if err := h0.Handle(context.Background(), drop); err != nil {
			t.Fatal(err)
		}
		step()
		st1.OnClosedOutboundStream(n0)
		hosts := []host.Host{
			diagGoldenHost{id: n0, net: diagGoldenNet{peers: []peer.ID{n1, n2}}},
			diagGoldenHost{id: n1, net: diagGoldenNet{peers: []peer.ID{n0}}},
			diagGoldenHost{id: n2, net: diagGoldenNet{}},
		}
		b.WriteString(pt.Summary(hosts) + "\n")
		b.WriteString(pt.Edge(0, 1, hosts) + "\n")
		b.WriteString(pt.Edge(1, 2, hosts) + "\n")
		fmt.Fprintf(&b, "peerIndex: n2 %d, unknown %d\n", diag.PeerIndex(map[peer.ID]int{n2: 2}, n2), diag.PeerIndex(nil, n2))

		// pubsub's logger: a peer given as a string is decoded, the rpc logger drops every line.
		priv, _, err := crypto.GenerateEd25519Key(bytes.NewReader(make([]byte, 64)))
		if err != nil {
			t.Fatal(err)
		}
		pid, err := peer.IDFromPrivateKey(priv)
		if err != nil {
			t.Fatal(err)
		}
		tr2 := pt.Nodes[2]
		h2 := &diag.PeerLogHandler{Tr: tr2}
		dead := slog.NewRecord(time.Time{}, slog.LevelDebug, "peer declared dead but still connected; respawning writer", 0)
		dead.AddAttrs(slog.String("peer", pid.String()))
		if err := h2.Handle(context.Background(), dead); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&b, "a peer as a string: %s about %s\n", pid, tr2.About(pid))
		rpcLog := h2.WithAttrs([]slog.Attr{slog.String("system", "pubsub/rpc")})
		other := h2.WithAttrs([]slog.Attr{slog.String("system", "pubsub")})
		fmt.Fprintf(&b, "Enabled: handler %v, rpc logger's %v; another system's handler is the same %v; WithGroup the same %v\n",
			h2.Enabled(context.Background(), slog.LevelDebug), rpcLog.Enabled(context.Background(), slog.LevelDebug),
			other == slog.Handler(h2), h2.WithGroup("g") == slog.Handler(h2))
	})

	// The topology dump's regions and uplinks.
	b.WriteString("== topology\n")
	fmt.Fprintf(&b, "no regions: %q\n", diag.CellGeo{}.RegionName(3))
	g := diag.CellGeo{Region: []int{4, 0, 3, 1, 2}}
	for i := range g.Region {
		fmt.Fprintf(&b, "region %d: %q\n", i, g.RegionName(i))
	}
	link := func(upMbps, count int) simlibp2p.NodeLinkSettingsAndCount {
		return simlibp2p.NodeLinkSettingsAndCount{
			LinkSettings: simnet.NodeBiDiLinkSettings{
				Downlink: simnet.LinkSettings{BitsPerSecond: 1000 * simlibp2p.OneMbps},
				Uplink:   simnet.LinkSettings{BitsPerSecond: upMbps * simlibp2p.OneMbps},
			},
			Count: count,
		}
	}
	fmt.Fprintf(&b, "nodeUplinks: %v\n", network.NodeUplinks([]simlibp2p.NodeLinkSettingsAndCount{link(10, 2), link(20, 0), link(50, 3)}))
	fmt.Fprintf(&b, "nodeUplinks(none): %v\n", network.NodeUplinks(nil))

	golden.Check(t, "diag", "diag", b.String())
}
