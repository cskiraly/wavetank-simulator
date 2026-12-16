// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package trace_test

// The recorded counts on fixed events. These tests feed the routers' instruments and the recording tracers fixed
// sequences of RawTracer events and compare what their readers return with testdata/trace/*.golden, byte for byte.
// They were written before the instruments and the aggregation moved to internal/trace, and they pin what the
// readers gave before the move.
//
// go test -run '^TestTraceGolden' ./internal/trace -update-goldens writes the files afresh.
//
// A test cannot set the sender of an RPC (pubsub.RPC's from is unexported), so every RPC that RecvRPC sees comes
// from the empty peer ID; the scripts ask and answer through that peer where an ask must match a write.

import (
	"fmt"
	"sort"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/golden"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
)

func goldenPeers[V any](m map[peer.ID]V) []peer.ID {
	ps := make([]peer.ID, 0, len(m))
	for p := range m {
		ps = append(ps, p)
	}
	sort.Slice(ps, func(i, j int) bool { return ps[i] < ps[j] })
	return ps
}

func goldenSince(t0 time.Time, ts []time.Time) []time.Duration {
	out := make([]time.Duration, len(ts))
	for i, t := range ts {
		out[i] = t.Sub(t0)
	}
	return out
}

// dumpInstruments writes everything the readers return for the instruments stored under key.
func dumpInstruments(b *strings.Builder, label string, key *pubsub.PubSub, t0 time.Time) {
	fmt.Fprintf(b, "== %s at %v\n", label, time.Since(t0))
	fmt.Fprintf(b, "upload %+v\n", cell.UploadStatsOf(key))
	to := cell.InstrumentsFor(key).PushFramesTo()
	fmt.Fprint(b, "push frames to:")
	for _, p := range goldenPeers(to) {
		fmt.Fprintf(b, " %q=%d", string(p), to[p])
	}
	per := cell.InstrumentsFor(key).PushPerFrame()
	ids := make([]string, 0, len(per))
	for id := range per {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	fmt.Fprint(b, "\npushes per frame:")
	for _, id := range ids {
		fmt.Fprintf(b, " %s=%d", id, per[id])
	}
	ih, push, ans := cell.InstrumentsFor(key).UploadTimes()
	fmt.Fprintf(b, "\ntimes: ihave %v push %v answer %v\n", goldenSince(t0, ih), goldenSince(t0, push),
		goldenSince(t0, ans))
	all, mesh := cell.InstrumentsFor(key).AsksReceived()
	fmt.Fprintf(b, "asks received %d, from the mesh %d; read whole %d bytes\n", all, mesh, cell.InstrumentsFor(key).WholeBytes())
	out := cell.InstrumentsFor(key).Outbound()
	for _, p := range goldenPeers(out) {
		fmt.Fprintf(b, "outbound %q %+v\n", string(p), out[p])
	}
	l := cell.InstrumentsFor(key).Requests()
	if l == nil {
		fmt.Fprintln(b, "ledger off")
		return
	}
	sort.Slice(l.Records, func(i, j int) bool { return l.Records[i].ID < l.Records[j].ID })
	fmt.Fprintf(b, "ledger: %d records, unasked %d\n", len(l.Records), l.Unasked)
	for _, r := range l.Records {
		arrived := "-"
		if !r.Arrived.IsZero() {
			arrived = r.Arrived.Sub(t0).String()
		}
		fmt.Fprintf(b, "  %s: arrived %s from %q solicited %v dups %d; asks", r.ID, arrived, string(r.From), r.Solicited,
			r.Dups)
		for _, a := range r.Asks {
			fmt.Fprintf(b, " (%q at %v dropped %v)", string(a.Peer), a.At.Sub(t0), a.Dropped)
		}
		fmt.Fprintln(b)
	}
}

// TestTraceGoldenInstruments pins the instruments' readers after a fixed script of events on three nodes, inside a
// bubble so that the times are virtual: a plain router with the ledger on (pushes, answers, the split's bound B by
// both orders of queue and writer, control writes, a dropped ask, solicited and unsolicited arrivals, duplicates,
// the settle events, the mesh, a closed stream, two heartbeats, and a reset); a router whose hooks claim a topic
// (offers and asks handed back, an ask filtered by the offers, the claimed topic skipped); and a router with the
// ledger off. The announce line over the three nodes' heartbeats and the registry by node index close it.
func TestTraceGoldenInstruments(t *testing.T) {
	var b strings.Builder
	synctest.Test(t, func(t *testing.T) {
		t0 := time.Now()
		step := func() { time.Sleep(time.Millisecond) }
		tid := func(m *pb.Message) string { return string(m.Data) }
		cell.Instruments.Rate().Reset()
		defer cell.Instruments.Rate().Reset()
		var keys []*pubsub.PubSub
		defer func() {
			for _, k := range keys {
				cell.Instruments.Delete(k)
			}
		}()
		install := func(in *trace.Instruments) *pubsub.PubSub {
			k := new(pubsub.PubSub)
			cell.Instruments.Store(k, in)
			keys = append(keys, k)
			return k
		}
		const me, p1 = peer.ID(""), peer.ID("p1")

		// A: a plain router, the ledger on.
		a := trace.NewInstruments(tid, cell.Instruments.Rate())
		ka := install(a)
		if err := cell.Instruments.ObserveRequests()(ka); err != nil {
			t.Fatal(err)
		}
		a.OnNewOutboundStream(me, "")
		a.OnNewOutboundStream(p1, "")
		a.Graft(p1, "t")
		dumpInstruments(&b, "A, streams open", ka, t0)
		step()
		a.RecvRPC(golden.Control(&pb.ControlMessage{Ihave: golden.IHave("t", "h1", "h2")}))
		a.RecvRPC(golden.Control(&pb.ControlMessage{Iwant: golden.IWant("m1", "m2")}))
		answer := golden.Frames("t", "m1")
		a.SendRPC(answer, me)
		step()
		a.SendRPCCompleted(answer, me, 2*time.Millisecond)
		push := golden.Frames("t", "m3")
		a.SendRPC(push, p1)
		a.SendRPCCompleted(push, p1, 0)
		dumpInstruments(&b, "A, an answer and a push", ka, t0)
		step()
		// B by the queue first: the ask is no longer being handled when the frame is queued.
		a.RecvRPC(golden.Control(&pb.ControlMessage{Iwant: golden.IWant("m4")}))
		a.RecvRPC(golden.Frames("u", "x1"))
		late := golden.Frames("t", "m4", "m2")
		a.SendRPC(late, me)
		a.SendRPCCompleted(late, me, time.Millisecond)
		// The writer first, as an answer and as a push.
		a.RecvRPC(golden.Control(&pb.ControlMessage{Iwant: golden.IWant("m5")}))
		early := golden.Frames("t", "m5")
		a.SendRPCCompleted(early, me, 0)
		a.SendRPC(early, me)
		a.RecvRPC(golden.Control(&pb.ControlMessage{}))
		early2 := golden.Frames("t", "m6", "m7")
		a.SendRPCCompleted(early2, p1, 3*time.Millisecond)
		a.SendRPC(early2, p1)
		dumpInstruments(&b, "A, the bound", ka, t0)
		step()
		topic := "t"
		ctl := golden.Control(&pb.ControlMessage{Ihave: golden.IHave("t", "h3"), Iwant: golden.IWant("r1"),
			Idontwant: []*pb.ControlIDontWant{{MessageIDs: []string{"d1", "d2"}}},
			Graft:     []*pb.ControlGraft{{TopicID: &topic}}, Prune: []*pb.ControlPrune{{TopicID: &topic}}})
		a.SendRPC(ctl, p1)
		step()
		a.SendRPCCompleted(ctl, p1, time.Millisecond)
		a.DropRPC(golden.Control(&pb.ControlMessage{Iwant: golden.IWant("r2")}), p1)
		ask := golden.Control(&pb.ControlMessage{Iwant: golden.IWant("r3")})
		a.SendRPC(ask, me)
		a.SendRPCCompleted(ask, me, 0)
		step()
		a.RecvRPC(golden.Frames("t", "r1"))
		a.ValidateMessage(golden.Delivered("r1", "t", me))
		a.RecvRPC(golden.Frames("t", "r1"))
		a.RecvRPC(golden.Frames("t", "r3"))
		step()
		a.DeliverMessage(golden.Delivered("r3", "t", me))
		a.RecvRPC(golden.Frames("t", "r3"))
		a.DuplicateMessage(golden.Delivered("r3", "t", me))
		a.RecvRPC(golden.Frames("t", "u1"))
		a.DeliverMessage(golden.Delivered("own1", "t", p1))
		a.RejectMessage(golden.Delivered("rj1", "t", me), pubsub.RejectValidationFailed)
		a.RejectMessage(golden.Delivered("rj2", "t", me), pubsub.RejectMissingSignature)
		a.RecvRPC(golden.Frames("t", "rj2"))
		dumpInstruments(&b, "A, the ledger", ka, t0)
		step()
		a.Graft(me, "t")
		a.RecvRPC(golden.Control(&pb.ControlMessage{Iwant: golden.IWant("m8", "m9")}))
		a.Prune(me, "t")
		a.RecvRPC(golden.Control(&pb.ControlMessage{Iwant: golden.IWant("m10")}))
		a.OnClosedOutboundStream(p1)
		(&trace.InstrumentHooks{In: a}).Heartbeat()
		a.RecvRPC(golden.Control(&pb.ControlMessage{Ihave: golden.IHave("t", "h4")}))
		a.Beat()
		a.Beat()
		dumpInstruments(&b, "A, the mesh and the heartbeats", ka, t0)
		step()
		cell.InstrumentsFor(ka).ResetUpload()
		dumpInstruments(&b, "A, reset", ka, t0)
		again := golden.Frames("t", "m3")
		a.SendRPC(again, me)
		a.SendRPCCompleted(again, me, 0)
		dumpInstruments(&b, "A, a push after the reset", ka, t0)

		// B: a router whose hooks claim the topic "c"; the ledger on.
		h := trace.NewInstruments(tid, cell.Instruments.Rate())
		kh := install(h)
		if err := cell.Instruments.ObserveRequests()(kh); err != nil {
			t.Fatal(err)
		}
		h.HookedBy(func(topic string) bool { return topic == "c" })
		h.Graft(p1, "t")
		step()
		h.RecvRPC(golden.Control(&pb.ControlMessage{Ihave: golden.IHave("t", "o9"), Iwant: golden.IWant("a9")}))
		h.OffersLeft(p1, golden.IHave("t", "o1", "o2"))
		h.AsksLeft(p1, golden.IWant("a1"))
		h.SendRPC(golden.Control(&pb.ControlMessage{Iwant: golden.IWant("o1", "o3")}), p1)
		h.DropRPC(golden.Control(&pb.ControlMessage{Iwant: golden.IWant("o2", "o4")}), p1)
		step()
		h.RecvRPC(golden.Frames("t", "o1"))
		h.RecvRPC(golden.Frames("c", "c1"))
		h.DeliverMessage(golden.Delivered("c2", "c", p1))
		ans := golden.Frames("t", "a1")
		h.SendRPC(ans, p1)
		h.SendRPCCompleted(ans, p1, 0)
		h.OffersLeft(p1, nil)
		h.AsksLeft(p1, nil)
		h.Beat()
		dumpInstruments(&b, "B, hooked", kh, t0)

		// C: a plain router, the ledger off.
		c := trace.NewInstruments(tid, cell.Instruments.Rate())
		kc := install(c)
		c.RecvRPC(golden.Frames("t", "n1"))
		c.SendRPC(golden.Control(&pb.ControlMessage{Iwant: golden.IWant("n2")}), p1)
		c.DropRPC(golden.Control(&pb.ControlMessage{Iwant: golden.IWant("n3")}), p1)
		c.DeliverMessage(golden.Delivered("n1", "t", me))
		c.RecvRPC(golden.Control(&pb.ControlMessage{Ihave: golden.IHave("t", "n4"), Iwant: golden.IWant("n5")}))
		c.Beat()
		dumpInstruments(&b, "C, the ledger off", kc, t0)

		fmt.Fprintf(&b, "== announce over the three\n%s\n", cell.AnnounceLine(cell.Instruments.Rate()))
		var reg trace.AnnounceRate
		reg.Register(3, a)
		reg.Register(5, h)
		reg.Register(3, c)
		fmt.Fprintf(&b, "registry: 3 is C %v, 5 is B %v, 4 is none %v\n", reg.Node(3) == c, reg.Node(5) == h,
			reg.Node(4) == nil)
	})
	golden.Check(t, "trace", "instruments", b.String())
}

// TestTraceGoldenSum pins the sum of three recording tracers' counts (cell.AggregateTracers): a publisher that sends
// frames, control and partial messages and drops an RPC; a receiver that takes frames, control, a duplicate, an
// undeliverable message and partial metadata, and sends an IDONTWANT; and a node that saw nothing. It sums them
// once with node 0 as the publisher and once with node 1.
func TestTraceGoldenSum(t *testing.T) {
	topic, row := "t", "data_row_1"
	pub := trace.NewRecordingTracer()
	pub.SendRPC(golden.Frames("t", strings.Repeat("a", 100), strings.Repeat("b", 50)), "p1")
	pub.SendRPC(golden.Control(&pb.ControlMessage{Ihave: golden.IHave("t", "h1", "h2"),
		Graft: []*pb.ControlGraft{{TopicID: &topic}}, Prune: []*pb.ControlPrune{{TopicID: &topic}}}), "p1")
	pub.SendRPC(&pubsub.RPC{RPC: pb.RPC{Partial: &pb.PartialMessagesExtension{TopicID: &row,
		PartialMessage: make([]byte, 40), PartsMetadata: make([]byte, 4)}}}, "p1")
	pub.DropRPC(golden.Frames("t", "z"), "p2")
	pub.Graft("p1", "t")
	pub.Graft("p2", "t")
	pub.Graft("p1", "u")
	pub.Prune("p2", "t")

	recv := trace.NewRecordingTracer()
	recv.RecvRPC(golden.Frames("t", strings.Repeat("a", 100)))
	recv.RecvRPC(golden.Control(&pb.ControlMessage{Iwant: golden.IWant("w1", "w2", "w3"),
		Idontwant: []*pb.ControlIDontWant{{MessageIDs: []string{"d1"}}, {MessageIDs: []string{"d2"}}}}))
	recv.DuplicateMessage(golden.Delivered(strings.Repeat("a", 100), "t", "p0"))
	recv.UndeliverableMessage(golden.Delivered("x", "t", "p0"))
	recv.RecvRPC(&pubsub.RPC{RPC: pb.RPC{Partial: &pb.PartialMessagesExtension{TopicID: &row,
		PartsMetadata: make([]byte, 6)}}})
	recv.RecvRPC(&pubsub.RPC{RPC: pb.RPC{Partial: &pb.PartialMessagesExtension{TopicID: &row,
		PartialMessage: make([]byte, 40)}}})
	recv.SendRPC(golden.Control(&pb.ControlMessage{Idontwant: []*pb.ControlIDontWant{{MessageIDs: []string{"d3"}}}}),
		"p0")
	recv.Graft("p0", "t")

	tracers := []*trace.RecordingTracer{pub, recv, trace.NewRecordingTracer()}
	var b strings.Builder
	for _, p := range []int{0, 1} {
		s := cell.DiffusionStats{N: len(tracers), Pub: p}
		cell.AggregateTracers(tracers, &s)
		fmt.Fprintf(&b, "publisher %d: drops %d dups %d rx %d tx %d idw sent %d recv %d ctrl rx %d mesh slots %d\n",
			p, s.Drops, s.Dups, s.RxBytes, s.TxBytes, s.IDontWantSent, s.IDontWantRecv, s.CtrlRx, s.MeshSlots)
		fmt.Fprintf(&b, "  partial rx %d tx %d rpcs %d tx rpcs %d meta rx %d tx %d\n", s.PartialRx, s.PartialTx,
			s.PartialRPCs, s.PartialTxRPCs, s.PartialMetaRx, s.PartialMetaTx)
		fmt.Fprintf(&b, "  publisher control %+v tx %d partial tx %d\n", s.PubControl, s.PublisherTx,
			s.PartialPublisherTx)
	}
	golden.Check(t, "trace", "sum", b.String())
}
