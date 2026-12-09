// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package harness

// The observation horizon and the upload lines (internal/cell's horizon.go, xcheck.go and upload.go). This test prints,
// on fixed inputs: the populations the horizon reports under the knob settings the studies' cells use and under those
// no cell runs (the withhold and spoof sets, the datacenter and slow blocks, the uplink sweep, the narrow holders, a
// publisher other than node 0); a snapshot's counters with a base taken out (Since); and the horizon's lines with the
// cross-check, under each of the knobs that make a fault a violation. Then, in a bubble so that the times are virtual,
// it takes the horizon of five routers that no host stands behind, whose instruments and tracers it feeds by hand (a
// push, an announce, asks answered, overtaken and left open, duplicates), with two nodes named attackers by the knobs,
// and prints the populations with the exposure classes, the lines, the upload lines and the push-share line. That part
// pins what the horizon reads (cell.Horizon's Take with its readers of the duplicates and the cross-check,
// cell.TakeHorizonBase) and what the upload lines read, through the instruments' registry.
// It compares the result with testdata/cell/horizon.golden, byte for byte. It was written before the horizon and the
// upload lines moved out of the harness, and it pins what they gave before the move. What the file cannot pin: the
// links' CoDel counters (no simulated network stands behind the routers), the driver's own completion loop (the test
// derives each node's completion from its tracer), and the cross-check's dump. A live network was tried in its place
// and dropped: two runs of six nodes on the plain router formed the same meshes and then differed in what each node
// received.
//
// go test -run '^TestCellGolden' -update-goldens ./internal/harness writes the file afresh.

import (
	"fmt"
	"sort"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
)

// goldenHorizonKnobs is goldenConfigKnobs, which also clears the knobs that only the horizon and the cross-check read.
func goldenHorizonKnobs(t *testing.T, kv ...string) string {
	t.Helper()
	for _, k := range []string{"SEGMENT_FAIL_RELAY_SILENCE", "SEGMENT_FAIL_MUTE", "SEGMENT_FAIL_WITHHOLD_SLOW_MS",
		"SEGMENT_IWANT_DISCIPLINE_MS", "SEGMENT_REPAIR_LATE", "SEGMENT_HEARTBEAT_PHASE"} {
		t.Setenv(k, "")
	}
	return goldenConfigKnobs(t, kv...)
}

// goldenIndexRuns writes a sorted set of node indices as runs, lo-hi or a single index.
func goldenIndexRuns(set []int) string {
	s := append([]int(nil), set...)
	sort.Ints(s)
	var parts []string
	for i := 0; i < len(s); {
		j := i
		for j+1 < len(s) && s[j+1] == s[j]+1 {
			j++
		}
		if j == i {
			parts = append(parts, fmt.Sprint(s[i]))
		} else {
			parts = append(parts, fmt.Sprintf("%d-%d", s[i], s[j]))
		}
		i = j + 1
	}
	return "[" + strings.Join(parts, ",") + "]"
}

// goldenPops writes the populations in report order, each with its size and its nodes, then any set not named.
func goldenPops(b *strings.Builder, names []string, pops map[string][]int) {
	named := map[string]bool{}
	for _, name := range names {
		named[name] = true
		fmt.Fprintf(b, "  %s %d %s\n", name, len(pops[name]), goldenIndexRuns(pops[name]))
	}
	var rest []string
	for name := range pops {
		if !named[name] {
			rest = append(rest, name)
		}
	}
	sort.Strings(rest)
	for _, name := range rest {
		fmt.Fprintf(b, "  (not reported) %s %d %s\n", name, len(pops[name]), goldenIndexRuns(pops[name]))
	}
}

func TestCellGoldenHorizon(t *testing.T) {
	var b strings.Builder
	goldenPopulations(t, &b)
	goldenHorizonSince(&b)
	goldenXCheck(t, &b)
	goldenFixedTake(t, &b)
	checkGoldenIn(t, "cell", "horizon", b.String())
}

// goldenPopulations prints Populations under the studies' settings (no fault and no link class, at 100 nodes) and under
// the fault and class knobs of the cells' battery and the placements no cell runs.
func goldenPopulations(t *testing.T, b *strings.Builder) {
	fmt.Fprintln(b, "== populations")
	cases := []struct {
		n, pub int
		kv     []string
	}{
		{100, 0, nil},
		{100, 37, nil},
		{100, 0, []string{"SEGMENT_FAIL_WITHHOLD_PCT", "20"}},
		{100, 0, []string{"SEGMENT_FAIL_WITHHOLD_PCT", "10", "SEGMENT_FAIL_IDW_SPOOF_PCT", "10"}},
		{100, 0, []string{"SEGMENT_DATACENTER_PCT", "20"}},
		{100, 5, []string{"SEGMENT_DATACENTER_PCT", "20"}},
		{100, 0, []string{"SEGMENT_SLOW_PCT", "30"}},
		{100, 0, []string{"SEGMENT_DATACENTER_PCT", "20", "SEGMENT_SLOW_PCT", "30", "SEGMENT_FAIL_WITHHOLD_PCT", "10"}},
		{100, 50, []string{"SEGMENT_DATACENTER_PCT", "20", "SEGMENT_SLOW_PCT", "30", "SEGMENT_FAIL_WITHHOLD_PCT", "10"}},
		{100, 0, []string{"SEGMENT_UPLINK_SIGMA", "0.8", "SEGMENT_UPLINK_MEAN", "arithmetic"}},
		{100, 7, []string{"SEGMENT_UPLINK_SIGMA", "0.8", "SEGMENT_UPLINK_MEAN", "arithmetic", "SEGMENT_FAIL_WITHHOLD_PCT", "10"}},
		{100, 0, []string{"SEGMENT_UPLINK_SIGMA", "0.05"}},
		{100, 0, []string{"SEGMENT_FAIL_PUBLISH_NARROW", "2:3", "SEGMENT_SLOW_PCT", "30", "SEGMENT_FAIL_WITHHOLD_PCT", "10"}},
		{100, 0, []string{"SEGMENT_FAIL_PUBLISH_NARROW", "1:2", "SEGMENT_FAIL_IDW_SPOOF_PCT", "10"}},
		{6, 0, []string{"SEGMENT_FAIL_WITHHOLD_PCT", "40"}},
	}
	for _, c := range cases {
		knobs := goldenHorizonKnobs(t, c.kv...)
		names, pops := cell.Populations(t, c.n, c.pub)
		fmt.Fprintf(b, "n=%d pub=%d %s: %s\n", c.n, c.pub, knobs, strings.Join(names, " "))
		goldenPops(b, names, pops)
	}
}

// goldenHorizonSince prints Since: a base with a ledger and outbound counters, for a node whose peer the base holds,
// for a node whose base holds no peer, with no ledger, and with no base.
func goldenHorizonSince(b *strings.Builder) {
	fmt.Fprintln(b, "== since")
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	at := func(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }
	ids := []peer.ID{"node-0", "node-1", "node-2"}
	base := &cell.HorizonBase{At: at(100), Unasked: []int{4, 1},
		Outbound: []map[peer.ID]outboundStat{{ids[1]: {QueuedBytes: 7, PeakQueuedBytes: 9000, WriteBlocked: 5e6, Writes: 10,
			MaxWrite: 3e6, RepairFrames: 1, RepairBytes: 100}}, {}}}
	ledger := func() *requestLedger {
		return &requestLedger{Unasked: 7, Records: []requestRecord{
			{ID: "asked-before", Asks: []requestAsk{{Peer: ids[1], At: at(50)}}, Arrived: at(120), From: ids[1], Solicited: true},
			{ID: "asked-at", Asks: []requestAsk{{Peer: ids[1], At: at(100)}}},
			{ID: "asked-after", Asks: []requestAsk{{Peer: ids[2], At: at(150)}, {Peer: ids[1], At: at(160)}}, Arrived: at(200),
				From: ids[1], Solicited: true, Dups: 1},
			{ID: "pushed-before", Arrived: at(90), From: ids[2]},
			{ID: "pushed-after", Arrived: at(110), From: ids[2]},
		}}
	}
	out := func() map[peer.ID]outboundStat {
		return map[peer.ID]outboundStat{
			ids[1]: {QueuedBytes: 11, PeakQueuedBytes: 12000, WriteBlocked: 8e6, Writes: 25, MaxWrite: 4e6, RepairFrames: 3,
				RepairBytes: 400},
			ids[2]: {PeakQueuedBytes: 500, WriteBlocked: 1e6, Writes: 4},
		}
	}
	show := func(label string, l *requestLedger, o map[peer.ID]outboundStat) {
		fmt.Fprintf(b, "%s:\n", label)
		if l == nil {
			fmt.Fprintln(b, "  no ledger")
		} else {
			var rs []string
			for _, r := range l.Records {
				rs = append(rs, r.ID)
			}
			fmt.Fprintf(b, "  unasked %d, records %s\n", l.Unasked, strings.Join(rs, " "))
		}
		var ps []string
		for p := range o {
			ps = append(ps, string(p))
		}
		sort.Strings(ps)
		for _, p := range ps {
			s := o[peer.ID(p)]
			fmt.Fprintf(b, "  %s queued %d peak %d blocked %v writes %d max %v repair %d frames %d bytes\n", p, s.QueuedBytes,
				s.PeakQueuedBytes, s.WriteBlocked, s.Writes, s.MaxWrite, s.RepairFrames, s.RepairBytes)
		}
	}
	l, o := base.Since(0, ledger(), out())
	show("node 0, its peer node-1 in the base", l, o)
	l, o = base.Since(1, ledger(), out())
	show("node 1, no peer in the base", l, o)
	l, o = base.Since(0, nil, out())
	show("node 0, no ledger", l, o)
	l, o = (*cell.HorizonBase)(nil).Since(0, ledger(), out())
	show("no base", l, o)
}

// goldenXCheck prints the horizon's lines on goldenHorizon with the cross-check's readings added, under no fault knob;
// then its cross-check lines under each of the three knobs alone, and under all three.
func goldenXCheck(t *testing.T, b *strings.Builder) {
	fmt.Fprintln(b, "== the horizon with the cross-check")
	for _, kv := range [][]string{nil, {"SEGMENT_FAIL_RELAY_SILENCE", "1"}, {"SEGMENT_FAIL_MUTE", "1"},
		{"SEGMENT_FAIL_WITHHOLD_SLOW_MS", "50"},
		{"SEGMENT_FAIL_RELAY_SILENCE", "1", "SEGMENT_FAIL_MUTE", "1", "SEGMENT_FAIL_WITHHOLD_SLOW_MS", "50"}} {
		knobs := goldenHorizonKnobs(t, kv...)
		h, compAt, rxAtComp := goldenHorizon()
		ms := func(v ...int) []time.Time {
			ts := make([]time.Time, len(v))
			for i, x := range v {
				ts[i] = h.StartAt.Add(time.Duration(x) * time.Millisecond)
			}
			return ts
		}
		up := func(push, ans, ihaveIDs, ihaveBits, iwantIDs, asks, idwIDs, idwBits int64) uploadStat {
			return uploadStat{PushFrames: push, AnswerFrames: ans, IHaveIDs: ihaveIDs, IHaveBitmaps: ihaveBits,
				IWantIDs: iwantIDs, IWantAsks: asks, IDontWantIDs: idwIDs, IDontWantBitmaps: idwBits}
		}
		h.XC = []cell.XCheckNode{
			{Up: up(12, 3, 40, 5, 0, 0, 7, 1), PushMax: 6, AsksIn: 9, AsksInMesh: 4, IHaveAt: ms(30, 1, 5), PushAt: ms(0, 2, 8, 4)},
			{Up: up(5, 2, 10, 3, 6, 2, 2, 1), PushMax: 4, OverBudget: 2, RxFrames: 8, Overlap: 1, AsksIn: 2, AsksInMesh: 2},
			{Up: up(3, 0, 8, 2, 4, 1, 1, 0), PushMax: 3, RxFrames: 6},
			{},
			{Up: up(9, 4, 12, 2, 1, 1, 3, 1), PushMax: 5, OverBudget: 1, RxFrames: 8, Overlap: 2, AsksIn: 5, AsksInMesh: 1},
			{Up: up(2, 1, 3, 1, 0, 0, 2, 1), PushMax: 2, RxFrames: 7},
		}
		h.AskWindow = 200 * time.Millisecond
		h.AskFirst, h.AskRetry = 2, 1
		h.DupStats[1].FailedStrict, h.DupStats[1].LateGap = 1, []time.Duration{12e6}
		h.DupStats[4].FailedStrict, h.DupStats[4].LateGap = 1, []time.Duration{30e6, 7e6}
		fmt.Fprintf(b, "%s:\n", knobs)
		for _, l := range h.Lines(compAt, rxAtComp) {
			// The knobs change only the cross-check's faults: after the first setting, only its lines are printed.
			if kv == nil || strings.HasPrefix(l, "xcheck@") {
				fmt.Fprintln(b, l)
			}
		}
	}
}

// goldenHost is a host that only has an identity: the horizon and the push-share line ask a host for nothing else.
type goldenHost struct {
	host.Host
	id peer.ID
}

func (h goldenHost) ID() peer.ID { return h.id }

// goldenFixedTake takes the horizon of five routers that no host stands behind (n=5, publisher 0), each with its
// instruments in the registry and a recording tracer, fed by hand in a bubble. Before the window, node 1 writes a
// push, asks for an id and has an id pushed to it, which the base and the upload's reset must take out. Then the
// publisher pushes three frames to its mesh and announces them outside it; nodes 3 and 4 ask the announcer, whose
// answers come from the router itself (an RPC fed by hand has no sender); node 4 also asks node 1 for a frame, which
// node 1 never answers, and asks the publisher for it again within the ask window, and asks the publisher for a frame
// that a push then brings; node 1 and node 2 relay, and node 2's relay and node 1's second push reach a node that
// holds the frame; last, node 3 pushes to nodes 2 and 4, and node 4's tracer sees a partial message's bytes. Node 2
// runs without the request ledger. The knob draws nodes 1 and 2 as the attackers: honest node 3 has both in its mesh,
// node 4 one. The push degree checked is 1, and the horizon is 300 ms after the publish.
func goldenFixedTake(t *testing.T, b *strings.Builder) {
	knobs := goldenHorizonKnobs(t, "SEGMENT_FAIL_WITHHOLD_PCT", "50", "SEGMENT_IWANT_DISCIPLINE_MS", "200")
	fmt.Fprintf(b, "== take on fixed readings: n=5 pub=0, push degree 1, %s\n", knobs)
	const n, pub, topic = 5, 0, "t"
	const self = peer.ID("") // the sender of every RPC fed by hand
	synctest.Test(t, func(t *testing.T) {
		step := func(ms int) { time.Sleep(time.Duration(ms) * time.Millisecond) }
		tid := func(m *pb.Message) string { return string(m.Data) }
		instruments.Rate().Reset()
		defer instruments.Rate().Reset()
		ids := []peer.ID{"node-0", "node-1", "node-2", "node-3", "node-4"}
		nw := &simNetwork{}
		tracers := make([]*recordingTracer, n)
		ins := make([]*nodeInstruments, n)
		for i := range n {
			k := new(pubsub.PubSub)
			ins[i] = trace.NewInstruments(tid, instruments.Rate())
			instruments.Store(k, ins[i])
			defer instruments.Delete(k)
			if i != 2 {
				if err := requestObservation()(k); err != nil {
					t.Fatal(err)
				}
			}
			nw.Pubsubs = append(nw.Pubsubs, k)
			nw.Hosts = append(nw.Hosts, goldenHost{id: ids[i]})
			tracers[i] = newRecordingTracer()
		}
		for i, mesh := range [][]int{{1, 2}, {0, 2, 3}, {0, 1, 3, 4}, {1, 2}, {2}} {
			for _, j := range mesh {
				tracers[i].Graft(ids[j], topic)
				ins[i].Graft(ids[j], topic)
			}
		}
		for i := range n {
			for _, p := range append([]peer.ID{self}, ids...) {
				ins[i].OnNewOutboundStream(p, "")
			}
		}
		f1, f2, f3 := strings.Repeat("1", 1200), strings.Repeat("2", 900), strings.Repeat("3", 1500)
		// write sends rpc from node i to p: queued, and written d ms later.
		write := func(i int, p peer.ID, rpc *pubsub.RPC, d int) {
			ins[i].SendRPC(rpc, p)
			tracers[i].SendRPC(rpc, p)
			step(d)
			ins[i].SendRPCCompleted(rpc, p, time.Duration(d)*time.Millisecond)
		}
		// recv hands node i an RPC; frames listed in deliver are its first copies from from, those in dup duplicates.
		recv := func(i int, rpc *pubsub.RPC, from peer.ID, deliver, dup []string) {
			ins[i].RecvRPC(rpc)
			tracers[i].RecvRPC(rpc)
			for _, id := range deliver {
				ins[i].DeliverMessage(goldenDelivered(id, topic, from))
				tracers[i].DeliverMessage(goldenDelivered(id, topic, from))
			}
			for _, id := range dup {
				ins[i].DuplicateMessage(goldenDelivered(id, topic, from))
				tracers[i].DuplicateMessage(goldenDelivered(id, topic, from))
			}
		}

		// Before the window.
		write(1, ids[2], goldenFrames(topic, "old"), 5)
		write(1, ids[0], goldenControl(&pb.ControlMessage{Iwant: goldenIWant("older")}), 0)
		recv(1, goldenFrames(topic, "old2"), ids[0], []string{"old2"}, nil)
		step(10)
		cell.UploadNewWindow(horizonReadsOf(nw).Ins)
		base := cell.TakeHorizonBase(horizonReadsOf(nw))
		h := cell.NewHorizon(t, n, 300*time.Millisecond, pub, base)
		h.Degree = func(int) int { return 1 }
		h.AskWindow = cell.XcAskWindow()

		// The message.
		write(0, ids[1], goldenFrames(topic, f1, f2, f3), 2)
		write(0, ids[2], goldenFrames(topic, f1), 1)
		step(2)
		recv(1, goldenFrames(topic, f1, f2, f3), ids[0], []string{f1, f2, f3}, nil)
		recv(2, goldenFrames(topic, f1), ids[0], []string{f1}, nil)
		step(5)
		ihave := goldenControl(&pb.ControlMessage{Ihave: goldenIHave(topic, f1, f2, f3)})
		write(0, ids[3], ihave, 0)
		write(0, ids[4], ihave, 0)
		recv(3, ihave, ids[0], nil, nil)
		recv(4, ihave, ids[0], nil, nil)
		step(5)
		write(3, self, goldenControl(&pb.ControlMessage{Iwant: goldenIWant(f1, f2)}), 1)
		write(4, ids[1], goldenControl(&pb.ControlMessage{Iwant: goldenIWant(f3)}), 0)
		write(4, self, goldenControl(&pb.ControlMessage{Iwant: goldenIWant(f1)}), 0)
		write(4, ids[0], goldenControl(&pb.ControlMessage{Iwant: goldenIWant(f2)}), 0)
		recv(0, goldenControl(&pb.ControlMessage{Iwant: goldenIWant(f1, f2)}), ids[3], nil, nil)
		recv(0, goldenControl(&pb.ControlMessage{Iwant: goldenIWant(f1)}), ids[4], nil, nil)
		step(20)
		write(0, self, goldenFrames(topic, f1, f2), 3)
		recv(3, goldenFrames(topic, f1, f2), ids[0], []string{f1, f2}, nil)
		step(20)
		write(1, ids[3], goldenFrames(topic, f3), 2)
		write(1, ids[2], goldenFrames(topic, f2, f3), 4)
		recv(3, goldenFrames(topic, f3), ids[1], []string{f3}, nil)
		recv(2, goldenFrames(topic, f2, f3), ids[1], []string{f2, f3}, nil)
		step(20)
		write(2, ids[3], goldenFrames(topic, f1), 1)
		write(1, ids[2], goldenFrames(topic, f1), 1)
		recv(3, goldenFrames(topic, f1), ids[2], nil, []string{f1})
		recv(2, goldenFrames(topic, f1), ids[1], nil, []string{f1})
		step(20)
		write(0, self, goldenFrames(topic, f1), 2)
		recv(4, goldenFrames(topic, f1), ids[0], []string{f1}, nil)
		write(4, ids[0], goldenControl(&pb.ControlMessage{Iwant: goldenIWant(f3)}), 0)
		step(20)
		write(3, ids[2], goldenFrames(topic, f3), 1)
		write(3, ids[4], goldenFrames(topic, f2), 1)
		recv(2, goldenFrames(topic, f3), ids[3], nil, []string{f3})
		recv(4, goldenFrames(topic, f2), ids[3], []string{f2}, nil)
		row := "data_row_1"
		tracers[4].RecvRPC(&pubsub.RPC{RPC: pb.RPC{Partial: &pb.PartialMessagesExtension{TopicID: &row,
			PartialMessage: make([]byte, 40)}}})

		time.Sleep(time.Until(h.StartAt.Add(h.At)))
		h.Take(horizonReadsOf(nw), tracers)
		// A node's completion is its last first copy of the three frames, read from its tracer.
		compAt, rxAtComp := make([]time.Duration, n), make([]int, n)
		for i := range n {
			first := tracers[i].FirstDelivery()
			var last time.Time
			got := 0
			for _, id := range []string{f1, f2, f3} {
				if at, ok := first[digestOf([]byte(id))]; ok {
					got += len(id)
					if at.After(last) {
						last = at
					}
				}
			}
			if got == len(f1)+len(f2)+len(f3) {
				compAt[i], rxAtComp[i] = last.Sub(h.StartAt), got
			}
		}
		fmt.Fprintf(b, "completion ms")
		for i := range n {
			fmt.Fprintf(b, " %d", compAt[i].Milliseconds())
		}
		fmt.Fprintln(b)
		fmt.Fprintln(b, "populations at the horizon:", strings.Join(h.PopNames, " "))
		goldenPops(b, h.PopNames, h.Pops)
		for _, l := range h.Lines(compAt, rxAtComp) {
			fmt.Fprintln(b, l)
		}
		for _, l := range cell.UploadLines(t, horizonReadsOf(nw), pub) {
			fmt.Fprintln(b, l)
		}
		fmt.Fprintln(b, cell.PushShareLine(t, horizonReadsOf(nw), pub))
	})
}
