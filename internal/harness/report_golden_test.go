// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package harness

// The printed lines on fixed inputs. A cell's log cannot be a golden, since t.Logf's source locations and the
// measured wall times change from run to run. So these tests feed the line printers fixed inputs and compare what
// they print with testdata/report/*.golden, byte for byte. They were written before the printers moved to
// internal/report, and they pin the bytes each printer gave before its move.
//
// go test -run '^TestReportGolden' -update-goldens ./internal/harness writes the files afresh.

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/report"
	"github.com/libp2p/go-libp2p/core/peer"
)

var updateGoldens = flag.Bool("update-goldens", false, "write testdata/report/*.golden from the printers")

// checkGolden compares got with testdata/report/<name>.golden, or writes it under -update-goldens.
func checkGolden(t *testing.T, name, got string) {
	t.Helper()
	checkGoldenIn(t, "report", name, got)
}

// checkGoldenIn compares got with testdata/<dir>/<name>.golden, or writes it under -update-goldens.
func checkGoldenIn(t *testing.T, dir, name, got string) {
	t.Helper()
	p := filepath.Join("testdata", dir, name+".golden")
	if *updateGoldens {
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("%s: %v (run with -update-goldens to write it)", p, err)
	}
	if string(want) != got {
		wl, gl := strings.Split(string(want), "\n"), strings.Split(got, "\n")
		for i := 0; i < max(len(wl), len(gl)); i++ {
			var w, g string
			if i < len(wl) {
				w = wl[i]
			}
			if i < len(gl) {
				g = gl[i]
			}
			if w != g {
				t.Fatalf("%s: line %d differs:\nwant %q\ngot  %q", p, i+1, w, g)
			}
		}
	}
}

// TestReportGoldenAnnounce pins the announce-rate line: no pairs; a few; a spread of 1 to 100 with a third of each
// count carrying IHAVE; and counts past the histogram's last bucket.
func TestReportGoldenAnnounce(t *testing.T) {
	type obs struct{ all, ihave int }
	spread := make([]obs, 0, 100)
	for i := 1; i <= 100; i++ {
		spread = append(spread, obs{i, i / 3})
	}
	cases := []struct {
		name string
		obs  []obs
	}{
		{"none", nil},
		{"ignored", []obs{{0, 0}, {-1, 0}}},
		{"few", []obs{{1, 0}, {2, 1}, {3, 1}, {1, 1}, {11, 2}}},
		{"spread", spread},
		{"overflow", []obs{{300, 300}, {1000, 0}, {255, 254}, {1, 1}}},
	}
	var b strings.Builder
	for _, c := range cases {
		var s ihaveRPCStats
		for _, o := range c.obs {
			s.Observe(o.all, o.ihave)
		}
		fmt.Fprintf(&b, "%s: %s\n", c.name, announceLine(&s))
	}
	checkGolden(t, "announce", b.String())
}

// TestReportGoldenWireForm pins the wire-form line: zero, a whole message, a cut group, and wide values.
func TestReportGoldenWireForm(t *testing.T) {
	cases := []struct {
		name string
		w    cell.WireForm
	}{
		{"zero", cell.WireForm{}},
		{"whole", cell.WireForm{Msgs: 1, Need: 1, Unit: 0, Total: 131072, IDBytes: 20}},
		{"group", cell.WireForm{Msgs: 12, Need: 8, Unit: 16384, Total: 196608, IDBytes: 36}},
		{"wide", cell.WireForm{Msgs: 4096, Need: 2048, Unit: 1 << 20, Total: 1 << 32, IDBytes: 0}},
	}
	var b strings.Builder
	for _, c := range cases {
		fmt.Fprintf(&b, "%s: %s\n", c.name, c.w.String())
	}
	checkGolden(t, "wireform", b.String())
}

// TestReportGoldenMessages pins the multi-message closing line: one message (cold only); a fixed publisher with
// two warm messages, one censored; a rotating publisher with an even number of warm messages and censored ranks in
// each quantile; and sub-millisecond and long times.
func TestReportGoldenMessages(t *testing.T) {
	ms := func(v ...int64) []time.Duration {
		out := make([]time.Duration, len(v))
		for i, x := range v {
			out[i] = time.Duration(x)
		}
		return out
	}
	sum := func(d []time.Duration, rx int) cell.MessageSummary {
		return cell.MessageSummary{P50: d[0], P90: d[1], P99: d[2], RxPerNode: rx}
	}
	cases := []struct {
		name string
		p    cell.MessagePlan
		sums []cell.MessageSummary
	}{
		{"cold", cell.MessagePlan{Pubs: []int{0}, Gap: 0},
			[]cell.MessageSummary{sum(ms(120e6, 250e6, 400e6), 131072)}},
		{"fixed", cell.MessagePlan{Pubs: []int{3, 3, 3}, Gap: 500 * time.Millisecond, Node: 3},
			[]cell.MessageSummary{sum(ms(130e6, 260e6, -1), 140000), sum(ms(90e6, 180e6, 300e6), 132000),
				sum(ms(95e6, -1, -1), 131500)}},
		{"rotate", cell.MessagePlan{Pubs: []int{0, 25, 50, 75, 100}, Gap: 12 * time.Second, Rotate: true},
			[]cell.MessageSummary{sum(ms(800e3, 1500e3, 2e6), 9000), sum(ms(110e6, 220e6, -1), 135000),
				sum(ms(105e6, -1, -1), 134000), sum(ms(100e6, 200e6, 330e6), 133000), sum(ms(-1, -1, -1), 0)}},
	}
	var b strings.Builder
	for _, c := range cases {
		fmt.Fprintf(&b, "%s: %s\n", c.name, cell.MessagesLine(c.p, c.sums))
	}
	checkGolden(t, "messages", b.String())
}

// TestReportGoldenUpload pins the upload line (cell.UploadLineOf) on fixed per-node stats: the publisher alone, an even
// set whose median is the upper middle, an odd set with answers and a bound, and a set with no answer RPCs.
func TestReportGoldenUpload(t *testing.T) {
	st := func(all, push, ans, ihave, iwant, idw, gp, other int64) uploadStat {
		return uploadStat{AllBytes: all, PushBytes: push, AnswerBytes: ans, IHaveBytes: ihave, IWantBytes: iwant,
			IDontWantBytes: idw, GraftPruneBytes: gp, OtherBytes: other}
	}
	pub := st(1_400_123, 1_300_000, 80_000, 9_050, 0, 1_234, 120, 9_719)
	pub.AnswerFrames, pub.AnswerRPCs, pub.MaxAnswerFrames, pub.MaxPushFrames = 5, 2, 3, 40
	pub.BoundFrames, pub.BoundBytes = 2, 32_768
	even := []uploadStat{st(200_000, 150_000, 40_000, 5_000, 2_000, 1_000, 500, 1_500),
		st(100_000, 60_000, 30_000, 4_000, 3_000, 900, 400, 1_700), st(300_000, 250_000, 30_000, 6_000, 1_000, 800, 600, 11_600),
		st(150_000, 100_000, 35_000, 5_500, 2_500, 850, 450, 5_700)}
	odd := []uploadStat{st(90_000, 50_000, 30_000, 3_333, 4_444, 555, 66, 1_602), st(120_500, 70_500, 40_000, 3_999, 4_001, 499, 77, 1_424),
		st(80_000, 40_000, 30_000, 2_000, 5_000, 600, 88, 2_312)}
	for i := range odd {
		odd[i].AnswerFrames, odd[i].AnswerRPCs = int64(10+i), int64(4+i)
		odd[i].MaxAnswerFrames, odd[i].MaxPushFrames = 4+i, 9-i
		odd[i].BoundFrames, odd[i].BoundBytes = int64(i), int64(1000*(i+1))
	}
	var b strings.Builder
	fmt.Fprintln(&b, cell.UploadLineOf("publisher", []uploadStat{pub}))
	fmt.Fprintln(&b, cell.UploadLineOf("honest", even))
	fmt.Fprintln(&b, cell.UploadLineOf("attacker", odd))
	fmt.Fprintln(&b, cell.UploadLineOf("idle", []uploadStat{{}, {}}))
	checkGolden(t, "upload", b.String())
}

// TestReportGoldenPushShare pins the push-share line (cell.PushShareLineOf): a clean cell (all zeros, the shares over a
// floor of 1), and a cell whose attackers drew pushes.
func TestReportGoldenPushShare(t *testing.T) {
	var b strings.Builder
	fmt.Fprintln(&b, cell.PushShareLineOf(0, 0, 0, 0, 0, 0, 0, 0))
	fmt.Fprintln(&b, cell.PushShareLineOf(12_345, 2_469, 512, 77, 30, 199, 81, 64))
	checkGolden(t, "pushshare", b.String())
}

// goldenClasser names an incomplete node by its index, as a cell's classer names it by class and what it lacks.
type goldenClasser struct{}

func (goldenClasser) incompleteNode(i int) string {
	return fmt.Sprintf("class %c, lacks %d", 'a'+rune(i%3), i%5)
}

// TestReportGoldenCell pins the cell's own lines: the summary (phase) line with and without drops and with wide
// values, the setup timeline, the publisher's control, link and socket rx, and the completion line with no
// incomplete node, a few, and more than the 20 it names.
func TestReportGoldenCell(t *testing.T) {
	var b strings.Builder
	ms := time.Millisecond
	fmt.Fprintln(&b, report.PhaseLine(report.Phase{RateMbps: 50, OneWay: 40 * ms, N: 100, Arm: "whole", Completed: 99,
		Virtual: 812345678, Floor: 640*ms + 400*time.Microsecond, Completion: "p50 210ms p90 380ms p99 512ms",
		Dups: 1234, IDontWantSent: 567, PublisherTx: 1_048_576, RxPerNode: 131_072, CtrlPerNode: 4_096,
		Wall: 1500*ms + 600*time.Microsecond, Drops: 0, Degree: 8, Mesh: "min 6 med 8 max 12"}))
	fmt.Fprintln(&b, report.PhaseLine(report.Phase{RateMbps: 1000, OneWay: 125 * ms, N: 1000, Arm: "seacast-go-sg",
		Completed: 950, Virtual: 3*time.Second + 499*time.Microsecond, Floor: 0,
		Completion: "p50 1.2s p90 censored p99 censored", Dups: 0, IDontWantSent: 0, PublisherTx: 123_456_789,
		RxPerNode: 9_999_999, CtrlPerNode: 999_999, Wall: 0, Drops: 17, Degree: 16, Mesh: "min 0 med 16 max 40"}))
	fmt.Fprintln(&b, report.PhaseLine(report.Phase{RateMbps: 5, OneWay: 2 * time.Second, N: 7,
		Arm: "an-arm-name-longer-than-ten", Completed: 6, Virtual: 0, Floor: 0, Completion: "", Dups: 99999,
		IDontWantSent: 1, PublisherTx: 0, RxPerNode: 0, CtrlPerNode: 0, Wall: time.Hour, Drops: 1, Degree: 0, Mesh: ""}))
	fmt.Fprintln(&b, report.SetupTimelineLine(3*time.Second, 12*time.Second+500*ms, 0))
	fmt.Fprintln(&b, report.PubControlLine(report.PubControl{IHaveSent: 10, IWantRecv: 4, IWantIDsRecv: 9,
		IDontWantRecv: 77}))
	fmt.Fprintln(&b, report.LinkRxLine(140_000))
	fmt.Fprintln(&b, report.SocketRxLine(139_872))
	for _, c := range []struct {
		n, pub           int
		compAt           []time.Duration
		spoofers         map[int]bool
		hDone, fDone     int
		faultyN, honestN int
	}{
		{4, 0, []time.Duration{0, 1, 2, 3}, nil, 3, 0, 0, 3},
		{6, 2, []time.Duration{0, 5, 0, 0, 7, 0}, map[int]bool{3: true}, 2, 0, 1, 3},
		{30, 0, make([]time.Duration, 30), nil, 0, 0, 2, 27},
	} {
		s := cell.DiffusionStats{N: c.n, Pub: c.pub, CompAt: c.compAt, HonestDone: c.hDone, FaultyDone: c.fDone}
		fmt.Fprintln(&b, cell.CompletionLineOf(goldenClasser{}.incompleteNode, nil, c.spoofers, s, c.faultyN, c.honestN))
	}
	checkGolden(t, "cell", b.String())
}

// goldenHorizon is a fixed horizon snapshot of six nodes: node 0 publishes; "honest" is nodes 1 to 3, "attacker"
// nodes 4 and 5, and "empty" has none. It gives every line of lines but the cross-check's (no xc): bytes, dups,
// cancel, codel (the honest set's links only), requests with answered, abandoned, open and overtaken ids, outbound
// with a repair, and the source's pulls.
func goldenHorizon() (*cell.Horizon, []time.Duration, []int) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	at := func(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }
	ids := []peer.ID{"node-0", "node-1", "node-2", "node-3", "node-4", "node-5"}
	h := &cell.Horizon{
		At: 500 * time.Millisecond, TakeAt: at(500), Taken: true, StartAt: t0,
		Rx:       []int{0, 131072, 98304, 4096, 140000, 120000},
		Ctrl:     []int{900, 2100, 1900, 300, 2600, 2400},
		Dups:     []int{0, 3, 1, 0, 6, 2},
		Segments: 8,
		DupStats: []cell.NodeDups{{}, {Events: 3, Offsets: []time.Duration{10e6, 70e6, 600e6}, Wants: []float64{0, 0.1, 0.9},
			Joined: 2, Failed: 1, Blind: 1, HaveDelay: []time.Duration{5e6, 15e6}, Flight: []time.Duration{20e6},
			SignalGap: []time.Duration{}}, {Events: 1, Offsets: []time.Duration{150e6}, Wants: []float64{0.3}},
			{}, {Events: 6, Offsets: []time.Duration{40e6, 45e6, 120e6, 250e6, 300e6, 900e6},
				Wants: []float64{0, 0, 0.2, 0.6, 0.7, 1}, Joined: 6, Failed: 2, Blind: 1, Signal: 2, Pull: 1,
				HaveDelay: []time.Duration{3e6, 8e6, 12e6}, Flight: []time.Duration{30e6, 40e6},
				SignalGap: []time.Duration{2e6, 9e6}}, {Events: 2, Offsets: []time.Duration{510e6, 520e6},
				Wants: []float64{0.5, 0.75}}},
		Ledgers: []*requestLedger{nil,
			{Unasked: 5, Records: []requestRecord{
				{ID: "a", Asks: []requestAsk{{Peer: ids[2], At: at(40)}}, Arrived: at(90), From: ids[2], Solicited: true},
				{ID: "b", Asks: []requestAsk{{Peer: ids[3], At: at(60), Dropped: true}, {Peer: ids[2], At: at(80)}},
					Arrived: at(200), From: ids[2], Solicited: true, Dups: 1},
				{ID: "c", Asks: []requestAsk{{Peer: ids[3], At: at(120)}}},
			}},
			{Unasked: 2, Records: []requestRecord{
				{ID: "d", Asks: []requestAsk{{Peer: ids[1], At: at(100)}}},
				{ID: "e", Asks: []requestAsk{{Peer: ids[1], At: at(150)}}, Arrived: at(170), From: ids[4]},
				{ID: "f", Asks: []requestAsk{{Peer: ids[0], At: at(50)}}, Arrived: at(75), From: ids[0], Solicited: true},
			}},
			nil,
			{Unasked: 1, Records: []requestRecord{
				{ID: "g", Asks: []requestAsk{{Peer: ids[1], At: at(30)}, {Peer: ids[0], At: at(70)}}, Arrived: at(95),
					From: ids[0], Solicited: true},
			}},
			{Records: []requestRecord{
				{ID: "h", Asks: []requestAsk{{Peer: ids[0], At: at(20)}}, Arrived: at(60), From: ids[1], Solicited: false},
			}},
		},
		Outbound: []map[peer.ID]outboundStat{
			{ids[1]: {PeakQueuedBytes: 300000, WriteBlocked: 40e6}, ids[4]: {PeakQueuedBytes: 120000, WriteBlocked: 15e6}},
			{ids[2]: {PeakQueuedBytes: 20000, WriteBlocked: 2e6, RepairFrames: 2, RepairBytes: 32768}},
			{ids[1]: {PeakQueuedBytes: 70000, WriteBlocked: 9e6}, ids[3]: {PeakQueuedBytes: 9000}},
			nil,
			{ids[5]: {PeakQueuedBytes: 1 << 20, WriteBlocked: 700e6}},
			{ids[4]: {PeakQueuedBytes: 4096, WriteBlocked: 1e6, RepairFrames: 1, RepairBytes: 16384}},
		},
		LinkDropped:  []int{0, 2, 0, 1, 0, 0},
		LinkEnqueued: []int{100, 400, 300, 200, 0, 0},
		PopNames:     []string{"honest", "attacker", "empty"},
		Pops:         map[string][]int{"honest": {1, 2, 3}, "attacker": {4, 5}, "empty": nil},
		Attacker:     map[int]bool{4: true, 5: true},
		Pub:          0, PubID: ids[0], PubMesh: map[peer.ID]bool{ids[4]: true}, IDs: ids,
	}
	compAt := []time.Duration{0, 200e6, 600e6, 0, 300e6, 100e6}
	rxAtComp := []int{0, 120000, 98304, 0, 131072, 100000}
	return h, compAt, rxAtComp
}

// TestReportGoldenHorizon pins the horizon's lines on goldenHorizon, and on a snapshot not taken (no lines).
func TestReportGoldenHorizon(t *testing.T) {
	var b strings.Builder
	h, compAt, rxAtComp := goldenHorizon()
	for _, l := range h.Lines(compAt, rxAtComp) {
		fmt.Fprintln(&b, l)
	}
	fmt.Fprintf(&b, "not taken: %d lines\n", len((&cell.Horizon{}).Lines(nil, nil)))
	fmt.Fprintf(&b, "nil: %d lines\n", len((*cell.Horizon)(nil).Lines(nil, nil)))
	checkGolden(t, "horizon", b.String())
}

// TestReportGoldenWire feeds the small-messages wire report's lines (smallwire_test.go) two tiers, one of them all
// zeros and one with the widest counts, the network's line, and the three lines for missing counters.
func TestReportGoldenWire(t *testing.T) {
	var b strings.Builder
	fmt.Fprintln(&b, report.WireTierLine(report.WireTier{Name: "pools", Nodes: 12,
		Socket: report.MedP99{P50: 1_234_567, P99: 9_876_543}, Packets: report.MedP99{P50: 1_001, P99: 7_777},
		DownDrops: report.MedP99{P50: 0, P99: 3}, UpDrops: report.MedP99{P50: 1, P99: 12}, QUICRx: report.MedP99{P50: 1_300_000, P99: 9_999_999},
		LostToward: report.MedP99{P50: 0, P99: 4_096}, LostOwn: report.MedP99{P50: 1_200, P99: 65_536},
		Sum: report.WireSums{Link: 123_456_789_012, Socket: 98_765_432_109, Packets: 1_234_567, DownDrops: 17, UpDrops: 99,
			QUICRx: 87_654_321_098, LostToward: 1_048_576, LostOwn: 2_097_152, Data: 55_555_555, Ctrl: 4_444_444,
			Frames: 333_333, Whole: 22_222_222}}))
	fmt.Fprintln(&b, report.WireTierLine(report.WireTier{Name: "vps", Nodes: 0}))
	fmt.Fprintln(&b, report.WireNetworkLine(report.WireNetwork{Link: 123_456_789_012, LinkHelper: 123_456_789_013, Socket: 98_765_432_109,
		SocketHelper: 98_765_432_109, DownDrops: 17, UpDrops: 99, QUICTx: 88_000_000_000, QUICRx: 87_654_321_098,
		LostOwn: 2_097_152, LostToward: 1_048_576, LostOutside: 1_048_576, Data: 55_555_555, Ctrl: 4_444_444,
		WrittenData: 66_666_666, WrittenFrames: 333_334, WrittenAll: 77_777_777, Closed: 2, Opened: 5, OverLink: 1,
		Backwards: 3}))
	fmt.Fprintln(&b, report.WireNetworkLine(report.WireNetwork{}))
	fmt.Fprintln(&b, report.WireNoCountersLine(100, 100, 99, 0, 100))
	fmt.Fprintln(&b, report.WireNoTracerLine(100, 99, 100, 100))
	fmt.Fprintln(&b, report.WireNoReadLine(0, 100, 100))
	checkGolden(t, "wire", b.String())
}

// TestReportGoldenSlot feeds the small-messages slot lines (smallreport_test.go) cases that take each branch: an
// untiered and a tiered header (a tier with no publisher left out), quantiles with the tail undelivered, the
// collection cutoffs, own sends with an empty side, the per-message line with and without the one-forward count,
// the rejections in their reasons' order, and the CPU line with and without validations.
func TestReportGoldenSlot(t *testing.T) {
	var b strings.Builder
	ms := time.Millisecond
	tiers := []report.TierCount{{Name: "pools", N: 3}, {Name: "vps", N: 0}, {Name: "upper", N: 41}, {Name: "mid", N: 56}}
	fmt.Fprintln(&b, report.SlotHeaderLine(report.SlotHeader{Slot: 0, Slots: 1, Msgs: 100, Wire: 25_480, Publishers: 97, DC: 3,
		ByTier: tiers, MaxLag: 1500 * time.Microsecond, Mesh: "min 6 med 8 max 12", MeshSum: 812}))
	fmt.Fprintln(&b, report.SlotHeaderLine(report.SlotHeader{Slot: 3, Slots: 4, Msgs: 3, Wire: 10, Publishers: 1, Tiered: true, DC: 0,
		ByTier: tiers, MaxLag: 0, Mesh: "", MeshSum: 0}))
	fmt.Fprintln(&b, report.SlotCarryLine(17))
	fmt.Fprintln(&b, report.SlotCarriedLine(1))
	fmt.Fprintln(&b, report.SlotPairsLine(report.AggregatorsLabel(16), report.SlotPairs{N: 1584, By: 1580, Undelivered: 2, AllBy: 97, Msgs: 100,
		P50: 212 * ms, P90: 480*ms + 499*time.Microsecond, P99: 2 * time.Second, Max: -1, Cutoff: 5 * time.Second}))
	fmt.Fprintln(&b, report.SlotPairsLine(report.AllNodesLabel(100), report.SlotPairs{N: 9900, By: 9900, AllBy: 100, Msgs: 100, P50: 0, P90: 1,
		P99: 999 * time.Microsecond, Max: 4 * time.Second, Cutoff: 5 * time.Second}))
	fmt.Fprintln(&b, report.SlotPairsLine(report.SubnetLabel(1, 52), report.SlotPairs{N: 0, P50: -1, P90: -1, P99: -1, Max: -1, Cutoff: 0}))
	fmt.Fprintln(&b, report.SlotPairsLine(report.TierLabel("pools", 16), report.SlotPairs{N: 3, By: 1, Undelivered: 1, AllBy: 0, Msgs: 1,
		P50: 300 * ms, P90: -1, P99: -1, Max: -1, Cutoff: 5 * time.Second}))
	fmt.Fprintln(&b, report.SlotCutoffsLine(16, "aggregates", []report.SlotCutoff{{At: 4800 * ms, By: 1200, Pairs: 1584}, {At: 5400 * ms, By: 1584, Pairs: 1584},
		{At: 6 * time.Second, By: 0, Pairs: 0}}))
	fmt.Fprintln(&b, report.SlotCutoffsLine(0, "x", nil))
	fmt.Fprintln(&b, report.SlotOwnSendsLine(report.OwnSends{Msgs: 60, Push: 480, Later: 3, None: 1, Min: 0, Max: 9},
		report.OwnSends{Min: -1}))
	fmt.Fprintln(&b, report.SlotBytesLine(report.SlotBytes{Class: "pools", Nodes: 16, DataRx: report.MedP99{P50: 2_548_000, P99: 3_000_001},
		CtrlRx: report.MedP99{P50: 12_345, P99: 99_999}, Link: report.MedP99{P50: 3_100_000, P99: 4_000_000},
		Written: report.MedP99{P50: 5_000_000, P99: 9_000_000}, Msgs: 100, Wire: 254_800, VoteRxP50: 2_548_000,
		FramesP50: 104, DupsP50: 4, IDontWantP50: 98}))
	fmt.Fprintln(&b, report.SlotBytesLine(report.SlotBytes{Class: "mid", Nodes: 1, Msgs: 3, Wire: 7}))
	fmt.Fprintln(&b, report.SlotWrittenLine(report.SlotWritten{Class: "upper", Data: report.MedP99{P50: 2_600_000, P99: 7_800_000},
		Ctrl: report.MedP99{P50: 40_000, P99: 120_000}, Push: 7_000_000, Answers: 800_000, IHave: 50_000, IWant: 4_000,
		IDontWant: 60_000, GraftPrune: 300, Other: 12}))
	fmt.Fprintln(&b, report.SlotPerMessageLine(report.SlotPerMessage{Frames: 10_400, Answers: 73, IDontWant: 9_800, Drops: 0, Msgs: 100,
		Multi: false, MeshSum: 812, N: 100}))
	fmt.Fprintln(&b, report.SlotPerMessageLine(report.SlotPerMessage{Frames: 1, Answers: 0, IDontWant: 2, Drops: 5, Msgs: 3, Multi: true,
		MeshSum: 812, N: 100}))
	fmt.Fprintln(&b, report.SlotRejectedLine(map[string]int{"validation throttled": 3, "validation ignored": 69, "a": 1}))
	fmt.Fprintln(&b, report.SlotCPULine(report.SlotCPU{Verify: 32 * ms, Workers: 4}))
	fmt.Fprintln(&b, report.SlotCPULine(report.SlotCPU{Verify: 32 * ms, Workers: 4, Validations: true, Calls: 9_900, Slot: 12 * time.Second,
		BusyP50: 0.0661, BusyMax: 0.123456, WaitP50: 0, WaitP99: 96 * ms, WaitMax: 128*ms + 1}))
	checkGolden(t, "slot", b.String())
}

// TestReportGoldenKind feeds the small-messages kind lines (smallreport_test.go): a kind's header, tier and vote
// lines, the vote cover with and without its tail, the stagger line with the subset rule applied and not (and a
// position with nothing sent), own sends with one side and with both, and the bytes by kind.
func TestReportGoldenKind(t *testing.T) {
	var b strings.Builder
	ms := time.Millisecond
	all := report.SlotPairs{N: 1683, By: 1584, Undelivered: 99, AllBy: 14, Msgs: 16, P50: 400 * ms, P90: 900 * ms, P99: -1, Max: -1,
		Cutoff: 6600 * ms}
	fmt.Fprintln(&b, report.KindHeaderLine(report.KindHeader{Kind: "aggregates", Msgs: 16, Publishers: 15,
		ByTier: []report.TierCount{{Name: "pools", N: 16}, {Name: "vps", N: 0}}, OwnIn: 16, All: all}))
	fmt.Fprintln(&b, report.KindHeaderLine(report.KindHeader{Kind: "payload", Msgs: 1, Publishers: 1, ByTier: nil, OwnIn: 0,
		All: report.SlotPairs{P50: -1, P90: -1, P99: -1, Max: -1}}))
	fmt.Fprintln(&b, report.KindTierLine("aggregates", "pools", all))
	cover := report.VoteCoverLine(512, report.SlotPairs{N: 51_200, By: 51_000, Undelivered: 12, P50: 450 * ms, P90: 1 * time.Second,
		P99: 3 * time.Second, Max: -1})
	fmt.Fprintln(&b, cover)
	fmt.Fprintln(&b, report.VoteCoverLine(0, report.SlotPairs{P50: -1, P90: -1, P99: -1, Max: -1}))
	fmt.Fprintln(&b, report.KindVotesLine("aggregates", cover))
	fmt.Fprintln(&b, report.KindVotesTierLine("aggregates", "pools", cover))
	fmt.Fprintln(&b, report.StaggerLine(report.Stagger{Kind: "aggregates", Positions: 4, Aggregates: 64, Sent: []int{16, 9, 0, 3},
		Skipped: []int{0, 7, 16, 13}, Votes: []int{512, 300, 0, 100}, Applied: true, Ignores: 4_096}))
	fmt.Fprintln(&b, report.StaggerLine(report.Stagger{Kind: "aggregates", Positions: 1, Aggregates: 2, Sent: []int{2}, Skipped: []int{0},
		Votes: []int{3}}))
	fmt.Fprintln(&b, report.KindOwnSendsLine("columns", report.OwnSends{Msgs: 128, Push: 1_000, Later: 7, None: 2, Whole: 120, Min: 0,
		Max: 9}, report.OwnSends{Msgs: 3, Push: 24, Later: 0, None: 0, Min: 8, Max: 8}))
	fmt.Fprintln(&b, report.KindOwnSendsLine("block", report.OwnSends{Min: -1}, report.OwnSends{Msgs: 1, Push: 8, Min: 8, Max: 8}))
	fmt.Fprintln(&b, report.KindOwnSendsLine("ptc", report.OwnSends{Min: -1}, report.OwnSends{Min: -1}))
	fmt.Fprintln(&b, report.KindBytesHeaderLine(0))
	fmt.Fprintln(&b, report.KindBytesLine("pools", []report.KindBytes{
		{Kind: "votes", Received: report.MedP99{P50: 2_548_000, P99: 3_000_000}, Queued: report.MedP99{P50: 5_000_000, P99: 9_000_000},
			WithDeliveries: 16, RatioP50: 1_042, Below: 0},
		{Kind: "aggregates", Received: report.MedP99{}, Queued: report.MedP99{P50: 1, P99: 2}, WithDeliveries: 0, RatioP50: 0,
			Below: 3}}))
	fmt.Fprintln(&b, report.KindBytesLine("vps", nil))
	checkGolden(t, "kind", b.String())
}

// TestReportGoldenCompletion pins the completion part of the phase line (completionStats): no node; one node done
// within and one after the deadline; a population of 100 with every node done (nearest rank); 950 of 1000 done, so
// that p99 is censored; times given out of order and at the deadline exactly; and the rounding to milliseconds,
// half away from zero. It also checks that the times keep their order, since the function sorts a copy.
func TestReportGoldenCompletion(t *testing.T) {
	ms := time.Millisecond
	us := time.Microsecond
	upTo := func(n int, step time.Duration) []time.Duration {
		out := make([]time.Duration, n)
		for i := range out {
			out[i] = time.Duration(i+1) * step
		}
		return out
	}
	cases := []struct {
		name       string
		times      []time.Duration
		population int
		deadline   time.Duration
	}{
		{"empty", nil, 0, 4 * time.Second},
		{"none done", nil, 5, 4 * time.Second},
		{"one within", []time.Duration{120 * ms}, 1, 4 * time.Second},
		{"one after", []time.Duration{5 * time.Second}, 1, 4 * time.Second},
		{"all of 100", upTo(100, ms), 100, 1500 * ms},
		{"950 of 1000", upTo(950, 2*ms), 1000, 2 * time.Second},
		{"unordered, at the deadline", []time.Duration{900 * ms, 300 * ms, time.Second, 1001 * ms, 50 * ms}, 6,
			time.Second},
		{"rounding", []time.Duration{1500 * us, 2499 * us, 2500 * us, 499 * us, 1*time.Hour + 500*us}, 5, 0},
		{"half at 1.5ms", []time.Duration{1500 * us}, 1, time.Second},
		{"half at 2.5ms", []time.Duration{2500 * us}, 1, time.Second},
		{"below half", []time.Duration{499 * us}, 1, time.Second},
	}
	var b strings.Builder
	for _, c := range cases {
		in := append([]time.Duration(nil), c.times...)
		fmt.Fprintf(&b, "%s: %s\n", c.name, completionStats(c.times, c.population, c.deadline))
		for i := range in {
			if in[i] != c.times[i] {
				t.Fatalf("%s: the times changed order: %v, was %v", c.name, c.times, in)
			}
		}
	}
	checkGolden(t, "completion", b.String())
}
