// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package report

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/golden"
)

// TestSlotLines feeds the slot lines the cases of TestReportGoldenSlot (report_golden_test.go) that take each
// branch: an untiered and a tiered header (a tier with no publisher left out), quantiles with the tail undelivered,
// the collection cutoffs, own sends with an empty side, the per-message line with and without the one-forward count,
// the rejections in their reasons' order, and the CPU line with and without validations.
func TestSlotLines(t *testing.T) {
	var b strings.Builder
	ms := time.Millisecond
	tiers := []TierCount{{Name: "pools", N: 3}, {Name: "vps", N: 0}, {Name: "upper", N: 41}, {Name: "mid", N: 56}}
	fmt.Fprintln(&b, SlotHeaderLine(SlotHeader{Slot: 0, Slots: 1, Msgs: 100, Wire: 25_480, Publishers: 97, DC: 3,
		ByTier: tiers, MaxLag: 1500 * time.Microsecond, Mesh: "min 6 med 8 max 12", MeshSum: 812}))
	fmt.Fprintln(&b, SlotHeaderLine(SlotHeader{Slot: 3, Slots: 4, Msgs: 3, Wire: 10, Publishers: 1, Tiered: true, DC: 0,
		ByTier: tiers, MaxLag: 0, Mesh: "", MeshSum: 0}))
	fmt.Fprintln(&b, SlotCarryLine(17))
	fmt.Fprintln(&b, SlotCarriedLine(1))
	fmt.Fprintln(&b, SlotPairsLine(AggregatorsLabel(16), SlotPairs{N: 1584, By: 1580, Undelivered: 2, AllBy: 97, Msgs: 100,
		P50: 212 * ms, P90: 480*ms + 499*time.Microsecond, P99: 2 * time.Second, Max: -1, Cutoff: 5 * time.Second}))
	fmt.Fprintln(&b, SlotPairsLine(AllNodesLabel(100), SlotPairs{N: 9900, By: 9900, AllBy: 100, Msgs: 100, P50: 0, P90: 1,
		P99: 999 * time.Microsecond, Max: 4 * time.Second, Cutoff: 5 * time.Second}))
	fmt.Fprintln(&b, SlotPairsLine(SubnetLabel(1, 52), SlotPairs{N: 0, P50: -1, P90: -1, P99: -1, Max: -1, Cutoff: 0}))
	fmt.Fprintln(&b, SlotPairsLine(TierLabel("pools", 16), SlotPairs{N: 3, By: 1, Undelivered: 1, AllBy: 0, Msgs: 1,
		P50: 300 * ms, P90: -1, P99: -1, Max: -1, Cutoff: 5 * time.Second}))
	fmt.Fprintln(&b, SlotCutoffsLine(16, "aggregates", []SlotCutoff{{At: 4800 * ms, By: 1200, Pairs: 1584}, {At: 5400 * ms, By: 1584, Pairs: 1584},
		{At: 6 * time.Second, By: 0, Pairs: 0}}))
	fmt.Fprintln(&b, SlotCutoffsLine(0, "x", nil))
	fmt.Fprintln(&b, SlotOwnSendsLine(OwnSends{Msgs: 60, Push: 480, Later: 3, None: 1, Min: 0, Max: 9},
		OwnSends{Min: -1}))
	fmt.Fprintln(&b, SlotBytesLine(SlotBytes{Class: "pools", Nodes: 16, DataRx: MedP99{P50: 2_548_000, P99: 3_000_001},
		CtrlRx: MedP99{P50: 12_345, P99: 99_999}, Link: MedP99{P50: 3_100_000, P99: 4_000_000},
		Written: MedP99{P50: 5_000_000, P99: 9_000_000}, Msgs: 100, Wire: 254_800, VoteRxP50: 2_548_000,
		FramesP50: 104, DupsP50: 4, IDontWantP50: 98}))
	fmt.Fprintln(&b, SlotBytesLine(SlotBytes{Class: "mid", Nodes: 1, Msgs: 3, Wire: 7}))
	fmt.Fprintln(&b, SlotWrittenLine(SlotWritten{Class: "upper", Data: MedP99{P50: 2_600_000, P99: 7_800_000},
		Ctrl: MedP99{P50: 40_000, P99: 120_000}, Push: 7_000_000, Answers: 800_000, IHave: 50_000, IWant: 4_000,
		IDontWant: 60_000, GraftPrune: 300, Other: 12}))
	fmt.Fprintln(&b, SlotPerMessageLine(SlotPerMessage{Frames: 10_400, Answers: 73, IDontWant: 9_800, Drops: 0, Msgs: 100,
		Multi: false, MeshSum: 812, N: 100}))
	fmt.Fprintln(&b, SlotPerMessageLine(SlotPerMessage{Frames: 1, Answers: 0, IDontWant: 2, Drops: 5, Msgs: 3, Multi: true,
		MeshSum: 812, N: 100}))
	fmt.Fprintln(&b, SlotRejectedLine(map[string]int{"validation throttled": 3, "validation ignored": 69, "a": 1}))
	fmt.Fprintln(&b, SlotCPULine(SlotCPU{Verify: 32 * ms, Workers: 4}))
	fmt.Fprintln(&b, SlotCPULine(SlotCPU{Verify: 32 * ms, Workers: 4, Validations: true, Calls: 9_900, Slot: 12 * time.Second,
		BusyP50: 0.0661, BusyMax: 0.123456, WaitP50: 0, WaitP99: 96 * ms, WaitMax: 128*ms + 1}))
	golden.Check(t, "", "slot", b.String())
}

// TestKindLines feeds the kind lines the cases of TestReportGoldenKind (report_golden_test.go): a kind's header, tier
// and vote lines, the vote cover with and without its tail, the stagger line with the subset rule applied and not
// (and a position with nothing sent), own sends with one side and with both, and the bytes by kind.
func TestKindLines(t *testing.T) {
	var b strings.Builder
	ms := time.Millisecond
	all := SlotPairs{N: 1683, By: 1584, Undelivered: 99, AllBy: 14, Msgs: 16, P50: 400 * ms, P90: 900 * ms, P99: -1, Max: -1,
		Cutoff: 6600 * ms}
	fmt.Fprintln(&b, KindHeaderLine(KindHeader{Kind: "aggregates", Msgs: 16, Publishers: 15,
		ByTier: []TierCount{{Name: "pools", N: 16}, {Name: "vps", N: 0}}, OwnIn: 16, All: all}))
	fmt.Fprintln(&b, KindHeaderLine(KindHeader{Kind: "payload", Msgs: 1, Publishers: 1, ByTier: nil, OwnIn: 0,
		All: SlotPairs{P50: -1, P90: -1, P99: -1, Max: -1}}))
	fmt.Fprintln(&b, KindTierLine("aggregates", "pools", all))
	cover := VoteCoverLine(512, SlotPairs{N: 51_200, By: 51_000, Undelivered: 12, P50: 450 * ms, P90: 1 * time.Second,
		P99: 3 * time.Second, Max: -1})
	fmt.Fprintln(&b, cover)
	fmt.Fprintln(&b, VoteCoverLine(0, SlotPairs{P50: -1, P90: -1, P99: -1, Max: -1}))
	fmt.Fprintln(&b, KindVotesLine("aggregates", cover))
	fmt.Fprintln(&b, KindVotesTierLine("aggregates", "pools", cover))
	fmt.Fprintln(&b, StaggerLine(Stagger{Kind: "aggregates", Positions: 4, Aggregates: 64, Sent: []int{16, 9, 0, 3},
		Skipped: []int{0, 7, 16, 13}, Votes: []int{512, 300, 0, 100}, Applied: true, Ignores: 4_096}))
	fmt.Fprintln(&b, StaggerLine(Stagger{Kind: "aggregates", Positions: 1, Aggregates: 2, Sent: []int{2}, Skipped: []int{0},
		Votes: []int{3}}))
	fmt.Fprintln(&b, KindOwnSendsLine("columns", OwnSends{Msgs: 128, Push: 1_000, Later: 7, None: 2, Whole: 120, Min: 0,
		Max: 9}, OwnSends{Msgs: 3, Push: 24, Later: 0, None: 0, Min: 8, Max: 8}))
	fmt.Fprintln(&b, KindOwnSendsLine("block", OwnSends{Min: -1}, OwnSends{Msgs: 1, Push: 8, Min: 8, Max: 8}))
	fmt.Fprintln(&b, KindOwnSendsLine("ptc", OwnSends{Min: -1}, OwnSends{Min: -1}))
	fmt.Fprintln(&b, KindBytesHeaderLine(0))
	fmt.Fprintln(&b, KindBytesLine("pools", []KindBytes{
		{Kind: "votes", Received: MedP99{P50: 2_548_000, P99: 3_000_000}, Queued: MedP99{P50: 5_000_000, P99: 9_000_000},
			WithDeliveries: 16, RatioP50: 1_042, Below: 0},
		{Kind: "aggregates", Received: MedP99{}, Queued: MedP99{P50: 1, P99: 2}, WithDeliveries: 0, RatioP50: 0,
			Below: 3}}))
	fmt.Fprintln(&b, KindBytesLine("vps", nil))
	golden.Check(t, "", "kind", b.String())
}
