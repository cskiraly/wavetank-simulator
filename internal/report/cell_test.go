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

// TestCellLines feeds the cell's own lines the values of TestReportGoldenCell's cases (report_golden_test.go), so
// its golden is that test's, byte for byte. That test names an incomplete node by its index, as goldenIncomplete
// does here.
func TestCellLines(t *testing.T) {
	var b strings.Builder
	ms := time.Millisecond
	fmt.Fprintln(&b, PhaseLine(Phase{RateMbps: 50, OneWay: 40 * ms, N: 100, Arm: "whole", Completed: 99,
		Virtual: 812345678, Floor: 640*ms + 400*time.Microsecond, Completion: "p50 210ms p90 380ms p99 512ms",
		Dups: 1234, IDontWantSent: 567, PublisherTx: 1_048_576, RxPerNode: 131_072, CtrlPerNode: 4_096,
		Wall: 1500*ms + 600*time.Microsecond, Drops: 0, Degree: 8, Mesh: "min 6 med 8 max 12"}))
	fmt.Fprintln(&b, PhaseLine(Phase{RateMbps: 1000, OneWay: 125 * ms, N: 1000, Arm: "seacast-go-sg", Completed: 950,
		Virtual: 3*time.Second + 499*time.Microsecond, Floor: 0, Completion: "p50 1.2s p90 censored p99 censored",
		Dups: 0, IDontWantSent: 0, PublisherTx: 123_456_789, RxPerNode: 9_999_999, CtrlPerNode: 999_999, Wall: 0,
		Drops: 17, Degree: 16, Mesh: "min 0 med 16 max 40"}))
	fmt.Fprintln(&b, PhaseLine(Phase{RateMbps: 5, OneWay: 2 * time.Second, N: 7, Arm: "an-arm-name-longer-than-ten",
		Completed: 6, Virtual: 0, Floor: 0, Completion: "", Dups: 99999, IDontWantSent: 1, PublisherTx: 0, RxPerNode: 0,
		CtrlPerNode: 0, Wall: time.Hour, Drops: 1, Degree: 0, Mesh: ""}))
	fmt.Fprintln(&b, SetupTimelineLine(3*time.Second, 12*time.Second+500*ms, 0))
	fmt.Fprintln(&b, PubControlLine(PubControl{IHaveSent: 10, IWantRecv: 4, IWantIDsRecv: 9, IDontWantRecv: 77}))
	fmt.Fprintln(&b, LinkRxLine(140_000))
	fmt.Fprintln(&b, SocketRxLine(139_872))
	named := func(nodes ...int) []string {
		var out []string
		for _, i := range nodes {
			out = append(out, fmt.Sprintf("node %d (%s)", i, goldenIncomplete(i)))
		}
		return out
	}
	var first20 []int
	for i := 1; i <= 20; i++ {
		first20 = append(first20, i)
	}
	for _, c := range []Completion{
		{HonestDone: 3, HonestNeed: 3, FaultyDone: 0, FaultyNeed: 0},
		{HonestDone: 2, HonestNeed: 3, FaultyDone: 0, FaultyNeed: 1, Incomplete: named(0, 5)},
		{HonestDone: 0, HonestNeed: 27, FaultyDone: 0, FaultyNeed: 2, Incomplete: named(first20...), More: 9},
	} {
		fmt.Fprintln(&b, CompletionLine(c))
	}
	golden.Check(t, "", "cell", b.String())
}

// goldenIncomplete is report_golden_test.go's goldenClasser.incompleteNode: a class and what the node lacks, by its
// index.
func goldenIncomplete(i int) string {
	return fmt.Sprintf("class %c, lacks %d", 'a'+rune(i%3), i%5)
}
