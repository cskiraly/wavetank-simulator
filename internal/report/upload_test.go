// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package report

import (
	"fmt"
	"strings"
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/golden"
)

// TestUploadLine feeds UploadLine the medians of TestReportGoldenUpload's cases (report_golden_test.go), so its
// golden is that test's, byte for byte. Each value is that test's bytes over 1000, which as a literal is the same
// float64.
func TestUploadLine(t *testing.T) {
	cases := []Upload{
		{Name: "publisher", N: 1, All: 1400.123, Push: 1300, Answers: 80, IHave: 9.05, IWant: 0, IDontWant: 1.234,
			GraftPrune: 0.12, Other: 9.719, AnswerFramesPerWrite: 2.5, MaxAnswerFrames: 3, MaxPushFrames: 40,
			BoundFrames: 2, BoundMaxKB: 32.768},
		{Name: "honest", N: 4, All: 200, Push: 150, Answers: 35, IHave: 5.5, IWant: 2.5, IDontWant: 0.9, GraftPrune: 0.5,
			Other: 5.7},
		{Name: "attacker", N: 3, All: 90, Push: 50, Answers: 30, IHave: 3.333, IWant: 4.444, IDontWant: 0.555,
			GraftPrune: 0.077, Other: 1.602, AnswerFramesPerWrite: 2.2, MaxAnswerFrames: 6, MaxPushFrames: 9,
			BoundFrames: 3, BoundMaxKB: 3},
		{Name: "idle", N: 2},
	}
	var b strings.Builder
	for _, u := range cases {
		fmt.Fprintln(&b, UploadLine(u))
	}
	golden.Check(t, "", "upload", b.String())
}

// TestPushShareLine feeds PushShareLine the counts of TestReportGoldenPushShare's cases (report_golden_test.go), so
// its golden is that test's, byte for byte.
func TestPushShareLine(t *testing.T) {
	var b strings.Builder
	fmt.Fprintln(&b, PushShareLine(PushShare{}))
	fmt.Fprintln(&b, PushShareLine(PushShare{RelayAll: 12_345, RelayToAttackers: 2_469, PubAll: 512, PubToAttackers: 77,
		Attackers: 30, Receivers: 199, MedianAttacker: 81, MedianHonest: 64}))
	golden.Check(t, "", "pushshare", b.String())
}
