// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package report

import (
	"fmt"
	"strings"
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/golden"
)

// TestAnnounceLine feeds AnnounceLine the values of TestReportGoldenAnnounce's cases (report_golden_test.go), so
// its golden is that test's, byte for byte.
func TestAnnounceLine(t *testing.T) {
	cases := []struct {
		name string
		a    Announce
	}{
		{"none", Announce{}},
		{"ignored", Announce{}},
		{"few", Announce{Pairs: 5, RPCs: 18, IHaves: 5,
			All: AnnounceDist{2, 11, 11, 11, 1.0 / 5}, IHave: AnnounceDist{1, 2, 2, 2, 0}}},
		{"spread", Announce{Pairs: 100, RPCs: 5050, IHaves: 1650,
			All: AnnounceDist{51, 91, 100, 100, 90.0 / 100}, IHave: AnnounceDist{17, 30, 33, 33, 68.0 / 100}}},
		{"overflow", Announce{Pairs: 4, RPCs: 1556, IHaves: 555,
			All: AnnounceDist{255, 255, 255, 1000, 3.0 / 4}, IHave: AnnounceDist{254, 255, 255, 300, 2.0 / 4}}},
	}
	var b strings.Builder
	for _, c := range cases {
		fmt.Fprintf(&b, "%s: %s\n", c.name, AnnounceLine(c.a))
	}
	golden.Check(t, "", "announce", b.String())
}
