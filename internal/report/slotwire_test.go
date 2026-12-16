// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package report

import (
	"fmt"
	"strings"
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/golden"
)

// TestSlotWireLines feeds the wire lines the values of TestReportGoldenWire's cases (report_golden_test.go), so its
// golden is that test's, byte for byte.
func TestSlotWireLines(t *testing.T) {
	var b strings.Builder
	fmt.Fprintln(&b, WireTierLine(WireTier{Name: "pools", Nodes: 12,
		Socket: MedP99{P50: 1_234_567, P99: 9_876_543}, Packets: MedP99{P50: 1_001, P99: 7_777},
		DownDrops: MedP99{P50: 0, P99: 3}, UpDrops: MedP99{P50: 1, P99: 12}, QUICRx: MedP99{P50: 1_300_000, P99: 9_999_999},
		LostToward: MedP99{P50: 0, P99: 4_096}, LostOwn: MedP99{P50: 1_200, P99: 65_536},
		Sum: WireSums{Link: 123_456_789_012, Socket: 98_765_432_109, Packets: 1_234_567, DownDrops: 17, UpDrops: 99,
			QUICRx: 87_654_321_098, LostToward: 1_048_576, LostOwn: 2_097_152, Data: 55_555_555, Ctrl: 4_444_444,
			Frames: 333_333, Whole: 22_222_222}}))
	fmt.Fprintln(&b, WireTierLine(WireTier{Name: "vps", Nodes: 0}))
	fmt.Fprintln(&b, WireNetworkLine(WireNetwork{Link: 123_456_789_012, LinkHelper: 123_456_789_013, Socket: 98_765_432_109,
		SocketHelper: 98_765_432_109, DownDrops: 17, UpDrops: 99, QUICTx: 88_000_000_000, QUICRx: 87_654_321_098,
		LostOwn: 2_097_152, LostToward: 1_048_576, LostOutside: 1_048_576, Data: 55_555_555, Ctrl: 4_444_444,
		WrittenData: 66_666_666, WrittenFrames: 333_334, WrittenAll: 77_777_777, Closed: 2, Opened: 5, OverLink: 1,
		Backwards: 3}))
	fmt.Fprintln(&b, WireNetworkLine(WireNetwork{}))
	fmt.Fprintln(&b, WireNoCountersLine(100, 100, 99, 0, 100))
	fmt.Fprintln(&b, WireNoTracerLine(100, 99, 100, 100))
	fmt.Fprintln(&b, WireNoReadLine(0, 100, 100))
	golden.Check(t, "", "slotwire", b.String())
}
