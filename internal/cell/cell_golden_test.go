// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell_test

// The cell's leaves: its switch for structured ids and the wire form's id width and strictness. Under each setting of
// SEGMENT_STRUCTURED_IDS and of the switch a test sets, this test prints whether the cell runs structured ids, how
// many options it installs for them, and, for a whole message and for the first segment of a cut payload with and
// without its prefix, the id the nodes compute (its length and md5) and the id width the wire form reports. It prints
// whether SEGMENT_STRICT makes a run strict. It compares the result with testdata/cell/leaves.golden, byte for byte.
// It was written before these leaves moved out of the harness, and it pins what they gave before the move. The wire
// form's line and the multi-message line are pinned by TestReportGoldenWireForm and TestReportGoldenMessages.
//
// go test -run '^TestCellGolden' ./internal/cell -update-goldens writes the file afresh.

import (
	"crypto/md5"
	"fmt"
	"strings"
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/consensus"
	"github.com/cskiraly/wavetank-simulator/internal/golden"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
)

func TestCellGoldenLeaves(t *testing.T) {
	t.Setenv("SEGMENT_STRUCTURED_IDS", "")
	t.Setenv("SEGMENT_STRICT", "")
	saved := cell.ForceStructuredIDs
	t.Cleanup(func() { cell.ForceStructuredIDs = saved })

	const slot = consensus.Slot(7)
	payload := cell.DeterministicPayload(50000)
	msgs := []struct {
		name string
		data []byte
	}{
		{"whole", cell.WholeArm(t, payload).Msgs[0]},
		{"segment 0, prefixed", cell.SegmentedArmPrefixed(t, payload, 16384, slot, true).Msgs[0]},
		{"segment 0, unprefixed", cell.SegmentedArmPrefixed(t, payload, 16384, slot, false).Msgs[0]},
	}
	var b strings.Builder
	for _, env := range []string{"", "1"} {
		for _, force := range []bool{false, true} {
			t.Setenv("SEGMENT_STRUCTURED_IDS", env)
			cell.ForceStructuredIDs = force
			fmt.Fprintf(&b, "SEGMENT_STRUCTURED_IDS=%q, forced %v: structured %v, %d options\n",
				env, force, cell.StructuredIDs(), len(cell.StructuredIDOpts()))
			for _, m := range msgs {
				topic := workload.Topic()
				id := cell.MsgIDFn()(&pubsubpb.Message{Data: m.data, Topic: &topic})
				fmt.Fprintf(&b, "  %s (%d B): id %d B, md5 %x; id width %d\n",
					m.name, len(m.data), len(id), md5.Sum([]byte(id)), cell.IDWidth(m.data))
			}
		}
	}
	cell.ForceStructuredIDs = saved
	t.Setenv("SEGMENT_STRUCTURED_IDS", "")
	for _, env := range []string{"", "1"} {
		t.Setenv("SEGMENT_STRICT", env)
		fmt.Fprintf(&b, "SEGMENT_STRICT=%q: strict %v\n", env, cell.StrictCells())
	}
	golden.Check(t, "cell", "leaves", b.String())
}
