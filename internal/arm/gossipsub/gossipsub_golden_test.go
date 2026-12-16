// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package gossipsub_test

// The gossipsub settings under their knobs. This test reads the mesh parameters, the overrides, the processing cost and
// the number of options each setting builds, under the default and under each knob that changes them, and compares
// the result with testdata/gossipsub/settings.golden, byte for byte. It was written before the settings moved out of
// the harness, and it pins what they gave before the move. The options themselves are opaque (functions on a
// PubSub), so for them it pins only how many each builder returns; the phase arm's parameters it reads through
// gossipsub.PhaseParams, which gossipsub.PhaseParamsOpts wraps.
//
// go test -run '^TestGossipsubGolden' ./internal/arm/gossipsub -update-goldens writes the file afresh.

import (
	"fmt"
	"strings"
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/golden"
)

// gossipsubGoldenKnobs are the knobs the settings read; each case sets them all, unset ("") but for its own.
var gossipsubGoldenKnobs = []string{
	"SEGMENT_MESH_D", "SEGMENT_IDONTWANT_THRESHOLD", "SEGMENT_FAIL_QUEUE_SIZE", "SEGMENT_ANNOUNCE_EXTRA",
	"SEGMENT_PROC_US", "SEGMENT_PROC_WORKERS", "SEGMENT_MAX_IHAVE_MESSAGES", "SEGMENT_MAX_IDONTWANT_MESSAGES",
	"SEGMENT_HEARTBEAT_PHASE",
}

func TestGossipsubGoldenSettings(t *testing.T) {
	cases := []struct{ label, knob, value string }{
		{"default", "", ""},
		{"mesh degree 6", "SEGMENT_MESH_D", "6"},
		{"mesh degree 12", "SEGMENT_MESH_D", "12"},
		{"IDONTWANT threshold 0", "SEGMENT_IDONTWANT_THRESHOLD", "0"},
		{"IDONTWANT threshold 2000", "SEGMENT_IDONTWANT_THRESHOLD", "2000"},
		{"queue size 32", "SEGMENT_FAIL_QUEUE_SIZE", "32"},
		{"announce extra none", "SEGMENT_ANNOUNCE_EXTRA", "none"},
		{"announce extra all", "SEGMENT_ANNOUNCE_EXTRA", "all"},
		{"processing 250us", "SEGMENT_PROC_US", "250"},
		{"processing workers 2", "SEGMENT_PROC_WORKERS", "2"},
		{"max IHAVE messages 64", "SEGMENT_MAX_IHAVE_MESSAGES", "64"},
		{"max IDONTWANT messages 5000", "SEGMENT_MAX_IDONTWANT_MESSAGES", "5000"},
		{"heartbeat phase lockstep", "SEGMENT_HEARTBEAT_PHASE", "lockstep"},
		{"heartbeat phase random-last", "SEGMENT_HEARTBEAT_PHASE", "random-last"},
	}
	var b strings.Builder
	for _, c := range cases {
		t.Run(c.label, func(t *testing.T) {
			for _, k := range gossipsubGoldenKnobs {
				t.Setenv(k, "")
			}
			if c.knob != "" {
				t.Setenv(c.knob, c.value)
			}
			fmt.Fprintf(&b, "== %s", c.label)
			if c.knob != "" {
				fmt.Fprintf(&b, " (%s=%s)", c.knob, c.value)
			}
			fmt.Fprintf(&b, "\nmesh params: %+v\n", gossipsub.MeshParams())
			fmt.Fprintf(&b, "phase params: %+v\n", gossipsub.PhaseParams(t))
			fmt.Fprintf(&b, "overrides: %+v\n", gossipsub.MeshOverrides())
			fmt.Fprintf(&b, "announce extra: %s\n", gossipsub.AnnounceExtra())
			fmt.Fprintf(&b, "processing: cost %v, workers %d\n", gossipsub.ProcCost(), gossipsub.ProcWorkers())
			fmt.Fprintf(&b, "options: production %d, phase params %d, pace %d, phase last %d\n",
				len(gossipsub.ProductionOpts()), len(gossipsub.PhaseParamsOpts(t)), len(gossipsub.PaceOpts(t, 3, 1024)),
				len(gossipsub.PhaseLastOpts(3, 1024)))
		})
	}
	golden.Check(t, "gossipsub", "settings", b.String())
}
