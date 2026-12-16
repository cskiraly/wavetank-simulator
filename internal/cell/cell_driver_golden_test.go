// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell_test

// The driver's pieces that return values, which no other golden pins: the graph a variant shapes from the base links
// (cell.ShapedGraph), every node's mesh degree read from its tracer (cell.MeshSizes), and a cell's message plan read
// from its knobs (cell.MessagePlanFromEnv). This test prints, on fixed inputs only: cell.ShapedGraph for a variant
// that shapes no edges and for variants that rewrite the slice they are given in place, drop and add edges, or return
// none, each with the base links printed after it; cell.MeshSizes on tracers grafted and pruned by hand, a peer
// grafted twice among them; and cell.MessagePlanFromEnv on valid values of SEGMENT_MESSAGES, SEGMENT_MESSAGE_GAP_MS
// and SEGMENT_PUBLISHER. A refused value would fail the test itself, so none is tried. The rest of the driver runs a
// network and is checked by the smoke cells. It compares the result with testdata/cell/driver.golden, byte for byte.
// It was written before the driver moved out of the harness, and it pins what these pieces gave before the move.
//
// go test -run '^TestCellGolden' ./internal/cell -update-goldens writes the file afresh.

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/golden"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	"github.com/libp2p/go-libp2p/core/peer"
)

// goldenVariant is a variant that shapes no edges. cell.ShapedGraph only asks whether a variant shapes, so the embedded
// interface is left nil and no other method is called.
type goldenVariant struct{ cell.Variant }

// goldenShaper is a variant whose ShapeEdges is shape.
type goldenShaper struct {
	cell.Variant
	shape func([]network.Edge) []network.Edge
}

func (v goldenShaper) ShapeEdges(edges []network.Edge) []network.Edge { return v.shape(edges) }

func TestCellGoldenDriver(t *testing.T) {
	var b strings.Builder

	// The graph a variant shapes from the base links.
	base := []network.Edge{{A: 0, B: 1}, {A: 0, B: 2}, {A: 1, B: 2}, {A: 2, B: 3}}
	for _, c := range []struct {
		name string
		v    cell.Variant
		base []network.Edge
	}{
		{"no shaper", goldenVariant{}, base},
		{"no shaper, no base links", goldenVariant{}, nil},
		{"a shaper that rewrites its slice in place", goldenShaper{shape: func(es []network.Edge) []network.Edge {
			for i := range es {
				es[i].B = 3
			}
			return es
		}}, base},
		{"a shaper that drops node 1's links and adds one", goldenShaper{shape: func(es []network.Edge) []network.Edge {
			var out []network.Edge
			for _, e := range es {
				if e.A != 1 && e.B != 1 {
					out = append(out, e)
				}
			}
			return append(out, network.Edge{A: 1, B: 3})
		}}, base},
		{"a shaper that returns no edges", goldenShaper{shape: func([]network.Edge) []network.Edge { return nil }}, base},
	} {
		before := fmt.Sprint(c.base)
		got := cell.ShapedGraph(t, 4, c.v, c.base)
		fmt.Fprintf(&b, "shapedGraph, %s: %v (%d edges, nil %v); base after: %v\n", c.name, got, len(got), got == nil,
			c.base)
		if after := fmt.Sprint(c.base); after != before {
			t.Errorf("shapedGraph changed the base links of %q: %s, was %s", c.name, after, before)
		}
	}

	// Every node's mesh degree, read from its tracer. Node 0 grafts three peers; node 1 grafts two and prunes one;
	// node 2 grafts one peer twice and prunes it once, so it is still a mesh peer; node 3 grafts none; node 4 grafts
	// in two topics.
	ids := []peer.ID{"a", "b", "c"}
	tracers := make([]*trace.RecordingTracer, 5)
	for i := range tracers {
		tracers[i] = trace.NewRecordingTracer()
	}
	for _, p := range ids {
		tracers[0].Graft(p, "t")
	}
	tracers[1].Graft(ids[0], "t")
	tracers[1].Graft(ids[1], "t")
	tracers[1].Prune(ids[0], "t")
	tracers[2].Graft(ids[2], "t")
	tracers[2].Graft(ids[2], "t")
	tracers[2].Prune(ids[2], "t")
	tracers[4].Graft(ids[0], "t")
	tracers[4].Graft(ids[1], "u")
	fmt.Fprintf(&b, "meshSizes: %v\n", cell.MeshSizes(tracers))
	fmt.Fprintf(&b, "meshSizes, no tracers: %v\n", cell.MeshSizes(nil))

	// A cell's message plan from its knobs, at n = 100 and a deadline of 8 s. Knobs that would refuse a plan whose
	// publisher is not node 0 are cleared first, so the environment the test runs in cannot fail it.
	for _, k := range []string{"SEGMENT_BUILDER_UP_MBPS", "SEGMENT_DISPATCH_CREDITS_SOURCE", "SEGMENT_HOSE_SOURCE_ONLY",
		"SEGMENT_PAIR", "SEGMENT_A_PHASE_R_FAST"} {
		t.Setenv(k, "")
	}
	for _, c := range []struct{ msgs, gap, pub string }{
		{"", "", ""},
		{"3", "", ""},
		{"3", "9000", ""},
		{"1", "1", "fixed"},
		{"4", "", "rotate"},
		{"3", "", "rotate"},
		{"2", "", "7"},
		{"1", "", "99"},
		{"1", "", "0"},
	} {
		t.Setenv("SEGMENT_MESSAGES", c.msgs)
		t.Setenv("SEGMENT_MESSAGE_GAP_MS", c.gap)
		t.Setenv("SEGMENT_PUBLISHER", c.pub)
		p := cell.MessagePlanFromEnv(t, 100, 8*time.Second)
		fmt.Fprintf(&b, "messagePlanFromEnv, MESSAGES=%q GAP_MS=%q PUBLISHER=%q: pubs %v gap %v node %d rotate %v\n",
			c.msgs, c.gap, c.pub, p.Pubs, p.Gap, p.Node, p.Rotate)
	}
	golden.Check(t, "cell", "driver", b.String())
}
