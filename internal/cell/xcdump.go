// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

// The cross-check with the specification's toy simulator (the spec repository's toy/), two
// instruments, the dump here and the line in xcheck.go:
//
// SEGMENT_XC_DUMP=<path> writes the network a cell runs on, for the toy to load
// (toy/run.py --topology <path>): gzip'd JSON lines, in this order.
//
//   - "network": the resolved network before anything runs, protocol-neutral (package network's
//     NetworkRecord: the link classes and each node's, up and down rates, the base graph's edges
//     with the latency model's one-way delay). The broadcast bench's catalogue is to write the
//     same record from the same inputs, so the two compare byte for byte.
//   - "shape": the links a variant added on top of the base graph, each with the pass that added
//     it (the column proxy's custody floor, the source's fanout, the repair floor), and the floors.
//   - "faults": the faulty set and its knobs, and each node's push degree.
//   - "das", for a DAS cell: the column proxy's assignment (custody per node, supernodes,
//     reconstructors, row subnets, samplers, the cell and proof sizes).
//   - "net": the first record of the original format, kept as it was and authoritative for what
//     it carries (the toy's xcheck.py loads it): each node's uplink and downlink, every edge after
//     the shaping, each node's push degree, the faulty set with its knobs.
//   - per message, at its publish: for a DAS cell a "block" record (the proposer, the withheld
//     columns, the pre-seeded sets) and one "mesh" record per topic ({msg, topic, pub, mesh}); for a
//     payload cell the "mesh" record as before ({msg, pub, mesh}: the publisher and every node's
//     mesh as it stands then; on seacast-go's Waggle arm, each node's push_out relation instead).
//
// With the dump the toy runs on the cell's graph, latencies, link classes and meshes, so what
// still differs between the two is the link model and the rules, not the topology.
// SEGMENT_XC_DUMP_ONLY=1 writes the resolved records ("network" to "das") and ends the cell before
// the network is built: a resolved network, the rows network included, without a run.
//
// The xcheck line, which internal/cell computes at the horizon (Horizon's Lines) in report.XCheckLine's format,
// per population and for the publisher: what the nodes sent, counted at the stream write after every dispatch-time
// cancel (trace.UploadStat), what they received, and the invariants the specification's rules imply, each a count
// that must be zero:
//
//	budget   relays that pushed one frame more often than their push degree (frames over it);
//	window   nodes whose frames in flight exceeded their hose window;
//	overlap  asks for an id sent while an earlier ask for it was open: inside the discipline
//	         window (SEGMENT_IWANT_DISCIPLINE_MS) and unanswered;
//	late     duplicates their sender popped strictly after the receiver's HAVE for them had
//	         reached it (pops at the same virtual instant, a goroutine-order race, apart as
//	         late_same);
//	fault    frames sent by silent relays, answers sent by withholders, HAVEs sent by mute nodes.
//
// The toy prints the same line from its own counters (toy/xcheck.py), so a reader can set the two
// side by side. Every field is key=value; a reader splits on spaces.

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/diag"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	"github.com/libp2p/go-libp2p/core/peer"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
)

// xcDump is the open SEGMENT_XC_DUMP file; nil when the instrument is off.
type xcDump struct {
	path string
	f    *os.File
	zw   *gzip.Writer
	w    *bufio.Writer
	enc  *json.Encoder
	msgs int
}

type xcEdge struct {
	A   int     `json:"a"`
	B   int     `json:"b"`
	OWD float64 `json:"owd_ms"`
}

type xcNetRecord struct {
	Kind    string   `json:"kind"`
	N       int      `json:"n"`
	Seed    uint64   `json:"seed"`
	Latency string   `json:"latency"`
	Up      []int    `json:"up_bps"`
	Down    []int    `json:"down_bps"`
	Edges   []xcEdge `json:"edges"`
	Budget  []int    `json:"push_degree,omitempty"`
	Faulty  []int    `json:"faulty"`
	Silent  bool     `json:"silent"`
	Mute    bool     `json:"mute"`
	Under   bool     `json:"underreport"`
	NoAck   bool     `json:"noack"`
}

type xcMeshRecord struct {
	Kind string  `json:"kind"`
	Msg  int     `json:"msg"`
	Pub  int     `json:"pub"`
	Mesh [][]int `json:"mesh"`
}

// XcShapeEdge is one link a variant added to the base graph, with the pass that added it.
type XcShapeEdge struct {
	A    int     `json:"a"`
	B    int     `json:"b"`
	OWD  float64 `json:"owd_ms"`
	Pass string  `json:"pass"`
}

// XcShapeRecord is the shaping: the added links and the floors that drew them.
type XcShapeRecord struct {
	Kind        string        `json:"kind"`
	Edges       []XcShapeEdge `json:"edges"`
	Floor       int           `json:"floor"`
	SourceFloor int           `json:"source_floor"`
	RepairFloor int           `json:"repair_floor"`
	SampleCover int           `json:"sample_cover"`
}

// xcFaultsRecord repeats net's fault fields for a reader that takes the resolved records only.
type xcFaultsRecord struct {
	Kind   string `json:"kind"`
	Faulty []int  `json:"faulty"`
	Silent bool   `json:"silent"`
	Mute   bool   `json:"mute"`
	Under  bool   `json:"underreport"`
	NoAck  bool   `json:"noack"`
	Budget []int  `json:"push_degree,omitempty"`
}

// XcDasRecord is the column proxy's assignment: ids are node indices; RowSubnet is null for a
// node in no row subnet; Supernodes are exactly the nodes custodying every column.
type XcDasRecord struct {
	Kind           string  `json:"kind"`
	Columns        int     `json:"columns"`
	Rows           int     `json:"rows"`
	CellBytes      int     `json:"cell_bytes"`
	ProofBytes     int     `json:"proof_bytes"`
	Cgc            int     `json:"cgc"`
	Custody        [][]int `json:"custody"`
	Supernodes     []int   `json:"supernodes"`
	Reconstructors []int   `json:"reconstructors"`
	RowSubnet      []*int  `json:"row_subnet"`
	Samplers       []int   `json:"samplers"`
	RowSubnets     int     `json:"row_subnets"`
	VerifyUS       *struct {
		Fixed   int64 `json:"fixed"`
		PerCell int64 `json:"per_cell"`
	} `json:"verify_us,omitempty"`
}

// XcBlockRecord is one block's publication: who proposes it, which columns the source withholds,
// which nodes hold it from their mempool (every blob, or every blob but the last).
type XcBlockRecord struct {
	Kind      string `json:"kind"`
	Msg       int    `json:"msg"`
	Proposer  int    `json:"proposer"`
	Withheld  []int  `json:"withheld"`
	Preseeded struct {
		Full []int `json:"full"`
		Miss []int `json:"miss"`
	} `json:"preseeded"`
}

// XcTopicMeshRecord is one topic's meshes at a block's publish: a node not in the topic has an
// empty list.
type XcTopicMeshRecord struct {
	Kind  string  `json:"kind"`
	Msg   int     `json:"msg"`
	Topic string  `json:"topic"`
	Pub   int     `json:"pub"`
	Mesh  [][]int `json:"mesh"`
}

// xcDasDumper is an optional variant hook: a variant that runs the column proxy hands the dump
// its state; nil when the cell is not a DAS cell.
type xcDasDumper interface {
	XcDasDump() XcDas
}

// XcDas is the column proxy's state as the dump reads it: the shaping, the assignment, and each block's records.
type XcDas interface {
	XcShape(geo diag.CellGeo) XcShapeRecord
	XcDas() XcDasRecord
	XcBlock(m, pub int) XcBlockRecord
	XcTopicMeshes(m, pub int) []XcTopicMeshRecord
}

// XcDumpOnly is SEGMENT_XC_DUMP_ONLY: write the resolved records and end the cell before the
// network is built.
func XcDumpOnly(t TB) bool {
	t.Helper()
	if scenario.Getenv("SEGMENT_XC_DUMP_ONLY") == "" {
		return false
	}
	if scenario.Getenv("SEGMENT_XC_DUMP") == "" {
		t.Fatal("SEGMENT_XC_DUMP_ONLY needs SEGMENT_XC_DUMP=<path>")
	}
	return true
}

// ResolvedNetworkRecord is the cell's network before anything runs: the link classes LinkClasses
// reads (MeshLinks builds the links from them), the base graph MeshGraph
// drew, the latency model's one-way delays. The same inputs the network is built from, so the record
// and the cell cannot disagree.
func ResolvedNetworkRecord(t TB, p DiffusionParams, base []network.Edge) network.NetworkRecord {
	t.Helper()
	latency := scenario.Getenv("SEGMENT_LATENCY_MODEL")
	if latency == "" {
		latency = fmt.Sprintf("uniform %dms", p.Latency.Milliseconds())
	}
	geo := CellGeoFor(t, p.N, p.Latency)
	rec, err := network.ResolvedNetwork(p.N, p.Seed, MeshGraphSeed(t), ConnectivityDegree(t, p.N), latency,
		linkClasses(t, p.N, p.Rate), base, geo.OneWay)
	if err != nil {
		t.Fatalf("SEGMENT_XC_DUMP: %v", err)
	}
	return rec
}

// Resolved writes the records a reader can have without a run: the network, the shaping, the
// faults and, for a DAS cell, the assignment.
func (d *xcDump) Resolved(t TB, p DiffusionParams, base, edges []network.Edge, v Variant) {
	t.Helper()
	if d == nil {
		return
	}
	d.write(t, ResolvedNetworkRecord(t, p, base))
	geo := CellGeoFor(t, p.N, p.Latency)
	shape := XcShapeRecord{Kind: "shape", Edges: []XcShapeEdge{}}
	var das XcDas
	if dd, ok := v.(xcDasDumper); ok {
		das = dd.XcDasDump()
	}
	if das != nil {
		shape = das.XcShape(geo)
	} else {
		for _, e := range edges[len(base):] {
			shape.Edges = append(shape.Edges, XcShapeEdge{A: e.A, B: e.B, OWD: float64(geo.OneWay(e.A, e.B).Microseconds()) / 1000, Pass: "variant"})
		}
	}
	if len(shape.Edges) != len(edges)-len(base) {
		t.Fatalf("SEGMENT_XC_DUMP: the shape record has %d links, the graph gained %d", len(shape.Edges), len(edges)-len(base))
	}
	d.write(t, shape)
	f := xcFaultsRecord{Kind: "faults", Faulty: []int{}}
	for i := range FailWithholdSet(t, p.N) {
		f.Faulty = append(f.Faulty, i)
	}
	sort.Ints(f.Faulty)
	f.Silent = scenario.Getenv("SEGMENT_FAIL_RELAY_SILENCE") != ""
	f.Mute = scenario.Getenv("SEGMENT_FAIL_MUTE") != ""
	f.Under = scenario.Getenv("SEGMENT_FAIL_UNDERREPORT") != ""
	f.NoAck = scenario.Getenv("SEGMENT_FAIL_NO_ACK") != ""
	if degree := PushDegreeOf(v); degree != nil {
		for i := range p.N {
			f.Budget = append(f.Budget, degree(i))
		}
	}
	d.write(t, f)
	if das != nil {
		d.write(t, das.XcDas())
	}
}

// PublishRecords writes what a block's publish adds: for a DAS cell the block record and one mesh
// record per topic; for a payload cell the mesh record.
func (d *xcDump) PublishRecords(t TB, m, pub int, nw *network.Network, tracers []*trace.RecordingTracer, v Variant) {
	t.Helper()
	if d == nil {
		return
	}
	if dd, ok := v.(xcDasDumper); ok {
		if das := dd.XcDasDump(); das != nil {
			d.write(t, das.XcBlock(m, pub))
			for _, rec := range das.XcTopicMeshes(m, pub) {
				d.write(t, rec)
			}
			d.msgs++
			return
		}
	}
	if md, ok := v.(xcMeshDumper); ok {
		if mesh := md.XcMesh(t); mesh != nil {
			d.write(t, xcMeshRecord{Kind: "mesh", Msg: m, Pub: pub, Mesh: mesh})
			d.msgs++
			return
		}
	}
	d.mesh(t, m, pub, nw, tracers)
}

// xcMeshDumper is an optional variant hook: a variant whose payload takes another graph than gossipsub's mesh hands
// the dump each node's peers on that graph, read at the publish; nil when the mesh is the graph.
type xcMeshDumper interface {
	XcMesh(t TB) [][]int
}

// write encodes one record.
func (d *xcDump) write(t TB, rec any) {
	t.Helper()
	if err := d.enc.Encode(rec); err != nil {
		t.Fatalf("SEGMENT_XC_DUMP: %v", err)
	}
}

// XcDumpOpen opens the dump named by SEGMENT_XC_DUMP, or returns nil.
func XcDumpOpen(t TB) *xcDump {
	t.Helper()
	path := scenario.Getenv("SEGMENT_XC_DUMP")
	if path == "" {
		return nil
	}
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("SEGMENT_XC_DUMP: %v", err)
	}
	zw := gzip.NewWriter(f)
	w := bufio.NewWriterSize(zw, 1<<20)
	return &xcDump{path: path, f: f, zw: zw, w: w, enc: json.NewEncoder(w)}
}

// Net writes the network record: links in node order as MeshLinks built them, the graph's
// connections with their modelled one-way delays, each node's push degree, the faulty set.
func (d *xcDump) Net(t TB, p DiffusionParams, links []simlibp2p.NodeLinkSettingsAndCount, edges []network.Edge, degree func(int) int) {
	t.Helper()
	if d == nil {
		return
	}
	rec := xcNetRecord{Kind: "net", N: p.N, Seed: p.Seed, Latency: scenario.Getenv("SEGMENT_LATENCY_MODEL")}
	if rec.Latency == "" {
		rec.Latency = fmt.Sprintf("uniform %dms", p.Latency.Milliseconds())
	}
	for _, l := range links {
		for range l.Count {
			rec.Up = append(rec.Up, l.LinkSettings.Uplink.BitsPerSecond)
			rec.Down = append(rec.Down, l.LinkSettings.Downlink.BitsPerSecond)
		}
	}
	if len(rec.Up) != p.N {
		t.Fatalf("SEGMENT_XC_DUMP: %d link settings for %d nodes", len(rec.Up), p.N)
	}
	geo := CellGeoFor(t, p.N, p.Latency)
	for _, e := range edges {
		rec.Edges = append(rec.Edges, xcEdge{A: e.A, B: e.B, OWD: float64(geo.OneWay(e.A, e.B).Microseconds()) / 1000})
	}
	if degree != nil {
		for i := range p.N {
			rec.Budget = append(rec.Budget, degree(i))
		}
	}
	rec.Faulty = []int{}
	for i := range FailWithholdSet(t, p.N) {
		rec.Faulty = append(rec.Faulty, i)
	}
	sort.Ints(rec.Faulty)
	rec.Silent = scenario.Getenv("SEGMENT_FAIL_RELAY_SILENCE") != ""
	rec.Mute = scenario.Getenv("SEGMENT_FAIL_MUTE") != ""
	rec.Under = scenario.Getenv("SEGMENT_FAIL_UNDERREPORT") != ""
	rec.NoAck = scenario.Getenv("SEGMENT_FAIL_NO_ACK") != ""
	if err := d.enc.Encode(rec); err != nil {
		t.Fatalf("SEGMENT_XC_DUMP: %v", err)
	}
}

// mesh writes message m's record at its publish: the publisher and every node's mesh peers.
func (d *xcDump) mesh(t TB, m, pub int, nw *network.Network, tracers []*trace.RecordingTracer) {
	t.Helper()
	if d == nil {
		return
	}
	idx := make(map[peer.ID]int, len(nw.Hosts))
	for i, h := range nw.Hosts {
		idx[h.ID()] = i
	}
	rec := xcMeshRecord{Kind: "mesh", Msg: m, Pub: pub, Mesh: make([][]int, len(tracers))}
	for i, tr := range tracers {
		ps := []int{}
		for _, p := range tr.MeshPeerIDs() {
			if j, ok := idx[p]; ok {
				ps = append(ps, j)
			}
		}
		sort.Ints(ps)
		rec.Mesh[i] = ps
	}
	if err := d.enc.Encode(rec); err != nil {
		t.Fatalf("SEGMENT_XC_DUMP: %v", err)
	}
	d.msgs++
}

// Close flushes the dump and logs where it went.
func (d *xcDump) Close(t TB) {
	t.Helper()
	if d == nil {
		return
	}
	for _, err := range []error{d.w.Flush(), d.zw.Close(), d.f.Close()} {
		if err != nil {
			t.Errorf("SEGMENT_XC_DUMP: %v", err)
		}
	}
	t.Logf("      xcheck dump: the network and %d meshes -> %s", d.msgs, d.path)
}

// PushDegreeOf is a variant's per-node push degree, nil when it has none to check.
func PushDegreeOf(v Variant) func(int) int {
	if pd, ok := v.(interface{ PushDegree(i int) int }); ok {
		return pd.PushDegree
	}
	return nil
}

// CellGeoFor reads the latency model NewNetwork builds for n nodes; uniform is the one-way
// delay of the uniform model.
func CellGeoFor(t TB, n int, uniform time.Duration) diag.CellGeo {
	t.Helper()
	if scenario.Getenv("SEGMENT_LATENCY_MODEL") != "geo" {
		return diag.CellGeo{OneWay: func(int, int) time.Duration { return uniform }}
	}
	seed := MeshGraphSeed(t)
	_, _, pair := network.GeoLatencyPair(t, seed, n)
	return diag.CellGeo{Region: network.GeoRegions(seed, n), OneWay: pair}
}

// linkClasses is LinkClasses, which prints the uplink population's line under the heterogeneity sweep.
func linkClasses(t TB, n, defaultRate int) []network.LinkClass {
	t.Helper()
	cs, line := LinkClasses(t, n, defaultRate)
	if line != "" {
		t.Logf("      %s", line)
	}
	return cs
}
