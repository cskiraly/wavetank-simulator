// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package harness

// The cross-check with the specification's toy simulator (the spec repository's toy/), two
// instruments, the dump here and the line in internal/cell:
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
// With the dump the toy runs on the harness's graph, latencies, link classes and meshes, so what
// still differs between the two is the link model and the rules, not the topology.
// SEGMENT_XC_DUMP_ONLY=1 writes the resolved records ("network" to "das") and ends the cell before
// the network is built: a resolved network, the rows network included, without a run.
//
// The xcheck line, which internal/cell computes at the horizon (cell.Horizon's Lines) in report.XCheckLine's format,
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
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"sort"
	"strconv"
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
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

// xcShapeEdge is one link a variant added to the base graph, with the pass that added it.
type xcShapeEdge struct {
	A    int     `json:"a"`
	B    int     `json:"b"`
	OWD  float64 `json:"owd_ms"`
	Pass string  `json:"pass"`
}

// xcShapeRecord is the shaping: the added links and the floors that drew them.
type xcShapeRecord struct {
	Kind        string        `json:"kind"`
	Edges       []xcShapeEdge `json:"edges"`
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

// xcDasRecord is the column proxy's assignment: ids are node indices; RowSubnet is null for a
// node in no row subnet; Supernodes are exactly the nodes custodying every column.
type xcDasRecord struct {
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

// xcBlockRecord is one block's publication: who proposes it, which columns the source withholds,
// which nodes hold it from their mempool (every blob, or every blob but the last).
type xcBlockRecord struct {
	Kind      string `json:"kind"`
	Msg       int    `json:"msg"`
	Proposer  int    `json:"proposer"`
	Withheld  []int  `json:"withheld"`
	Preseeded struct {
		Full []int `json:"full"`
		Miss []int `json:"miss"`
	} `json:"preseeded"`
}

// xcTopicMeshRecord is one topic's meshes at a block's publish: a node not in the topic has an
// empty list.
type xcTopicMeshRecord struct {
	Kind  string  `json:"kind"`
	Msg   int     `json:"msg"`
	Topic string  `json:"topic"`
	Pub   int     `json:"pub"`
	Mesh  [][]int `json:"mesh"`
}

// xcDasDumper is an optional variant hook: a variant that runs the column proxy hands the dump
// its state; nil when the cell is not a DAS cell.
type xcDasDumper interface {
	xcDasDump() *dasState
}

// xcDumpOnly is SEGMENT_XC_DUMP_ONLY: write the resolved records and end the cell before the
// network is built.
func xcDumpOnly(t *testing.T) bool {
	t.Helper()
	if scenario.Getenv("SEGMENT_XC_DUMP_ONLY") == "" {
		return false
	}
	if scenario.Getenv("SEGMENT_XC_DUMP") == "" {
		t.Fatal("SEGMENT_XC_DUMP_ONLY needs SEGMENT_XC_DUMP=<path>")
	}
	return true
}

// resolvedNetworkRecord is the cell's network before anything runs: the classes meshLinks builds,
// the base graph meshGraph draws, the latency model's one-way delays. The same inputs the network
// is built from, so the record and the cell cannot disagree.
func resolvedNetworkRecord(t *testing.T, p cell.DiffusionParams, base []edge) network.NetworkRecord {
	t.Helper()
	latency := scenario.Getenv("SEGMENT_LATENCY_MODEL")
	if latency == "" {
		latency = fmt.Sprintf("uniform %dms", p.Latency.Milliseconds())
	}
	geo := cellGeoFor(t, p.N, p.Latency)
	rec, err := network.ResolvedNetwork(p.N, p.Seed, cell.MeshGraphSeed(t), cell.ConnectivityDegree(t, p.N), latency,
		linkClasses(t, p.N, p.Rate), base, geo.oneWay)
	if err != nil {
		t.Fatalf("SEGMENT_XC_DUMP: %v", err)
	}
	return rec
}

// Resolved writes the records a reader can have without a run: the network, the shaping, the
// faults and, for a DAS cell, the assignment.
func (d *xcDump) Resolved(tb cell.TB, p cell.DiffusionParams, base, edges []edge, v cell.Variant) {
	t := testT(tb)
	t.Helper()
	if d == nil {
		return
	}
	d.write(t, resolvedNetworkRecord(t, p, base))
	geo := cellGeoFor(t, p.N, p.Latency)
	shape := xcShapeRecord{Kind: "shape", Edges: []xcShapeEdge{}}
	var das *dasState
	if dd, ok := v.(xcDasDumper); ok {
		das = dd.xcDasDump()
	}
	if das != nil {
		shape = das.xcShape(geo)
	} else {
		for _, e := range edges[len(base):] {
			shape.Edges = append(shape.Edges, xcShapeEdge{A: e.A, B: e.B, OWD: float64(geo.oneWay(e.A, e.B).Microseconds()) / 1000, Pass: "variant"})
		}
	}
	if len(shape.Edges) != len(edges)-len(base) {
		t.Fatalf("SEGMENT_XC_DUMP: the shape record has %d links, the graph gained %d", len(shape.Edges), len(edges)-len(base))
	}
	d.write(t, shape)
	f := xcFaultsRecord{Kind: "faults", Faulty: []int{}}
	for i := range cell.FailWithholdSet(t, p.N) {
		f.Faulty = append(f.Faulty, i)
	}
	sort.Ints(f.Faulty)
	f.Silent = scenario.Getenv("SEGMENT_FAIL_RELAY_SILENCE") != ""
	f.Mute = scenario.Getenv("SEGMENT_FAIL_MUTE") != ""
	f.Under = scenario.Getenv("SEGMENT_FAIL_UNDERREPORT") != ""
	f.NoAck = scenario.Getenv("SEGMENT_FAIL_NO_ACK") != ""
	if degree := pushDegreeOf(v); degree != nil {
		for i := range p.N {
			f.Budget = append(f.Budget, degree(i))
		}
	}
	d.write(t, f)
	if das != nil {
		d.write(t, das.xcDas())
	}
}

// PublishRecords writes what a block's publish adds: for a DAS cell the block record and one mesh
// record per topic; for a payload cell the mesh record.
func (d *xcDump) PublishRecords(tb cell.TB, m, pub int, nw *simNetwork, tracers []*recordingTracer, v cell.Variant) {
	t := testT(tb)
	t.Helper()
	if d == nil {
		return
	}
	if dd, ok := v.(xcDasDumper); ok {
		if das := dd.xcDasDump(); das != nil {
			d.write(t, das.xcBlock(m, pub))
			for _, rec := range das.xcTopicMeshes(m, pub) {
				d.write(t, rec)
			}
			d.msgs++
			return
		}
	}
	if md, ok := v.(xcMeshDumper); ok {
		if mesh := md.xcMesh(t); mesh != nil {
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
	xcMesh(t *testing.T) [][]int
}

// write encodes one record.
func (d *xcDump) write(t *testing.T, rec any) {
	t.Helper()
	if err := d.enc.Encode(rec); err != nil {
		t.Fatalf("SEGMENT_XC_DUMP: %v", err)
	}
}

// xcDumpOpen opens the dump named by SEGMENT_XC_DUMP, or returns nil.
func xcDumpOpen(t *testing.T) *xcDump {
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

// Net writes the network record: links in node order as meshLinks built them, the graph's
// connections with their modelled one-way delays, each node's push degree, the faulty set.
func (d *xcDump) Net(tb cell.TB, p cell.DiffusionParams, links []simlibp2p.NodeLinkSettingsAndCount, edges []edge, degree func(int) int) {
	t := testT(tb)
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
	geo := cellGeoFor(t, p.N, p.Latency)
	for _, e := range edges {
		rec.Edges = append(rec.Edges, xcEdge{A: e.A, B: e.B, OWD: float64(geo.oneWay(e.A, e.B).Microseconds()) / 1000})
	}
	if degree != nil {
		for i := range p.N {
			rec.Budget = append(rec.Budget, degree(i))
		}
	}
	rec.Faulty = []int{}
	for i := range cell.FailWithholdSet(t, p.N) {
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
func (d *xcDump) mesh(t *testing.T, m, pub int, nw *simNetwork, tracers []*recordingTracer) {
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
func (d *xcDump) Close(tb cell.TB) {
	t := testT(tb)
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

// pushDegreeOf is a variant's per-node push degree, nil when it has none to check.
func pushDegreeOf(v cell.Variant) func(int) int {
	if pd, ok := v.(interface{ pushDegree(i int) int }); ok {
		return pd.pushDegree
	}
	return nil
}

// xcNetworkDigests pins the resolved-network record (network.ResolvedNetwork, as the dump writes
// it) for a catalogue's comparison: all-home and dcb20 at seeds 7 to 16, dc20 at seed 7,
// 500 nodes, degree 70, geo latency, 50 / 100 Mbps home links. A catalogue that writes the same
// record from the same inputs reproduces these sha256 digests of the JSON line; an empty entry is
// printed by the test, to be pinned.
var xcNetworkDigests = map[string]string{
	"all-home s7":  "2957398135f8eedfd159395c1ba3fcf8c1f9317199b3a763aa1709faeae3ba28",
	"all-home s8":  "178388283a926519aa149a36ee758f49e6d8e07816a70564a852b76cf729a687",
	"all-home s9":  "2c4c2892451da56ffb10e11f0cbfb78c49f2d7a017bbdc827d4288468f2b193f",
	"all-home s10": "43ecb9f484fa558e2e23d44ef291a3c1f55e867314d19d1f89cd29ba53853e7e",
	"all-home s11": "3642da0a3b76fb1158dbf34d82dff6d1efe548ae5b1556d150360c4b88880b8d",
	"all-home s12": "c4458bd9cbc9af69fba6bb43bc2cf28e10d2b0d0224e32d13d56c515622b95a7",
	"all-home s13": "c284087df86e0ca65ee2393ff659e683cf4c17794095a0e29cadfb51f6051224",
	"all-home s14": "85b8c3dc7ae305ad24b6359704cc528ec8ee5d5a01cfb2f760a044fed8a4df4b",
	"all-home s15": "89ef44f37cd8a06e9993936e92a21ecf0ef4b64e4345c83c529360fdaf9dc637",
	"all-home s16": "5cb9fd18d11d79fca27a2534d502306c268abfc082fd86b0d65b304070dec61a",
	"dcb20 s7":     "25f116a66f9e8a1fa52d3cfeb3bbef8d31413647ce8beebccf3d8c636ef567d1",
	"dcb20 s8":     "99c0cb80bde26227a79b8ec5ba27b864e7b74c64141b7c8bfb7999289ec39d03",
	"dcb20 s9":     "f3bbb3dbf0197c8697e23476bcb9dc5c53f13627717897625844d08c39e83f55",
	"dcb20 s10":    "e305f1353586efece4fa2fbd7a58080839867e113fb593701b0579b36e48875d",
	"dcb20 s11":    "00c439340c399ef261c6d7d0509eb1733010355d3f8c5b9e69ffebae573c7820",
	"dcb20 s12":    "bd5fd0d3d8cc089dff078c76c361ae6261bab533e6dcf2aab2b975714f5ab2e4",
	"dcb20 s13":    "3cb37f4b3bee3959d11c3a698fba38bbe9e304d65bd649556e9420da3e711c58",
	"dcb20 s14":    "4a1c4fffe0390aeb0dff216b9d5beb1acec3acd83f30b6b35805b86dcff740fd",
	"dcb20 s15":    "27664d793fab6b7e6a29481e1591f9643ee0329f0c3ed438c7019f5820a788ce",
	"dcb20 s16":    "6efb80b04e76319335b2a88d3d221dc097aa0abaa90f92049396bf9d586f17a6",
	"dc20 s7":      "ceb8fca426c4c54e388cd665489d31aacaf28b33adc4253b9aaddcd9596b7cb2",
}

// TestXcNetworkRecordDigests checks the record's determinism and shape, and its digests.
func TestXcNetworkRecordDigests(t *testing.T) {
	t.Setenv("SEGMENT_LATENCY_MODEL", "geo")
	t.Setenv("SEGMENT_DEGREE", "70")
	t.Setenv("SEGMENT_UP_MBPS", "50")
	t.Setenv("SEGMENT_DOWN_MBPS", "100")
	nets := []struct{ name, dcPct, builder string }{{"all-home", "", ""}, {"dcb20", "20", "1000"}, {"dc20", "20", ""}}
	missing := 0
	for _, nw := range nets {
		seeds := []int{7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
		if nw.name == "dc20" {
			seeds = []int{7}
		}
		for _, seed := range seeds {
			t.Setenv("SEGMENT_DATACENTER_PCT", nw.dcPct)
			t.Setenv("SEGMENT_BUILDER_UP_MBPS", nw.builder)
			t.Setenv("SEGMENT_SEED", strconv.Itoa(seed))
			p := cell.DiffusionParams{N: 500, Rate: 50 * simlibp2p.OneMbps, Latency: defaultLatency, Seed: uint64(seed)} // lint:ignore uintcast -- a seed.
			enc := func() []byte {
				var buf bytes.Buffer
				rec := resolvedNetworkRecord(t, p, meshGraph(t, p.N))
				if err := network.WriteNetwork(&buf, rec); err != nil {
					t.Fatal(err)
				}
				if len(rec.Edges) != p.N*70/2 {
					t.Fatalf("%s seed %d: %d edges, want %d", nw.name, seed, len(rec.Edges), p.N*70/2)
				}
				if !slices.Equal(rec.Up, nodeUplinks(meshLinks(t, p.N, p.Rate))) {
					t.Fatalf("%s seed %d: the record's uplinks differ from meshLinks'", nw.name, seed)
				}
				return buf.Bytes()
			}
			a, b := enc(), enc()
			if !bytes.Equal(a, b) {
				t.Fatalf("%s seed %d: two builds of the record differ", nw.name, seed)
			}
			key := fmt.Sprintf("%s s%d", nw.name, seed)
			sum := fmt.Sprintf("%x", sha256.Sum256(a))
			if want, ok := xcNetworkDigests[key]; ok && want != "" {
				if want != sum {
					t.Errorf("%s: digest %s, pinned %s", key, sum[:16], want[:16])
				}
			} else {
				missing++
				t.Logf("pin: %q: %q,", key, sum)
			}
		}
	}
	if missing > 0 {
		t.Logf("%d digests not pinned yet", missing)
	}
}
