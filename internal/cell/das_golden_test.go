// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell_test

// The DAS cell (the column proxy) on fixed inputs: the knobs as cell.DasFromEnv reads them, the column encodings (node ids,
// custody, row subnets, roots, commitments, stub proofs, the slot check), two blocks of cells and of sidecars with the
// stub verifiers' verdicts on them and on changed copies, the cell's state on 100 nodes under four configurations (the
// custody draw, supernodes, pre-seeding, the rows network, the graph's shaping, the graph line, the withholding known
// answer, and the cross-check's four records), the tracer fed fixed events, the trace file, and the verification
// cost's calls in a bubble. What needs a running network (join, settle, publish, the watchers, reconstruction and the
// block line) is left to the smoke cells.
//
// go test -run '^TestDasGolden' ./internal/cell -update-goldens writes the file afresh.

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/clp2pinterface"
	"github.com/cskiraly/wavetank-simulator/internal/consensus"
	"github.com/cskiraly/wavetank-simulator/internal/diag"
	"github.com/cskiraly/wavetank-simulator/internal/golden"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
)

// dasGoldenDigest is the first 8 bytes of a SHA-256 over the parts, each prefixed with its length, in hex.
func dasGoldenDigest(parts ...[]byte) string {
	h := sha256.New()
	for _, p := range parts {
		var n [8]byte
		binary.LittleEndian.PutUint64(n[:], uint64(len(p)))
		h.Write(n[:])
		h.Write(p)
	}
	return fmt.Sprintf("%x", h.Sum(nil)[:8])
}

// dasGoldenJSON is a record's JSON length and digest.
func dasGoldenJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%d B, digest %s", len(b), dasGoldenDigest(b))
}

// dasGoldenConfig names every field of a config, so that the line does not move when the fields are renamed.
func dasGoldenConfig(c *cell.DasConfig) string {
	if c == nil {
		return "nil"
	}
	return fmt.Sprintf("rows %d, cell bytes %d, cgc %d, floor %d, source floor %d, preseed full %d miss %d, withhold %d, "+
		"supernodes %d %%, verify workers %d batch %d, row subnets %d, reconstructors %d %%, repair floor %d, preseed delay %v, "+
		"recon delay %v jitter %v, verify fixed %v per cell %v wait %v, trace %q, sidecars %v, verify adapt %v, recon by column %v; "+
		"verifies %v, cells a message %d",
		c.Rows, c.CellBytes, c.Cgc, c.Floor, c.SourceFloor, c.PreseedFull, c.PreseedMiss, c.Withhold, c.SuperPct,
		c.VerifyWorkers, c.VerifyBatch, c.RowSubnets, c.ReconPct, c.RepairFloor, c.PreseedDelay, c.ReconDelay,
		c.ReconJitter, c.VerifyFixed, c.VerifyPerCell, c.VerifyWait, c.Trace, c.Sidecars, c.VerifyAdapt, c.ReconByColumn,
		c.Verifies(), c.MsgCells())
}

// dasGoldenKnobs is every knob cell.DasFromEnv reads, and the two it checks against.
var dasGoldenKnobs = []string{"SEGMENT_DAS", "SEGMENT_DAS_ROWS", "SEGMENT_DAS_CELL_BYTES", "SEGMENT_DAS_CGC", "SEGMENT_DAS_FLOOR",
	"SEGMENT_DAS_SOURCE_FLOOR", "SEGMENT_DAS_WITHHOLD", "SEGMENT_DAS_SUPERNODES", "SEGMENT_DAS_PRESEED_MS", "SEGMENT_DAS_RECON_MS",
	"SEGMENT_DAS_RECON_JITTER_MS", "SEGMENT_DAS_PRESEED", "SEGMENT_DAS_TRACE", "SEGMENT_DAS_ROW_SUBNETS", "SEGMENT_DAS_RECONSTRUCTORS",
	"SEGMENT_DAS_REPAIR_FLOOR", "SEGMENT_DAS_ROWS_MODE", "SEGMENT_DAS_RECON_ORDER", "SEGMENT_DAS_VERIFY_US",
	"SEGMENT_DAS_VERIFY_WORKERS", "SEGMENT_DAS_VERIFY_BATCH", "SEGMENT_DAS_VERIFY_WAIT_US", "SEGMENT_DAS_VERIFY_ADAPT",
	"SEGMENT_XC_DUMP_ONLY", "SEGMENT_STRUCTURED_IDS", "SEGMENT_DEADLINE_MS", "SEGMENT_PROC_US"}

// dasGoldenSegment re-encodes a cell's segment with one byte changed at off.
func dasGoldenSegment(t *testing.T, wire []byte, off int) []byte {
	t.Helper()
	decoded, err := clp2pinterface.DecodeSnappy(wire, consensus.MaxPayloadSize)
	if err != nil {
		t.Fatal(err)
	}
	seg := bytes.Clone(decoded[workload.SSZBytesFieldOffset:])
	seg[off] ^= 1
	var buf bytes.Buffer
	if _, err := clp2pinterface.EncodeGossip(&buf, &consensus.ExecutionPayloadSegment{Segment: seg}); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// dasGoldenSidecar re-encodes a sidecar after change.
func dasGoldenSidecar(t *testing.T, wire []byte, change func(*consensus.DataColumnSidecar)) []byte {
	t.Helper()
	sc := &consensus.DataColumnSidecar{}
	if err := clp2pinterface.DecodeGossip(wire, sc); err != nil {
		t.Fatal(err)
	}
	change(sc)
	var buf bytes.Buffer
	if _, err := clp2pinterface.EncodeGossip(&buf, sc); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// dasGoldenArm is an arm's name, counts and digest, and whether its known map indexes every message.
func dasGoldenArm(a cell.WireArm) string {
	off := 0
	for i, m := range a.Msgs {
		if a.Known[trace.DigestOf(m)] != i {
			off++
		}
	}
	return fmt.Sprintf("%q: %d messages, need %d, total %d, max %d, known %d (%d off their index), digest %s",
		a.Name, len(a.Msgs), a.Need, a.Total, a.Max, len(a.Known), off, dasGoldenDigest(a.Msgs...))
}

// TestDasGolden pins the DAS cell's parts on fixed inputs (the file's head says which).
func TestDasGolden(t *testing.T) {
	var b strings.Builder
	setKnobs := func(env map[string]string) {
		for _, k := range dasGoldenKnobs {
			t.Setenv(k, env[k])
		}
	}

	// The knobs, on the whole arm.
	b.WriteString("== dasFromEnv\n")
	for _, c := range []struct {
		name string
		env  map[string]string
	}{
		{"unset", map[string]string{}},
		{"defaults", map[string]string{"SEGMENT_DAS": "columns"}},
		{"every running knob", map[string]string{"SEGMENT_DAS": "columns", "SEGMENT_DAS_ROWS": "16", "SEGMENT_DAS_CELL_BYTES": "1024",
			"SEGMENT_DAS_CGC": "16", "SEGMENT_DAS_FLOOR": "5", "SEGMENT_DAS_SOURCE_FLOOR": "3", "SEGMENT_DAS_WITHHOLD": "4",
			"SEGMENT_DAS_SUPERNODES": "10", "SEGMENT_DAS_PRESEED_MS": "150", "SEGMENT_DAS_RECON_MS": "900",
			"SEGMENT_DAS_RECON_JITTER_MS": "100", "SEGMENT_DAS_PRESEED": "40,10", "SEGMENT_DAS_TRACE": "/x/tr",
			"SEGMENT_DAS_RECON_ORDER": "column", "SEGMENT_DAS_VERIFY_US": "2300,200", "SEGMENT_DAS_VERIFY_WORKERS": "2",
			"SEGMENT_DAS_VERIFY_BATCH": "64", "SEGMENT_DAS_VERIFY_WAIT_US": "5000", "SEGMENT_DAS_VERIFY_ADAPT": "1"}},
		{"the rows network, dump only", map[string]string{"SEGMENT_DAS": "columns", "SEGMENT_XC_DUMP_ONLY": "1",
			"SEGMENT_DAS_ROW_SUBNETS": "32", "SEGMENT_DAS_RECONSTRUCTORS": "10", "SEGMENT_DAS_REPAIR_FLOOR": "1",
			"SEGMENT_DAS_ROWS_MODE": "floors", "SEGMENT_DAS_RECON_ORDER": "row"}},
		{"a short deadline", map[string]string{"SEGMENT_DAS": "columns", "SEGMENT_DEADLINE_MS": "1500"}},
	} {
		setKnobs(c.env)
		fmt.Fprintf(&b, "%s: %s\n", c.name, dasGoldenConfig(cell.DasFromEnv(t, []string{"whole"})))
	}
	setKnobs(map[string]string{})

	// The encodings.
	b.WriteString("== encodings\n")
	fmt.Fprintf(&b, "columns %d, proof bytes %d, topic of column 3 %q\nlabels: %q; %q\n", workload.DasColumns, workload.DasProofBytes, workload.DasTopic(3), cell.DasLabel, cell.DasSidecarLabel)
	for i := range 4 {
		id := workload.DasNodeID(7, i)
		fmt.Fprintf(&b, "node %d: id %x; row subnet of 32 %d, of 128 %d\n", i, id[:], workload.DasRowSubnet(id, 32), workload.DasRowSubnet(id, 128))
		for _, cgc := range []int{1, 4, 8, 64, 128} {
			cols, err := workload.DasCustodyOf(id, cgc)
			if err != nil {
				t.Fatal(err)
			}
			head := cols
			if len(head) > 8 {
				head = head[:8]
			}
			fmt.Fprintf(&b, "  custody of %d groups: %d columns, first %v, digest %s\n", cgc, len(cols), head, dasGoldenDigest([]byte(fmt.Sprint(cols))))
		}
	}
	if _, err := workload.DasCustodyOf(workload.DasNodeID(7, 1), 129); err != nil {
		fmt.Fprintf(&b, "custody of 129 groups: error %v\n", err)
	} else {
		b.WriteString("custody of 129 groups: no error\n")
	}
	root := workload.CellBlockRoot(consensus.Slot(2048))
	fmt.Fprintf(&b, "block root of slot 2048 %x\n", root[:])
	for _, c := range []int{0, 5, 127} {
		cr := workload.DasColumnRoot(root, c)
		fmt.Fprintf(&b, "column root %d: %x\n", c, cr[:])
	}
	for _, r := range []int{0, 31, -1, -1003} {
		fmt.Fprintf(&b, "commitment %d: %x\n", r, workload.DasCommitment(root, r))
	}
	fmt.Fprintf(&b, "stub proof: %x\n", workload.DasStubProof([]byte("prefix"), []byte("cell")))
	k := workload.SegKey{Slot: 2048, BlockRoot: root, Group: workload.DasColumnRoot(root, 5), Index: 3}
	k2 := k
	k2.Slot = 2049
	fmt.Fprintf(&b, "slot check: own slot %v, another slot %v\n", workload.DasSlotOK(k), workload.DasSlotOK(k2))

	// Two blocks of cells and their stub verdicts.
	b.WriteString("== blocks\n")
	cells := &cell.DasConfig{Rows: 32, CellBytes: 2048}
	sides := &cell.DasConfig{Rows: 32, CellBytes: 2048, Sidecars: true}
	for _, m := range []int{1, 2} {
		blk := cell.DasBuild(t, cells, m)
		var wire [][]byte
		for c := range blk.Wire {
			wire = append(wire, blk.Wire[c]...)
		}
		var roots [][]byte
		for _, r := range blk.Roots {
			roots = append(roots, r[:])
		}
		fmt.Fprintf(&b, "block %d: slot %d, index %d, root %x, roots digest %s, wire digest %s, sidecars %d\n  cells arm %s\n  the arm it carries: %q\n",
			m, blk.Slot, blk.Index, blk.BlockRoot[:], dasGoldenDigest(roots...), dasGoldenDigest(wire...), len(blk.Side),
			dasGoldenArm(blk.Arm), blk.MsgArm(cells).Name)
		ok, wrong := 0, 0
		for c := range workload.DasColumns {
			for r := range cells.Rows {
				if workload.DasVerify(blk.Wire[c][r], c, cells.Rows, cells.CellBytes) {
					ok++
				}
				if workload.DasVerify(blk.Wire[c][r], (c+1)%workload.DasColumns, cells.Rows, cells.CellBytes) {
					wrong++
				}
			}
		}
		fmt.Fprintf(&b, "  verified on their columns %d, on the next column %d\n", ok, wrong)
	}
	blk := cell.DasBuild(t, cells, 1)
	w := blk.Wire[5][3]
	fmt.Fprintf(&b, "cell 5/3: rows 3 %v, cell bytes 2047 %v; changed in the prefix's first byte %v, its last %v, the cell %v, the proof %v\n",
		workload.DasVerify(w, 5, 3, 2048), workload.DasVerify(w, 5, 32, 2047),
		workload.DasVerify(dasGoldenSegment(t, w, 0), 5, 32, 2048), workload.DasVerify(dasGoldenSegment(t, w, workload.PrefixLen-1), 5, 32, 2048),
		workload.DasVerify(dasGoldenSegment(t, w, workload.PrefixLen+10), 5, 32, 2048), workload.DasVerify(dasGoldenSegment(t, w, workload.PrefixLen+2048), 5, 32, 2048))
	for _, m := range []int{1, 2} {
		blk := cell.DasBuild(t, sides, m)
		fmt.Fprintf(&b, "sidecar block %d: side digest %s\n  cells arm %s\n  sidecars arm %s\n  the arm it carries: %q\n",
			m, dasGoldenDigest(blk.Side...), dasGoldenArm(blk.Arm), dasGoldenArm(blk.SideArm), blk.MsgArm(sides).Name)
		ok, wrong := 0, 0
		for c := range workload.DasColumns {
			if workload.DasVerifySidecar(blk.Side[c], c, sides.Rows, sides.CellBytes) {
				ok++
			}
			if workload.DasVerifySidecar(blk.Side[c], (c+1)%workload.DasColumns, sides.Rows, sides.CellBytes) {
				wrong++
			}
		}
		fmt.Fprintf(&b, "  verified on their columns %d, on the next column %d\n", ok, wrong)
	}
	sblk := cell.DasBuild(t, sides, 1)
	s := sblk.Side[7]
	fmt.Fprintf(&b, "sidecar 7: rows 31 %v, cell bytes 2047 %v; a cell changed %v, a proof changed %v, the body root changed %v, a row dropped %v, not a sidecar %v\n",
		workload.DasVerifySidecar(s, 7, 31, 2048), workload.DasVerifySidecar(s, 7, 32, 2047),
		workload.DasVerifySidecar(dasGoldenSidecar(t, s, func(sc *consensus.DataColumnSidecar) { sc.Column[3][0] ^= 1 }), 7, 32, 2048),
		workload.DasVerifySidecar(dasGoldenSidecar(t, s, func(sc *consensus.DataColumnSidecar) { sc.KzgProofs[3][0] ^= 1 }), 7, 32, 2048),
		workload.DasVerifySidecar(dasGoldenSidecar(t, s, func(sc *consensus.DataColumnSidecar) { sc.SignedBlockHeader.Message.BodyRoot[0] ^= 1 }), 7, 32, 2048),
		workload.DasVerifySidecar(dasGoldenSidecar(t, s, func(sc *consensus.DataColumnSidecar) {
			sc.Column, sc.KzgProofs = sc.Column[:31], sc.KzgProofs[:31]
		}), 7, 32, 2048),
		workload.DasVerifySidecar(blk.Wire[7][0], 7, 32, 2048))

	// The cell's state on 100 nodes at seed 7.
	b.WriteString("== state\n")
	base, err := network.RandomRegular(100, 20, 7)
	if err != nil {
		t.Fatal(err)
	}
	geo := diag.CellGeo{OneWay: func(i, j int) time.Duration { return time.Duration(i+2*j) * time.Millisecond / 3 }}
	for _, c := range []struct {
		name string
		cfg  *cell.DasConfig
	}{
		{"floors", &cell.DasConfig{Rows: 32, CellBytes: 2048, Cgc: 8, Floor: 6, SourceFloor: 2, PreseedDelay: 100 * time.Millisecond}},
		{"pre-seeded", &cell.DasConfig{Rows: 32, CellBytes: 2048, Cgc: 8, Floor: 6, SourceFloor: 2, PreseedFull: 50, PreseedMiss: 10, PreseedDelay: 100 * time.Millisecond}},
		{"supernodes, withheld", &cell.DasConfig{Rows: 32, CellBytes: 2048, Cgc: 16, Floor: 4, SourceFloor: 3, SuperPct: 10, Withhold: 4,
			VerifyFixed: 2300 * time.Microsecond, VerifyPerCell: 200 * time.Microsecond, VerifyWorkers: 4}},
		{"the rows network", &cell.DasConfig{Rows: 32, CellBytes: 2048, Cgc: 8, Floor: 6, SourceFloor: 2, Withhold: 4, RowSubnets: 32, ReconPct: 10, RepairFloor: 1}},
	} {
		d := cell.NewDasState(t, c.cfg, 100, 7)
		var cust strings.Builder
		for i := range d.Custody {
			fmt.Fprintf(&cust, "%d:%v\n", i, d.Custody[i])
		}
		var super, recon []int
		full, miss := 0, 0
		var pre, rows []byte
		for i := range d.N {
			if d.Super[i] {
				super = append(super, i)
			}
			if d.Recon[i] {
				recon = append(recon, i)
			}
			switch d.Preseed[i] {
			case 1:
				full++
			case 2:
				miss++
			}
			pre = append(pre, byte(d.Preseed[i]))
			rows = append(rows, byte(d.RowSubnet[i]+1))
		}
		edges := d.Shape(append([]network.Edge(nil), base...))
		var es, shaped strings.Builder
		for _, e := range edges {
			fmt.Fprintf(&es, "%d-%d,", e.A, e.B)
		}
		for _, e := range d.Shaped {
			fmt.Fprintf(&shaped, "%d-%d %s,", e.A, e.B, e.Pass)
		}
		held := make([]int, 6)
		for i := range held {
			held[i] = d.HeldRows(i)
		}
		fmt.Fprintf(&b, "%s: %s\n  custody digest %s; node 1 %v, node 2 %v; supernodes %v; reconstructors %v; preseed full %d miss %d, digest %s; row subnets digest %s; verifiers %d\n",
			c.name, dasGoldenConfig(c.cfg), dasGoldenDigest([]byte(cust.String())), d.Custody[1], d.Custody[2], super, recon, full, miss,
			dasGoldenDigest(pre), dasGoldenDigest(rows), len(d.Verifiers))
		fmt.Fprintf(&b, "  shape: %d base edges, %d after; added custody %d, source %d, subnet %d, repair %d; shaped %d, digest %s; edges digest %s; links per node-column digest %s; source links %v\n",
			len(base), len(edges), d.AddedCustody, d.AddedSource, d.AddedSubnet, d.AddedRepair, len(d.Shaped),
			dasGoldenDigest([]byte(shaped.String())), dasGoldenDigest([]byte(es.String())),
			dasGoldenDigest([]byte(fmt.Sprint(d.LinksPerNodeCol))), d.SourceLinks[:8])
		fmt.Fprintf(&b, "  graph line: %s\n  predicted complete %d; held rows of nodes 0 to 5 %v\n", d.GraphLine(), d.PredictedComplete(), held)
		fmt.Fprintf(&b, "  xc shape %s\n  xc das %s\n  xc block %s\n", dasGoldenJSON(t, d.XcShape(geo)), dasGoldenJSON(t, d.XcDas()), dasGoldenJSON(t, d.XcBlock(2, 0)))
	}

	// The withholding known answer with supernodes and nothing withheld: a supernode's last column is then kept, and
	// only the skip leaves it out.
	sn := cell.NewDasState(t, &cell.DasConfig{Rows: 32, CellBytes: 2048, Cgc: 8, Floor: 6, SourceFloor: 2, SuperPct: 10}, 100, 7)
	fmt.Fprintf(&b, "supernodes, nothing withheld: predicted complete %d\n", sn.PredictedComplete())

	// The tracers, and the topic meshes they give the cross-check.
	b.WriteString("== tracer\n")
	tr := &cell.DasTracer{}
	tr.Join(workload.DasTopic(3))
	in, out, other := workload.DasTopic(3), workload.DasTopic(4), workload.Topic()+"/b"
	tr.RecvRPC(nil)
	tr.RecvRPC(&pubsub.RPC{})
	tr.RecvRPC(&pubsub.RPC{RPC: pubsubpb.RPC{Publish: []*pubsubpb.Message{{Topic: &in}, {Topic: &out}, {Topic: &out}, {Topic: &other}}}})
	for _, r := range []string{pubsub.RejectValidationQueueFull, pubsub.RejectValidationThrottled, pubsub.RejectValidationThrottled, pubsub.RejectValidationFailed} {
		tr.RejectMessage(nil, r)
	}
	tr.Graft("p1", in)
	tr.Graft("p2", in)
	tr.Graft("p2", in)
	tr.Prune("p2", in)
	tr.Graft("p3", out)
	tr.Prune("p3", out)
	tr.Prune("p4", other)
	o, r := tr.Counts()
	qf, th := tr.ValidationDrops()
	mesh := tr.MeshOf(in)
	sort.Slice(mesh, func(a, b int) bool { return mesh[a] < mesh[b] })
	fmt.Fprintf(&b, "outside %d of %d received; dropped queue full %d, throttled %d; mesh of col 3 %v, of col 4 %v\n", o, r, qf, th, mesh, tr.MeshOf(out))
	tr.Reset()
	o, r = tr.Counts()
	qf, th = tr.ValidationDrops()
	fmt.Fprintf(&b, "after reset: outside %d of %d, dropped %d and %d, mesh of col 3 still %d peers\n", o, r, qf, th, len(tr.MeshOf(in)))
	d := cell.NewDasState(t, &cell.DasConfig{Rows: 32, CellBytes: 2048, Cgc: 8, Floor: 6, SourceFloor: 2}, 20, 7)
	d.Tracers = make([]*cell.DasTracer, d.N)
	d.PeerIdx = map[peer.ID]int{}
	for i := range d.N {
		d.Tracers[i] = &cell.DasTracer{}
		d.PeerIdx[peer.ID(fmt.Sprintf("p%02d", i))] = i
	}
	for i := range d.N {
		col := workload.DasTopic(d.Custody[i][0])
		d.Tracers[i].Graft(peer.ID(fmt.Sprintf("p%02d", (i+1)%d.N)), col)
		d.Tracers[i].Graft(peer.ID(fmt.Sprintf("p%02d", (i+2)%d.N)), col)
		d.Tracers[i].Graft("stranger", col)
		if i%2 == 0 {
			d.Tracers[i].Prune(peer.ID(fmt.Sprintf("p%02d", (i+2)%d.N)), col)
		}
	}
	meshes := d.XcTopicMeshes(1, 0)
	fmt.Fprintf(&b, "xc topic meshes: %d records, %s; column %d's %v\n", len(meshes), dasGoldenJSON(t, meshes), d.Custody[3][0], meshes[d.Custody[3][0]].Mesh[:4])

	// The trace file.
	b.WriteString("== trace\n")
	dir := t.TempDir()
	tc := &cell.DasConfig{Rows: 32, CellBytes: 2048, Cgc: 8, Floor: 6, SourceFloor: 2, Trace: filepath.Join(dir, "tr"),
		VerifyFixed: time.Millisecond, VerifyPerCell: 100 * time.Microsecond, VerifyBatch: 8, VerifyWait: 2 * time.Millisecond}
	td := cell.NewDasState(t, tc, 6, 7)
	td.NewMessage(cell.DasBuild(t, tc, 1))
	start := time.Unix(1000, 0)
	td.Arm(&sync.WaitGroup{}, start)
	at := func(us int) time.Time { return start.Add(time.Duration(us) * time.Microsecond) }
	td.Trace.Add(3, 0, 5, 2, at(5000), at(7300))
	td.Trace.Add(4, 3, 5, 2, at(9100), at(9100))
	td.Trace.Add(1, -1, 127, -1, at(12), at(12345))
	td.Trace.Recon = append(td.Trace.Recon, cell.DasTraceRecon{Node: 2, At: 31 * time.Millisecond, Rows: 32, Cells: 7})
	// One completion a node: the completions are a map per node, written in the map's order.
	td.ColAt[2] = map[int]time.Duration{8: 7300 * time.Microsecond}
	td.ColAt[5] = map[int]time.Duration{96: 40 * time.Millisecond}
	if err := td.DumpTrace(1); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(tc.Trace + ".m1.tsv.gz")
	if err != nil {
		t.Fatal(err)
	}
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	text, err := io.ReadAll(zr)
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	b.Write(text)

	// The verification cost in a bubble: each call's cells and the waits. Each request arrives at its own instant, k*137
	// + 11 µs: the queue serves requests in their order of arrival, and two arriving at one instant would queue in
	// either order. No arrival meets a call's end either (the costs are whole multiples of 100 µs, and so are the
	// ends), nor a batching timer (an arrival plus 5 ms).
	b.WriteString("== verifier\n")
	for _, c := range []*cell.DasConfig{
		{VerifyFixed: 2300 * time.Microsecond, VerifyPerCell: 200 * time.Microsecond, VerifyWorkers: 2},
		{VerifyFixed: 2300 * time.Microsecond, VerifyPerCell: 200 * time.Microsecond, VerifyWorkers: 2, VerifyBatch: 32},
		{VerifyFixed: 2300 * time.Microsecond, VerifyPerCell: 200 * time.Microsecond, VerifyWorkers: 1, VerifyBatch: 64, VerifyWait: 5 * time.Millisecond},
		{VerifyFixed: 2300 * time.Microsecond, VerifyPerCell: 200 * time.Microsecond, VerifyWorkers: 2, VerifyBatch: 64, VerifyWait: 5 * time.Millisecond, VerifyAdapt: true},
	} {
		synctest.Test(t, func(t *testing.T) {
			v := cell.NewDasVerifier(c)
			t0 := time.Now()
			var wg sync.WaitGroup
			for k := range 40 {
				wg.Go(func() {
					time.Sleep(time.Duration(k*137+11) * time.Microsecond)
					v.Verify(1 + k%3)
				})
			}
			wg.Wait()
			waits := append([]time.Duration(nil), v.Waits...)
			sort.Slice(waits, func(a, b int) bool { return waits[a] < waits[b] })
			fmt.Fprintf(&b, "workers %d batch %d wait %v adapt %v: elapsed %v, calls %d, cells %d, largest %d, busy %v, waits %d min %v median %v max %v\n",
				c.VerifyWorkers, c.VerifyBatch, c.VerifyWait, c.VerifyAdapt, time.Since(t0), v.Calls, v.Cells, v.Largest, v.Busy,
				len(waits), waits[0], waits[len(waits)/2], waits[len(waits)-1])
			v.Reset()
			fmt.Fprintf(&b, "  after reset: calls %d, cells %d, largest %d, busy %v, waits %d\n", v.Calls, v.Cells, v.Largest, v.Busy, len(v.Waits))
		})
	}

	golden.Check(t, "das", "das", b.String())
}
