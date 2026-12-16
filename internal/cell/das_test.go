// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell_test

// The column proxy's tests: the cell is in internal/cell/das.go, its encodings in internal/workload/das.go.

import (
	"bytes"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/clp2pinterface"
	"github.com/cskiraly/wavetank-simulator/internal/consensus"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/require"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// TestDasRowSubnetKnownAnswer pins the row-subnet draw to the toy's row_subnet (the spec's toy/scenario.py)
// on fixed ids: EIP-8371's get_row_subnet over workload.DasNodeID at seed 7, computed with the toy's rule
// on 2026-11-01 (sha256 of the id, bytes 8 to 16 little endian, modulo the count).
func TestDasRowSubnetKnownAnswer(t *testing.T) {
	want32 := map[int]int{1: 7, 2: 22, 3: 25, 4: 22}
	want128 := map[int]int{1: 7, 2: 118, 3: 57, 4: 118}
	for i := 1; i <= 4; i++ {
		id := workload.DasNodeID(7, i)
		require.Equal(t, want32[i], workload.DasRowSubnet(id, 32), fmt.Sprintf("node %d, 32 subnets", i))
		require.Equal(t, want128[i], workload.DasRowSubnet(id, 128), fmt.Sprintf("node %d, 128 subnets", i))
	}
}

// TestDasShapePasses checks the shape record against GraphLine's counts, and the rows network's
// repair floor: every row member has the floor's custodian links, or all there are, for every
// column it does not custody. With row subnets and the repair floor but no reconstructors, the
// first two passes' links are the plain cell's exactly; reconstructors change the custodians and
// so the floors' draws.
func TestDasShapePasses(t *testing.T) {
	t.Setenv("SEGMENT_DEGREE", "70")
	t.Setenv("SEGMENT_SEED", "7")
	base := cell.MeshGraph(t, 500)
	plain := &cell.DasConfig{Rows: 32, CellBytes: 2048, Cgc: 8, Floor: 6, SourceFloor: 2}
	d0 := cell.NewDasState(t, plain, 500, 7)
	e0 := d0.Shape(append([]network.Edge(nil), base...))
	require.Equal(t, len(e0)-len(base), len(d0.Shaped))
	require.Equal(t, d0.AddedCustody+d0.AddedSource, len(d0.Shaped))
	// Row subnets and the repair floor alone: the floors' passes are the plain cell's, link for link.
	norecon := &cell.DasConfig{Rows: 32, CellBytes: 2048, Cgc: 8, Floor: 6, SourceFloor: 2, RowSubnets: 32, RepairFloor: 1}
	dn := cell.NewDasState(t, norecon, 500, 7)
	dn.Shape(append([]network.Edge(nil), base...))
	require.Equal(t, d0.AddedCustody, dn.AddedCustody)
	require.Equal(t, d0.AddedSource, dn.AddedSource)
	for i := range d0.Shaped {
		require.Equal(t, d0.Shaped[i], dn.Shaped[i], fmt.Sprintf("added link %d", i))
	}
	require.Equal(t, true, dn.AddedSubnet > 0, "the subnet floor added links")
	require.Equal(t, true, dn.AddedRepair > 0, "the repair floor added links without reconstructors")
	rows := &cell.DasConfig{Rows: 32, CellBytes: 2048, Cgc: 8, Floor: 6, SourceFloor: 2, RowSubnets: 32, ReconPct: 10, RepairFloor: 1}
	d1 := cell.NewDasState(t, rows, 500, 7)
	e1 := d1.Shape(append([]network.Edge(nil), base...))
	require.Equal(t, len(e1)-len(base), len(d1.Shaped))
	require.Equal(t, d1.AddedCustody+d1.AddedSource+d1.AddedSubnet+d1.AddedRepair, len(d1.Shaped))
	require.Equal(t, true, d1.AddedRepair > 0, "the repair floor added links")
	recon := 0
	for i := range 500 {
		if d1.Recon[i] {
			recon++
			require.Equal(t, 64, len(d1.Custody[i]), fmt.Sprintf("reconstructor %d", i))
		}
		if i > 0 {
			require.Equal(t, true, d1.RowSubnet[i] >= 0 && d1.RowSubnet[i] < 32, fmt.Sprintf("node %d's subnet", i))
		}
	}
	require.Equal(t, 50, recon, "10 % of 499, rounded")
	// The floors hold: each member, each column it lacks, at least one custodian link or none
	// exist; and each member has min(6, members - 1) fellow members of its subnet as links.
	conns := make([]map[int]bool, 500)
	for i := range conns {
		conns[i] = map[int]bool{}
	}
	for _, e := range e1 {
		conns[e.A][e.B], conns[e.B][e.A] = true, true
	}
	members := make([]int, 32)
	for v := 1; v < 500; v++ {
		members[d1.RowSubnet[v]]++
	}
	for v := 1; v < 500; v++ {
		fellows := 0
		for u := range conns[v] {
			if u != 0 && d1.RowSubnet[u] == d1.RowSubnet[v] {
				fellows++
			}
		}
		require.Equal(t, true, fellows >= min(6, members[d1.RowSubnet[v]]-1), fmt.Sprintf("node %d has %d fellow members of subnet %d (of %d)", v, fellows, d1.RowSubnet[v], members[d1.RowSubnet[v]]))
	}
	for v := 1; v < 500; v++ {
		for c := range workload.DasColumns {
			if _, ok := slices.BinarySearch(d1.Custody[v], c); ok || len(d1.Custodians[c]) == 0 {
				continue
			}
			have := 0
			for _, u := range d1.Custodians[c] {
				if u != v && conns[v][u] {
					have++
				}
			}
			require.Equal(t, true, have >= 1, fmt.Sprintf("node %d has no custodian link for column %d", v, c))
		}
	}
	t.Logf("%s", d1.GraphLine())
}

// TestDasCustodyKnownAnswer pins the custody draw to the toy's custody_columns
// (the spec's toy/scenario.py) on fixed ids: the same function, das-core's get_custody_groups.
func TestDasCustodyKnownAnswer(t *testing.T) {
	// The toy's values: scenario.custody_columns over sha256("dasnode1" ‖ LE64(7) ‖ LE64(i)), workload.DasNodeID at
	// seed 7, computed with the spec repository's toy model on 2026-10-21.
	want := map[int][]int{
		1: {45, 58, 65, 75, 90, 100, 115, 126},
		2: {8, 15, 18, 37, 79, 108, 115, 125},
		3: {6, 17, 66, 77, 106, 109, 121, 124},
		4: {2, 10, 54, 65, 79, 95, 99, 108},
	}
	for i, cols := range want {
		got := cell.DasCustody(t, workload.DasNodeID(7, i), 8)
		require.DeepEqual(t, cols, got, fmt.Sprintf("node %d", i))
	}
	all := cell.DasCustody(t, workload.DasNodeID(7, 1), 128)
	require.Equal(t, 128, len(all))
}

// TestDasCellsAndStubVerifier checks the block's layout and the stub verifier's verdicts.
func TestDasCellsAndStubVerifier(t *testing.T) {
	cell.ForceStructuredIDs = true
	defer func() { cell.ForceStructuredIDs = false }()
	cfg := &cell.DasConfig{Rows: 32, CellBytes: 2048}
	b1, b2 := cell.DasBuild(t, cfg, 1), cell.DasBuild(t, cfg, 2)
	require.Equal(t, workload.DasColumns*32, len(b1.Arm.Known))
	roots := map[[32]byte]bool{}
	for _, b := range []*cell.DasBlock{b1, b2} {
		for _, r := range b.Roots {
			roots[r] = true
		}
	}
	require.Equal(t, 2*workload.DasColumns, len(roots))
	id := workload.StructuredMsgID()
	topic := workload.DasTopic(5)
	k, ok := workload.KeyOfID(id(&pubsubpb.Message{Data: b1.Wire[5][7], Topic: &topic}))
	require.Equal(t, true, ok)
	require.Equal(t, uint32(7), k.Index)
	require.Equal(t, b1.Roots[5], k.Group)
	require.Equal(t, true, workload.DasVerify(b1.Wire[5][7], 5, 32, 2048))
	require.Equal(t, false, workload.DasVerify(b1.Wire[5][7], 6, 32, 2048), "a cell on another column's topic")
	// A flipped data byte and a flipped proof byte, re-encoded.
	for _, at := range []int{workload.PrefixLen + 100, workload.PrefixLen + 2048 + 3} {
		decoded, err := clp2pinterface.DecodeSnappy(b1.Wire[5][7], consensus.MaxPayloadSize)
		require.NoError(t, err)
		seg := append([]byte(nil), decoded[workload.SSZBytesFieldOffset:]...)
		seg[at] ^= 1
		var buf bytes.Buffer
		_, err = clp2pinterface.EncodeGossip(&buf, &consensus.ExecutionPayloadSegment{Segment: seg})
		require.NoError(t, err)
		require.Equal(t, false, workload.DasVerify(buf.Bytes(), 5, 32, 2048), fmt.Sprintf("byte %d flipped", at))
	}
}

// TestDasSidecarsAndStubVerifier checks the whole arm's sidecars: one per column, of a sidecar's
// size, accepted on their own column, rejected on another column's topic and with a flipped cell
// byte.
func TestDasSidecarsAndStubVerifier(t *testing.T) {
	cfg := &cell.DasConfig{Rows: 32, CellBytes: 2048, Sidecars: true}
	b := cell.DasBuild(t, cfg, 2)
	require.Equal(t, workload.DasColumns, len(b.SideArm.Known))
	// Fulu's DataColumnSidecar of 32 blobs: 8 + 32 x 2048 + 2 x 32 x 48 + 208 + 4 x 32 + 3 offsets x 4
	// = 68 964 bytes of SSZ; snappy shrinks only the zero bytes of the small integers.
	require.Equal(t, true, len(b.Side[5]) > 68900 && len(b.Side[5]) < 69400, fmt.Sprintf("sidecar %d B", len(b.Side[5])))
	require.Equal(t, true, workload.DasVerifySidecar(b.Side[5], 5, 32, 2048))
	require.Equal(t, false, workload.DasVerifySidecar(b.Side[5], 6, 32, 2048), "a sidecar on another column's topic")
	sc := &consensus.DataColumnSidecar{}
	require.NoError(t, clp2pinterface.DecodeGossip(b.Side[5], sc))
	sc.Column[7][100] ^= 1
	var buf bytes.Buffer
	_, err := clp2pinterface.EncodeGossip(&buf, sc)
	require.NoError(t, err)
	require.Equal(t, false, workload.DasVerifySidecar(buf.Bytes(), 5, 32, 2048), "a flipped cell byte")
	t.Logf("sidecar %d B on the wire, block %d B as sidecars and %d B as cells", len(b.Side[5]), b.SideArm.Total, b.Arm.Total)
}

// TestDasVerifierBatches checks the verification CPU's virtual time: 64 single cells at once on two
// workers cost 64 calls of fixed + per cell without a batch, the last verdict after 32 calls on each
// worker; with a batch of 32, the cells that wait share calls of at most 32 cells, fewer and sooner.
func TestDasVerifierBatches(t *testing.T) {
	for _, batch := range []int{0, 32} {
		synctest.Test(t, func(t *testing.T) {
			v := cell.NewDasVerifier(&cell.DasConfig{VerifyFixed: 2300 * time.Microsecond, VerifyPerCell: 200 * time.Microsecond, VerifyWorkers: 2, VerifyBatch: batch})
			start := time.Now()
			var wg sync.WaitGroup
			for range 64 {
				wg.Go(func() { v.Verify(1) })
			}
			wg.Wait()
			took := time.Since(start)
			require.Equal(t, 64, v.Cells)
			require.Equal(t, 64, len(v.Waits))
			if batch == 0 {
				require.Equal(t, 64, v.Calls)
				require.Equal(t, 1, v.Largest)
				require.Equal(t, 32*2500*time.Microsecond, took)
				return
			}
			require.Equal(t, true, v.Calls >= 3 && v.Calls <= 6, fmt.Sprintf("%d calls", v.Calls))
			require.Equal(t, true, v.Largest <= 32, fmt.Sprintf("largest call %d cells", v.Largest))
			require.Equal(t, true, took < 20*time.Millisecond, fmt.Sprintf("took %v", took))
		})
	}
	// A full batch cuts the wait short: 64 cells at once on one worker with a 5 ms wait start their
	// call at once and get their verdict after 2.3 + 64 x 0.2 ms.
	synctest.Test(t, func(t *testing.T) {
		v := cell.NewDasVerifier(&cell.DasConfig{VerifyFixed: 2300 * time.Microsecond, VerifyPerCell: 200 * time.Microsecond, VerifyWorkers: 1, VerifyBatch: 64, VerifyWait: 5 * time.Millisecond})
		start := time.Now()
		var wg sync.WaitGroup
		for range 64 {
			wg.Go(func() { v.Verify(1) })
		}
		wg.Wait()
		require.Equal(t, 1, v.Calls)
		require.Equal(t, 2300*time.Microsecond+64*200*time.Microsecond, time.Since(start))
	})
	// Two full batches wake two waiting workers: 128 cells at once on two workers with a 5 ms wait
	// start both calls at once (a single wake-up token would wake one).
	synctest.Test(t, func(t *testing.T) {
		v := cell.NewDasVerifier(&cell.DasConfig{VerifyFixed: 2300 * time.Microsecond, VerifyPerCell: 200 * time.Microsecond, VerifyWorkers: 2, VerifyBatch: 64, VerifyWait: 5 * time.Millisecond})
		start := time.Now()
		var wg sync.WaitGroup
		for range 128 {
			wg.Go(func() { v.Verify(1) })
		}
		wg.Wait()
		require.Equal(t, 2, v.Calls)
		require.Equal(t, 2300*time.Microsecond+64*200*time.Microsecond, time.Since(start))
	})
	// The batching wait: ten cells a millisecond apart on one worker with a 5 ms wait go in two
	// calls (the first after 5 ms holds the six arrived by then), not ten.
	synctest.Test(t, func(t *testing.T) {
		v := cell.NewDasVerifier(&cell.DasConfig{VerifyFixed: 2300 * time.Microsecond, VerifyPerCell: 200 * time.Microsecond, VerifyWorkers: 1, VerifyBatch: 64, VerifyWait: 5 * time.Millisecond})
		var wg sync.WaitGroup
		for range 10 {
			wg.Go(func() { v.Verify(1) })
			time.Sleep(time.Millisecond)
		}
		wg.Wait()
		require.Equal(t, 10, v.Cells)
		require.Equal(t, true, v.Calls == 2, fmt.Sprintf("%d calls", v.Calls))
	})
	// The adaptive wait: a cell at an idle verifier starts at once (2.5 ms, not 7.5); ten cells a
	// millisecond apart on two workers batch behind the call that runs, in fewer calls than cells.
	for _, ten := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			v := cell.NewDasVerifier(&cell.DasConfig{VerifyFixed: 2300 * time.Microsecond, VerifyPerCell: 200 * time.Microsecond, VerifyWorkers: 2, VerifyBatch: 64,
				VerifyWait: 5 * time.Millisecond, VerifyAdapt: true})
			if !ten {
				start := time.Now()
				v.Verify(1)
				require.Equal(t, 2500*time.Microsecond, time.Since(start))
				return
			}
			var wg sync.WaitGroup
			for range 10 {
				wg.Go(func() { v.Verify(1) })
				time.Sleep(time.Millisecond)
			}
			wg.Wait()
			require.Equal(t, 10, v.Cells)
			require.Equal(t, 2500*time.Microsecond, v.Waits[0])
			require.Equal(t, true, v.Calls >= 3 && v.Calls <= 6, fmt.Sprintf("%d calls", v.Calls))
		})
	}
}

// TestDasTracerOutsideCustody is the I3 counter's positive control: a cell on a topic the node did
// not join is counted, one on a joined topic is not.
func TestDasTracerOutsideCustody(t *testing.T) {
	tr := &cell.DasTracer{}
	tr.Join(workload.DasTopic(3))
	in, out := workload.DasTopic(3), workload.DasTopic(4)
	tr.RecvRPC(&pubsub.RPC{RPC: pubsubpb.RPC{Publish: []*pubsubpb.Message{{Topic: &in}, {Topic: &out}, {Topic: &out}}}})
	o, r := tr.Counts()
	require.Equal(t, int64(2), o)
	require.Equal(t, int64(3), r)
}

// TestDasGraphFloor checks the custodian-link floor on a 500-node draw at degree 70: every node has
// cfg.Floor custodian links for each of its columns, or every other custodian, and the source
// cfg.SourceFloor for every column.
func TestDasGraphFloor(t *testing.T) {
	cfg := &cell.DasConfig{Rows: 32, CellBytes: 2048, Cgc: 8, Floor: 6, SourceFloor: 2}
	const n = 500
	d := cell.NewDasState(t, cfg, n, 7)
	base, err := network.RandomRegular(n, 70, 7)
	require.NoError(t, err)
	edges := d.Shape(base)
	adj := make([]map[int]bool, n)
	for i := range adj {
		adj[i] = map[int]bool{}
	}
	for _, e := range edges {
		adj[e.A][e.B], adj[e.B][e.A] = true, true
	}
	for v := 1; v < n; v++ {
		for _, c := range d.Custody[v] {
			k := 0
			for u := range adj[v] {
				if u != 0 && slices.Contains(d.Custody[u], c) {
					k++
				}
			}
			require.Equal(t, true, k >= min(cfg.Floor, len(d.Custodians[c])-1), fmt.Sprintf("node %d column %d: %d custodian links", v, c, k))
		}
	}
	for c := range workload.DasColumns {
		require.Equal(t, true, d.SourceLinks[c] >= min(cfg.SourceFloor, len(d.Custodians[c])), fmt.Sprintf("source column %d", c))
	}
	t.Logf("%s", d.GraphLine())
}
