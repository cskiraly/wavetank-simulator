// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package harness

// The column proxy: a block of
// SEGMENT_DAS_ROWS blobs (32) carried as 128 column groups of one cell per blob, each column on a
// topic of its own, and each node subscribed to the columns of its custody, drawn by das-core's
// get_custody_groups (Prysm's peerdas.CustodyGroups) over a node id of the cell's own. Tier 4 runs
// unchanged on every column: to the fork a column is one structured-id group of 32 frames, its root
// the column's, its index the row. SEGMENT_DAS=columns turns it on, on the phase arm.
//
// On Wavetank the phase arm's cells are refused (dasFromEnv): tier 4 and old SEACAST's path stay in
// Prysm, and only the whole arm's cells below run here. The per-cell code that the whole arm
// shares with them (the cells, the stub verifier, the rows network of the dump) stays.
//
// It is a proxy for the PeerDAS comparison on the protocol the harness runs today, and every line
// it prints says so: there are no sidecars, no KZG (the stub verifier below), no req/resp, no
// subnet discovery (a floor of custodian links stands in for it), no getBlobs semantics beyond
// pre-seeding, and nothing of SEACAST v2 (no JOIN, no derived interest on the wire).
//
// On the whole arm (SEGMENT_ARMS=whole) the same block, custody, graph, pre-seeding, withholding and
// supernodes run as PeerDAS's Fulu gossip does: each column one DataColumnSidecar (its 32 cells, the
// 32 commitments, a proof per cell, the signed header and the inclusion proof) on stock gossipsub
// with Prysm's options and message id. A node pre-seeded with every blob publishes the sidecars of
// its columns; one missing a blob publishes nothing, since engine_getBlobsV2 returns all or nothing;
// a supernode holding half the columns publishes the sidecars it lacks. No req/resp either.
//
//	SEGMENT_DAS_VERIFY_US=f,p      price KZG verification: a call costs f + p per cell (µs of
//	                               virtual time), c-kzg's verify_cell_kzg_proof_batch; unset is free
//	SEGMENT_DAS_VERIFY_WORKERS=4   calls a node runs at once
//	SEGMENT_DAS_VERIFY_BATCH=0     0: one message a call (Prysm's per-sidecar check); n: a free worker
//	                               takes every waiting message while their cells fit in n
//	SEGMENT_DAS_VERIFY_WAIT_US=0   with a batch, a call starts this long after its oldest message
//	                               arrived unless a full batch waits: CPU for latency
//	SEGMENT_DAS_VERIFY_ADAPT=1     the wait only while another call of the node runs: an idle CPU
//	                               starts at once, a busy one batches what queues behind it
//
//	SEGMENT_DAS_CGC=8              custody columns per node (one column per custody group)
//	SEGMENT_DAS_FLOOR=6            custodian links a node keeps per custody column, or all there are
//	SEGMENT_DAS_SOURCE_FLOOR=2     custodian links the source keeps per column
//	SEGMENT_DAS_PRESEED=full,miss1 percent of the other nodes holding every blob, and every blob but
//	                               the block's last, from their mempool; each publishes the cells
//	                               of its own columns SEGMENT_DAS_PRESEED_MS (100) after the block
//	SEGMENT_DAS_WITHHOLD=k         the source does not publish the last k columns
//	SEGMENT_DAS_SUPERNODES=pct     that share of the other nodes, the first by index (the datacenter
//	                               block, when SEGMENT_DATACENTER_PCT is the same), custodies every
//	                               column and, holding half of them, publishes the cells of the rest
//	                               SEGMENT_DAS_RECON_MS (1000) after the block plus up to
//	                               SEGMENT_DAS_RECON_JITTER_MS (200), or when it reaches half if later
//	SEGMENT_DAS_RECON_ORDER=column a supernode publishes its rebuilt cells column by column (default
//	                               row by row, as it rebuilds them)
//	SEGMENT_DAS_TRACE=prefix       per block, write prefix.m<block>.tsv.gz: each node's first copy of
//	                               each message (its validator's entry, its verdict, its sender), each
//	                               reconstruction, each column's completion (dasTrace)
//
// The rows network, resolved for the cross-check dump only (SEGMENT_XC_DUMP_ONLY=1; a running cell
// refuses these): the toy's rows setting on the proxy's draw, so that the toy and the network
// models run on the harness's graph.
//
//	SEGMENT_DAS_ROW_SUBNETS=32     one designated row subnet per node (EIP-8371's get_row_subnet over
//	                               the node id), none for the source
//	SEGMENT_DAS_RECONSTRUCTORS=10  percent of the other nodes custodying 64 columns (row reconstructors)
//	SEGMENT_DAS_REPAIR_FLOOR=1     custodian links a row member keeps per column it does not custody
//	                               (the rebuilders' fanout, protocol-v2.md §4.6), drawn after the floors
//
// The source is node 0, the fixed publisher of every block, subscribed to every column and not
// waited for. A node completes when it holds every cell of every one of its columns.

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"runtime/debug"
	"runtime/metrics"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/clp2pinterface"
	"github.com/cskiraly/wavetank-simulator/internal/consensus"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/require"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
)

const (
	dasColumns      = 128
	dasProofBytes   = 48
	dasLabel        = "das proxy (column proxy on tier 4, not PeerDAS, not v2)"
	dasSidecarLabel = "das peerdas (column sidecars on stock gossipsub, Fulu's gossip; no req/resp, stub KZG)"
)

// dasTopic names column c's topic. Under workload.Topic's prefix, so the structured-id function
// gives its cells structured ids.
func dasTopic(c int) string { return fmt.Sprintf("%s/col/%d", workload.Topic(), c) }

// dasConfig is what the environment says about the column proxy; nil when SEGMENT_DAS is unset.
type dasConfig struct {
	// Fields by type (Bazel's maligned check): the counts, then the durations, then the strings
	// and the flags.
	rows, cellBytes, cgc     int
	floor, sourceFloor       int
	preseedFull, preseedMiss int
	withhold, superPct       int
	// The verification cost's workers and batch (SEGMENT_DAS_VERIFY_WORKERS, _BATCH), as the header
	// says.
	verifyWorkers, verifyBatch int
	// The rows network's knobs: row subnets, reconstructors percent, repair floor (the dump's).
	rowSubnets, reconPct, repairFloor int
	preseedDelay                      time.Duration
	reconDelay, reconJitter           time.Duration
	// The verification cost (SEGMENT_DAS_VERIFY_US), zero when free, and the batch's wait.
	verifyFixed, verifyPerCell time.Duration
	verifyWait                 time.Duration
	// trace is SEGMENT_DAS_TRACE's file prefix, empty for none.
	trace string
	// sidecars is the whole arm: each column one DataColumnSidecar instead of one message per cell.
	sidecars bool
	// verifyAdapt is SEGMENT_DAS_VERIFY_ADAPT: the batch's wait only while another call runs.
	verifyAdapt bool
	// reconByColumn is SEGMENT_DAS_RECON_ORDER=column: rebuilt cells published column-major.
	reconByColumn bool
}

// verifies says whether verification is priced.
func (c *dasConfig) verifies() bool { return c.verifyFixed+c.verifyPerCell > 0 }

// msgCells is a message's cells: a column's rows for a sidecar, one otherwise.
func (c *dasConfig) msgCells() int {
	if c.sidecars {
		return c.rows
	}
	return 1
}

func dasFromEnv(t *testing.T, arms []string) *dasConfig {
	t.Helper()
	switch v := scenario.Getenv("SEGMENT_DAS"); v {
	case "":
		return nil
	case "columns":
	default:
		t.Fatalf("bad SEGMENT_DAS %q (want columns)", v)
	}
	sidecars := false
	switch {
	case slices.Equal(arms, []string{"phase"}):
		t.Fatal("SEGMENT_DAS on Wavetank runs on the whole arm only: the phase arm's cells ride tier 4 and old SEACAST's path, which stay in Prysm")
	case slices.Equal(arms, []string{"whole"}):
		sidecars = true
		if cell.StructuredIDs() {
			t.Fatal("SEGMENT_DAS on the whole arm keeps Prysm's message id: unset SEGMENT_STRUCTURED_IDS")
		}
	default:
		t.Fatal("SEGMENT_DAS runs on one arm: SEGMENT_ARMS=phase (cells on tier 4) or whole (sidecars on stock gossipsub)")
	}
	// Knobs that read the payload as one group on one topic, or node 0 as more than the source.
	for _, k := range []string{"SEGMENT_PAIR", "SEGMENT_SRC_STEM", "SEGMENT_SRC_ROUTES", "SEGMENT_SRC_STAGGER",
		"SEGMENT_PUBLISH_REPLAY", "SEGMENT_FAIL_PUBLISH_NARROW", "SEGMENT_FAIL_PUBLISH_WITHHOLD", "SEGMENT_SRC_PER_PEER",
		"SEGMENT_WARMUP", "SEGMENT_REBUILT", "SEGMENT_HAVE_PREDICT_MS", "SEGMENT_HAVE_PREDICT_PEER", "SEGMENT_TAIL_HEDGE_K",
		"SEGMENT_STOP_PULL_H", "SEGMENT_PUBLISHER", "SEGMENT_SPY_TRACE", "SEGMENT_ASK_TRACE", "SEGMENT_SRC_HAVE",
		"SEGMENT_LINK_DISCLOSE", "SEGMENT_FAIL_WITHHOLD_PCT", "SEGMENT_FAIL_IDW_SPOOF_PCT", "SEGMENT_DIFFUSION"} {
		if scenario.Getenv(k) != "" {
			// The dump-only mode runs nothing: there the faulty set is an assignment to dump.
			if k == "SEGMENT_FAIL_WITHHOLD_PCT" && scenario.Getenv("SEGMENT_XC_DUMP_ONLY") != "" {
				continue
			}
			t.Fatalf("SEGMENT_DAS does not run with %s", k)
		}
	}
	atoi := func(k string, def, lo int) int {
		v := scenario.Getenv(k)
		if v == "" {
			return def
		}
		x, err := strconv.Atoi(v)
		if err != nil || x < lo {
			t.Fatalf("bad %s %q (want an integer >= %d)", k, v, lo)
		}
		return x
	}
	c := &dasConfig{
		rows:         atoi("SEGMENT_DAS_ROWS", 32, 1),
		cellBytes:    atoi("SEGMENT_DAS_CELL_BYTES", 2048, 1),
		cgc:          atoi("SEGMENT_DAS_CGC", 8, 1),
		floor:        atoi("SEGMENT_DAS_FLOOR", 6, 0),
		sourceFloor:  atoi("SEGMENT_DAS_SOURCE_FLOOR", 2, 0),
		withhold:     atoi("SEGMENT_DAS_WITHHOLD", 0, 0),
		superPct:     atoi("SEGMENT_DAS_SUPERNODES", 0, 0),
		preseedDelay: time.Duration(atoi("SEGMENT_DAS_PRESEED_MS", 100, 0)) * time.Millisecond,
		reconDelay:   time.Duration(atoi("SEGMENT_DAS_RECON_MS", 1000, 0)) * time.Millisecond,
		reconJitter:  time.Duration(atoi("SEGMENT_DAS_RECON_JITTER_MS", 200, 0)) * time.Millisecond,
	}
	c.sidecars = sidecars
	c.trace = scenario.Getenv("SEGMENT_DAS_TRACE")
	// The phase arm's knobs and old SEACAST's path's (SEGMENT_SEACAST and the knobs that need it),
	// which stay in Prysm. Prysm refused each of these on the whole arm, and so does Wavetank; the
	// ones the whole arm ignored there (the sampler's waits and limits, the live window, the row
	// type's and the machine's delays) are no longer read.
	for _, k := range []string{"SEGMENT_SEACAST", "SEGMENT_SEACAST_DECODE", "SEGMENT_SEACAST_JOIN_PUSH", "SEGMENT_SEACAST_REBUILT_SEEN",
		"SEGMENT_DAS_PAYLOAD", "SEGMENT_DAS_CONTROL", "SEGMENT_DAS_REPAIR_SAMPLE", "SEGMENT_DAS_REPAIR_REASK", "SEGMENT_DAS_REPAIR_BUDGET",
		"SEGMENT_DAS_FAULT"} {
		if scenario.Getenv(k) != "" {
			t.Fatalf("SEGMENT_DAS on Wavetank does not run with %s: the phase arm's cells and old SEACAST's path stay in Prysm", k)
		}
	}
	for _, k := range []string{"SEGMENT_DAS_SAMPLERS", "SEGMENT_DAS_RECON_PUSH"} {
		if atoi(k, 0, 0) > 0 {
			t.Fatalf("SEGMENT_DAS on Wavetank does not run with %s: the phase arm's cells and old SEACAST's path stay in Prysm", k)
		}
	}
	// Two knobs that Prysm's whole arm accepted and Wavetank no longer reads, refused because
	// ignoring them would change what a cell writes: the pull trace (daspull_test.go, not in
	// Wavetank) wrote its own file and line, and the samplers' coverage floor, which serves them,
	// added its suffix to the graph line whenever it was set, with no samplers too.
	if scenario.Getenv("SEGMENT_DAS_PULL_TRACE") != "" {
		t.Fatal("SEGMENT_DAS on Wavetank writes no pull trace: unset SEGMENT_DAS_PULL_TRACE (its tracer stays in Prysm)")
	}
	if atoi("SEGMENT_DAS_SAMPLE_COVER", 0, 0) > 0 {
		t.Fatal("SEGMENT_DAS on Wavetank does not run with SEGMENT_DAS_SAMPLE_COVER: the coverage floor serves the samplers, which stay in Prysm")
	}
	if v := scenario.Getenv("SEGMENT_DAS_REPAIR_TO"); v != "" && v != "push" {
		t.Fatalf("SEGMENT_DAS on Wavetank does not run with SEGMENT_DAS_REPAIR_TO=%s: old SEACAST's path stays in Prysm", v)
	}
	c.rowSubnets = atoi("SEGMENT_DAS_ROW_SUBNETS", 0, 0)
	c.reconPct = atoi("SEGMENT_DAS_RECONSTRUCTORS", 0, 0)
	c.repairFloor = atoi("SEGMENT_DAS_REPAIR_FLOOR", 0, 0)
	switch v := scenario.Getenv("SEGMENT_DAS_ROWS_MODE"); v {
	case "", "live":
	case "floors":
		if c.rowSubnets == 0 {
			t.Fatal("SEGMENT_DAS_ROWS_MODE=floors needs SEGMENT_DAS_ROW_SUBNETS")
		}
	default:
		t.Fatalf("bad SEGMENT_DAS_ROWS_MODE %q (want live or floors)", v)
	}
	if (c.rowSubnets > 0 || c.reconPct > 0 || c.repairFloor > 0) && scenario.Getenv("SEGMENT_XC_DUMP_ONLY") == "" {
		t.Fatal("SEGMENT_DAS_ROW_SUBNETS, SEGMENT_DAS_RECONSTRUCTORS and SEGMENT_DAS_REPAIR_FLOOR resolve the rows network for the dump (SEGMENT_XC_DUMP_ONLY=1)")
	}
	if (c.reconPct > 0 || c.repairFloor > 0) && c.rowSubnets == 0 {
		t.Fatal("SEGMENT_DAS_RECONSTRUCTORS and SEGMENT_DAS_REPAIR_FLOOR need SEGMENT_DAS_ROW_SUBNETS")
	}
	switch v := scenario.Getenv("SEGMENT_DAS_RECON_ORDER"); v {
	case "", "row":
	case "column":
		c.reconByColumn = true
	default:
		t.Fatalf("bad SEGMENT_DAS_RECON_ORDER %q (want row or column)", v)
	}
	if v := scenario.Getenv("SEGMENT_DAS_VERIFY_US"); v != "" {
		var f, p int
		if n, err := fmt.Sscanf(v, "%d,%d", &f, &p); err != nil || n != 2 || f < 0 || p < 0 {
			t.Fatalf("bad SEGMENT_DAS_VERIFY_US %q (want fixed,per-cell in microseconds)", v)
		}
		c.verifyFixed, c.verifyPerCell = time.Duration(f)*time.Microsecond, time.Duration(p)*time.Microsecond
		if gossipsub.ProcCost() > 0 {
			t.Fatal("SEGMENT_DAS_VERIFY_US and SEGMENT_PROC_US would both price the check")
		}
	}
	c.verifyWorkers = atoi("SEGMENT_DAS_VERIFY_WORKERS", 4, 1)
	c.verifyBatch = atoi("SEGMENT_DAS_VERIFY_BATCH", 0, 0)
	c.verifyWait = time.Duration(atoi("SEGMENT_DAS_VERIFY_WAIT_US", 0, 0)) * time.Microsecond
	if c.verifyWait > 0 && c.verifyBatch == 0 {
		t.Fatal("SEGMENT_DAS_VERIFY_WAIT_US waits to fill a batch: set SEGMENT_DAS_VERIFY_BATCH")
	}
	c.verifyAdapt = scenario.Getenv("SEGMENT_DAS_VERIFY_ADAPT") == "1"
	if c.verifyAdapt && c.verifyWait == 0 {
		t.Fatal("SEGMENT_DAS_VERIFY_ADAPT adapts the batching wait: set SEGMENT_DAS_VERIFY_WAIT_US")
	}
	if c.cgc > dasColumns || c.withhold > dasColumns || c.superPct > 100 {
		t.Fatalf("bad column proxy: cgc %d, withhold %d, supernodes %d %% (columns %d)", c.cgc, c.withhold, c.superPct, dasColumns)
	}
	// Every per-block goroutine must be done before the next block resets the counters: the
	// pre-seed and the reconstruction start within the deadline, which the multi-message plan
	// already holds below the gap between blocks.
	if dl := cell.FailureDeadline(t); c.preseedDelay >= dl || c.reconDelay+c.reconJitter >= dl {
		t.Fatalf("SEGMENT_DAS_PRESEED_MS %v and SEGMENT_DAS_RECON_MS + _JITTER_MS %v must be below the deadline %v", c.preseedDelay, c.reconDelay+c.reconJitter, dl)
	}
	if v := scenario.Getenv("SEGMENT_DAS_PRESEED"); v != "" {
		if n, err := fmt.Sscanf(v, "%d,%d", &c.preseedFull, &c.preseedMiss); err != nil || n != 2 ||
			c.preseedFull < 0 || c.preseedMiss < 0 || c.preseedFull+c.preseedMiss > 100 {
			t.Fatalf("bad SEGMENT_DAS_PRESEED %q (want full,miss1 in percent, summing to at most 100)", v)
		}
	}
	if n := consensus.NumberOfCustodyGroups; n != dasColumns {
		t.Fatalf("the column proxy assumes %d custody groups, one column each; the config has %d", dasColumns, n)
	}
	return c
}

// dasNodeID is node i's id in the custody draw: a hash of the seed and the index, standing in for
// the discv5 node id the harness's hosts do not have when the graph is drawn.
func dasNodeID(seed uint64, i int) consensus.NodeID {
	var b [8 + 16]byte
	copy(b[:8], "dasnode1")
	binary.LittleEndian.PutUint64(b[8:], seed)
	binary.LittleEndian.PutUint64(b[16:], uint64(i)) // lint:ignore uintcast -- a node index.
	return consensus.NodeID(sha256.Sum256(b[:]))
}

// dasCustody is das-core's get_custody_groups and compute_columns_for_custody_group for one id:
// the node's custody columns, sorted.
func dasCustody(t *testing.T, id consensus.NodeID, cgc int) []int {
	t.Helper()
	cols, err := dasCustodyOf(id, cgc)
	require.NoError(t, err)
	return cols
}

// dasCustodyOf is dasCustody without the test: the column type's derived interest uses it.
func dasCustodyOf(id consensus.NodeID, cgc int) ([]int, error) {
	groups, err := consensus.CustodyGroups(id, uint64(cgc)) // lint:ignore uintcast -- at most 128.
	if err != nil {
		return nil, err
	}
	var cols []int
	for _, g := range groups {
		cs, err := consensus.ColumnsForCustodyGroup(g)
		if err != nil {
			return nil, err
		}
		for _, c := range cs {
			cols = append(cols, int(c)) // lint:ignore uintcast -- a column index below 128.
		}
	}
	sort.Ints(cols)
	return cols, nil
}

// dasColumnRoot is column c's group root in a block.
func dasColumnRoot(blockRoot [32]byte, c int) [32]byte {
	var b [7 + 32 + 4]byte
	copy(b[:7], "das-col")
	copy(b[7:39], blockRoot[:])
	binary.LittleEndian.PutUint32(b[39:], uint32(c)) // lint:ignore uintcast -- a column index below 128.
	return sha256.Sum256(b[:])
}

// dasStubProof is the stub verifier's proof of a cell: what a KZG cell proof is to the cell, a 48-byte
// value binding it to its (block, column, row), here a hash of the prefix that names them and the cell.
// dasSlotOK is level 1's slot check (protocol-v2.md §1's table, the verify row; protocol.md §3's
// validate_chunk; spec f6c19db): a copy whose slot is not its header's is rejected. A cell block's root
// is workload.CellBlockRoot of its header's slot (dasBuild), so the copy names its header's slot exactly when
// its block root is that slot's.
func dasSlotOK(k workload.SegKey) bool {
	return k.BlockRoot == workload.CellBlockRoot(consensus.Slot(k.Slot))
}

func dasStubProof(prefix, cell []byte) []byte {
	h := sha512.New()
	h.Write(prefix)
	h.Write(cell)
	return h.Sum(nil)[:dasProofBytes]
}

// dasBlock is one block's cells: wire bytes per column and row, and the roots.
type dasBlock struct {
	slot      consensus.Slot
	index     int // the block's number in the cell (the path's slot, seacast_window.go)
	blockRoot [32]byte
	roots     [][32]byte // per column
	wire      [][][]byte // [column][row]
	arm       wireArm    // every cell, index column*rows+row; need is a column's row count
	// The whole arm's: each column's sidecar on the wire, and every sidecar, index the column.
	side    [][]byte
	sideArm wireArm
}

// msgArm is the arm a variant carries: the sidecars on the whole arm, the cells otherwise.
func (b *dasBlock) msgArm(cfg *dasConfig) wireArm {
	if cfg.sidecars {
		return b.sideArm
	}
	return b.arm
}

// dasCommitment stands in for row r's KZG commitment in a block: 48 bytes that do not compress.
func dasCommitment(blockRoot [32]byte, r int) []byte {
	h := sha512.New()
	h.Write([]byte("das-commitment"))
	h.Write(blockRoot[:])
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], uint32(r)) // lint:ignore uintcast -- a row below 2^31.
	h.Write(b[:])
	return h.Sum(nil)[:48]
}

// dasBuild makes block m's cells. Cell data is seeded pseudo-random: cells of an erasure-coded blob
// do not compress, so the gossip encoder's snappy leaves them their size.
func dasBuild(t *testing.T, cfg *dasConfig, m int) *dasBlock {
	t.Helper()
	slot := consensus.Slot(2048)
	if m > 1 {
		slot = consensus.Slot(4096 + m) // lint:ignore uintcast -- m is a small positive message number.
	}
	b := &dasBlock{slot: slot, index: m, blockRoot: workload.CellBlockRoot(slot)}
	b.arm = wireArm{name: fmt.Sprintf("das/%dx%d", dasColumns, cfg.rows), known: make(map[digest]int, dasColumns*cfg.rows), need: cfg.rows}
	b.roots = make([][32]byte, dasColumns)
	b.wire = make([][][]byte, dasColumns)
	var header *consensus.SignedBeaconBlockHeader
	var commitments, inclusion [][]byte
	if cfg.sidecars {
		b.side = make([][]byte, dasColumns)
		b.sideArm = wireArm{name: fmt.Sprintf("das/%d sidecars of %d", dasColumns, cfg.rows), known: make(map[digest]int, dasColumns), need: 1}
		// The header's body root carries the block root, from which the stub verifier derives the
		// column root; the other roots, the signature and the inclusion proof are bytes of their
		// sizes that do not compress, as the real ones do not, and are not checked.
		filler := func(k, n int) []byte {
			var out []byte
			for len(out) < n {
				out = append(out, dasCommitment(b.blockRoot, -1-k-len(out))...)
			}
			return out[:n]
		}
		header = &consensus.SignedBeaconBlockHeader{
			Message:   &consensus.BeaconBlockHeader{Slot: slot, ParentRoot: filler(1000, 32), StateRoot: filler(2000, 32), BodyRoot: bytes.Clone(b.blockRoot[:])},
			Signature: filler(3000, 96),
		}
		for r := range cfg.rows {
			commitments = append(commitments, dasCommitment(b.blockRoot, r))
		}
		for i := range 4 {
			inclusion = append(inclusion, filler(4000+100*i, 32))
		}
	}
	for c := range dasColumns {
		b.roots[c] = dasColumnRoot(b.blockRoot, c)
		b.wire[c] = make([][]byte, cfg.rows)
		var cells, proofs [][]byte
		for r := range cfg.rows {
			rng := rand.New(rand.NewPCG(uint64(m)<<32|uint64(c), uint64(r))) // lint:ignore uintcast -- small indices.
			cell := make([]byte, cfg.cellBytes)
			for i := 0; i < len(cell); i += 8 {
				var w [8]byte
				binary.LittleEndian.PutUint64(w[:], rng.Uint64())
				copy(cell[i:], w[:])
			}
			k := workload.SegKey{Slot: uint64(slot), BlockRoot: b.blockRoot, Group: b.roots[c], Index: uint32(r)} // lint:ignore uintcast -- a row below 32.
			prefix := k.Encode()
			proof := dasStubProof(prefix, cell)
			seg := append(append(append([]byte(nil), prefix...), cell...), proof...)
			var buf bytes.Buffer
			_, err := clp2pinterface.EncodeGossip(&buf, &consensus.ExecutionPayloadSegment{Segment: seg})
			require.NoError(t, err)
			w := bytes.Clone(buf.Bytes())
			b.wire[c][r] = w
			b.arm.msgs = append(b.arm.msgs, w)
			b.arm.known[digestOf(w)] = c*cfg.rows + r
			b.arm.total += len(w)
			b.arm.max = max(b.arm.max, len(w))
			cells, proofs = append(cells, cell), append(proofs, proof)
		}
		if cfg.sidecars {
			sc := &consensus.DataColumnSidecar{Index: uint64(c), Column: cells, KzgCommitments: commitments, KzgProofs: proofs, // lint:ignore uintcast -- a column below 128.
				SignedBlockHeader: header, KzgCommitmentsInclusionProof: inclusion}
			var buf bytes.Buffer
			_, err := clp2pinterface.EncodeGossip(&buf, sc)
			require.NoError(t, err)
			w := bytes.Clone(buf.Bytes())
			b.side[c] = w
			b.sideArm.msgs = append(b.sideArm.msgs, w)
			b.sideArm.known[digestOf(w)] = c
			b.sideArm.total += len(w)
			b.sideArm.max = max(b.sideArm.max, len(w))
		}
	}
	return b
}

// dasVerifySidecar is the stub verifier for a sidecar on column c's topic: a DataColumnSidecar of
// column c with a cell of the right length and a stub proof per row, each proof binding its cell
// to the block (the header's body root here) and the column, as dasVerify's does for one cell. It
// stands in for verify_data_column_sidecar and its KZG proofs; the header's signature and the
// inclusion proof are not checked, and the cost is SEGMENT_DAS_VERIFY_US's.
func dasVerifySidecar(data []byte, c, rows, cellBytes int) bool {
	sc := &consensus.DataColumnSidecar{}
	if err := clp2pinterface.DecodeGossip(data, sc); err != nil {
		return false
	}
	h := sc.GetSignedBlockHeader().GetMessage()
	if sc.Index != uint64(c) || len(sc.Column) != rows || len(sc.KzgProofs) != rows || h == nil || len(h.BodyRoot) != 32 { // lint:ignore uintcast -- a column below 128.
		return false
	}
	var root [32]byte
	copy(root[:], h.BodyRoot)
	group := dasColumnRoot(root, c)
	for r := range rows {
		k := workload.SegKey{Slot: uint64(h.Slot), BlockRoot: root, Group: group, Index: uint32(r)} // lint:ignore uintcast -- a row below 2^31.
		if len(sc.Column[r]) != cellBytes || !bytes.Equal(sc.KzgProofs[r], dasStubProof(k.Encode(), sc.Column[r])) {
			return false
		}
	}
	return true
}

// dasVerifier is a node's verification CPU under SEGMENT_DAS_VERIFY_US: at most the configured
// workers verify at once, a call costing fixed + per cell × its cells of virtual time. With a batch
// a free worker takes every waiting message whose cells fit (at least one) into one call, as a node
// receiving single cells would; without, each message is its own call, as Prysm checks each gossip
// sidecar. Per block it keeps the CPU time, the calls, the cells and each message's wait from its
// arrival at the validator to the verdict.
type dasVerifier struct {
	cfg    *dasConfig
	mu     sync.Mutex
	queue  []*dasVerifyReq
	queued int // the cells in queue
	// full is closed, and replaced, when a full batch has queued: every worker waiting out the
	// batching wait captured it under mu, so all of them wake.
	full   chan struct{}
	active int
	// inCall is the calls running; under SEGMENT_DAS_VERIFY_ADAPT a call's end also closes full.
	inCall int
	busy   time.Duration
	calls  int
	cells  int
	// largest is the most cells one call took.
	largest int
	waits   []time.Duration
}

// newDasVerifier is a verifier for cfg. Its wake-up channel is made at the first message, inside the
// cell's synctest bubble: a worker waiting on a channel made outside it would not be durably
// blocked, and virtual time would stop.
func newDasVerifier(cfg *dasConfig) *dasVerifier {
	return &dasVerifier{cfg: cfg}
}

type dasVerifyReq struct {
	cells int
	at    time.Time
	done  chan struct{}
}

// verify blocks for the message's verification.
func (v *dasVerifier) verify(cells int) {
	r := &dasVerifyReq{cells: cells, at: time.Now(), done: make(chan struct{})}
	v.mu.Lock()
	if v.full == nil {
		v.full = make(chan struct{})
	}
	v.queue = append(v.queue, r)
	v.queued += cells
	if v.cfg.verifyWait > 0 && v.queued >= v.cfg.verifyBatch {
		close(v.full)
		v.full = make(chan struct{})
	}
	if v.active < v.cfg.verifyWorkers {
		v.active++
		go v.work()
	}
	v.mu.Unlock()
	<-r.done
}

// work is one worker: it takes calls from the queue until the queue is empty, then exits, so no
// goroutine outlives the messages it serves.
func (v *dasVerifier) work() {
	for {
		v.mu.Lock()
		if len(v.queue) == 0 {
			v.active--
			v.mu.Unlock()
			return
		}
		if w := v.cfg.verifyWait; w > 0 && (!v.cfg.verifyAdapt || v.inCall > 0) {
			if age := time.Since(v.queue[0].at); age < w && v.queued < v.cfg.verifyBatch {
				full := v.full
				v.mu.Unlock()
				select {
				case <-time.After(w - age):
				case <-full:
				}
				continue
			}
		}
		n, cells := 1, v.queue[0].cells
		for v.cfg.verifyBatch > 0 && n < len(v.queue) && cells+v.queue[n].cells <= v.cfg.verifyBatch {
			cells += v.queue[n].cells
			n++
		}
		take := append([]*dasVerifyReq(nil), v.queue[:n]...)
		v.queue = v.queue[n:]
		v.queued -= cells
		cost := v.cfg.verifyFixed + time.Duration(cells)*v.cfg.verifyPerCell
		v.busy += cost
		v.calls++
		v.cells += cells
		v.largest = max(v.largest, cells)
		v.inCall++
		v.mu.Unlock()
		time.Sleep(cost)
		now := time.Now()
		v.mu.Lock()
		for _, r := range take {
			v.waits = append(v.waits, now.Sub(r.at))
		}
		v.inCall--
		if v.cfg.verifyAdapt && v.inCall == 0 {
			// The CPU is idle again: a worker waiting out the batching wait starts now.
			close(v.full)
			v.full = make(chan struct{})
		}
		v.mu.Unlock()
		for _, r := range take {
			close(r.done)
		}
	}
}

func (v *dasVerifier) reset() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.busy, v.calls, v.cells, v.largest, v.waits = 0, 0, 0, 0, nil
}

// dasVerify is the stub verifier for column c's topic: the message must be a cell of a block's
// column c, of the right length, with its stub proof. It stands in for
// verify_data_column_sidecar_kzg_proofs per cell, without its cost (SEGMENT_PROC_US prices it) and
// without the commitments' binding to the block.
func dasVerify(data []byte, c, rows, cellBytes int) bool {
	k, ok := workload.PrefixFromGossip(data)
	if !ok || k.Index >= uint32(rows) || k.Group != dasColumnRoot(k.BlockRoot, c) || !dasSlotOK(k) { // lint:ignore uintcast -- rows below 2^31.
		return false
	}
	decoded, err := clp2pinterface.DecodeSnappy(data, consensus.MaxPayloadSize)
	if err != nil || len(decoded) != workload.SSZBytesFieldOffset+workload.PrefixLen+cellBytes+dasProofBytes {
		return false
	}
	seg := decoded[workload.SSZBytesFieldOffset:]
	prefix, cell, proof := seg[:workload.PrefixLen], seg[workload.PrefixLen:workload.PrefixLen+cellBytes], seg[workload.PrefixLen+cellBytes:]
	return bytes.Equal(proof, dasStubProof(prefix, cell))
}

// dasState is the column proxy's live state for a cell.
type dasState struct {
	cfg  *dasConfig
	n    int
	seed uint64
	// custody per node, sorted; node 0 and the supernodes hold every column.
	custody    [][]int
	custodians [][]int // per column, node 0 excluded
	super      []bool
	// preseed per node: 0 none, 1 every blob, 2 every blob but the block's last.
	preseed []int8
	// the graph: links the floor added for custody, for the source and for the repair floor, each
	// added link with its pass (the dump's shape record), and each node-column's custodian links
	// after it (node 0 excluded).
	addedCustody, addedSource, addedSubnet, addedRepair int
	shaped                                              []xcShapeEdge
	linksPerNodeCol                                     []int
	// The rows network (dump only): each node's row subnet, -1 for none; the row reconstructors.
	rowSubnet []int
	recon     []bool
	// sourceLinks is, per column, the source's links to its custodians: its topic peers there.
	sourceLinks []int
	// per node, column -> topic and subscription.
	topics  []map[int]*pubsub.Topic
	subs    []map[int]*pubsub.Subscription
	tracers []*dasTracer
	// verifiers per node when verification is priced, nil when it is free.
	verifiers []*dasVerifier
	block     *dasBlock
	wg        *sync.WaitGroup
	// per message
	mu                       sync.Mutex
	colAt                    []map[int]time.Duration // per node, column -> completion after publish
	start                    time.Time
	accepts                  atomic.Int64
	rejects                  atomic.Int64
	misroute                 atomic.Int64
	preseedCells, reconCells atomic.Int64
	reconRows                atomic.Int64
	reconBy                  map[int]bool
	// superRows is each supernode's cells held per row, as its watcher last saw them (diagnostic).
	superRows map[int][]int
	// fromLocal and fromGossip are, per node, the cells first acquired from its own publication
	// (mempool or reconstruction) and from a peer.
	fromLocal, fromGossip []atomic.Int64
	reconFirst, reconLast time.Duration
	// trace is SEGMENT_DAS_TRACE's record, nil without it; peerIdx maps a host to its node index.
	trace   *dasTrace
	peerIdx map[peer.ID]int
}

// dasTrace records, per block, each node's first copy of each message as its validator saw it: the
// entry (the copy's arrival, pubsub's queue being free of virtual time), the verdict (after the
// priced check), and the node it came from (itself for its own publication). A node forwards a
// message only after its verdict, so a node's last message, its sender's record of the same
// message and so on back to the publication are the chain that set its completion: each hop's
// check (verdict less entry) and the rest (entry less the sender's verdict: the sender's queue and
// scheduling, the wire, the latency). Reconstructions are kept apart, with their time and size.
type dasTrace struct {
	mu    sync.Mutex
	start time.Time
	recs  []dasTraceRec
	recon []dasTraceRecon
}

type dasTraceRec struct {
	node, from  int32
	col, row    int16 // row -1: a sidecar, every row
	at, verdict time.Duration
}

type dasTraceRecon struct {
	node        int
	at          time.Duration
	rows, cells int
}

func (tr *dasTrace) add(node, from, col, row int, at, verdict time.Time) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.recs = append(tr.recs, dasTraceRec{node: int32(node), from: int32(from), col: int16(col), row: int16(row), // lint:ignore uintcast -- node indices and a column and row below 2^15.
		at: at.Sub(tr.start), verdict: verdict.Sub(tr.start)})
}

// dump writes the block's trace, gzip'd, one record a line, times in µs after the publish:
//
//	n node super preseed custody   (custody comma-separated)
//	u node col row from at verdict (row -1: a sidecar)
//	r node at rows cells           (a supernode's reconstruction)
//	c node col at                  (the node completed the column)
func (d *dasState) dumpTrace(msg int) error {
	tr := d.trace
	tr.mu.Lock()
	defer tr.mu.Unlock()
	f, err := os.Create(fmt.Sprintf("%s.m%d.tsv.gz", d.cfg.trace, msg))
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }() // the early returns below; the Close at the end reports its error
	zw := gzip.NewWriter(f)
	w := bufio.NewWriter(zw)
	us := func(x time.Duration) int64 { return x.Microseconds() }
	var werr error // the first write error, returned after the loops
	write := func(format string, a ...any) {
		if werr == nil {
			_, werr = fmt.Fprintf(w, format, a...)
		}
	}
	write("# das trace: seed %d block %d n %d sidecars %v rows %d withhold %d verify %v+%v batch %d wait %v; times in µs after the publish\n",
		d.seed, msg, d.n, d.cfg.sidecars, d.cfg.rows, d.cfg.withhold, d.cfg.verifyFixed, d.cfg.verifyPerCell, d.cfg.verifyBatch, d.cfg.verifyWait)
	for i := range d.n {
		cs := make([]string, len(d.custody[i]))
		for k, c := range d.custody[i] {
			cs[k] = strconv.Itoa(c)
		}
		sup := 0
		if d.super[i] {
			sup = 1
		}
		write("n %d %d %d %s\n", i, sup, d.preseed[i], strings.Join(cs, ","))
	}
	for _, r := range tr.recs {
		write("u %d %d %d %d %d %d\n", r.node, r.col, r.row, r.from, us(r.at), us(r.verdict))
	}
	for _, r := range tr.recon {
		write("r %d %d %d %d\n", r.node, us(r.at), r.rows, r.cells)
	}
	for i, m := range d.colAt {
		for c, at := range m {
			write("c %d %d %d\n", i, c, us(at))
		}
	}
	if werr != nil {
		return werr
	}
	if err := w.Flush(); err != nil {
		return err
	}
	if err := zw.Close(); err != nil {
		return err
	}
	return f.Close()
}

// newDasState draws custody, supernodes and pre-seeding for an n-node cell at seed.
func newDasState(t *testing.T, cfg *dasConfig, n int, seed uint64) *dasState {
	t.Helper()
	startMemoryWatch()
	d := &dasState{cfg: cfg, n: n, seed: seed, custody: make([][]int, n), super: make([]bool, n), preseed: make([]int8, n),
		fromLocal: make([]atomic.Int64, n), fromGossip: make([]atomic.Int64, n)}
	all := make([]int, dasColumns)
	for c := range all {
		all[c] = c
	}
	nSuper := 0
	if cfg.superPct > 0 {
		// cell.MeshLinkCounts' formula, so that with SEGMENT_DATACENTER_PCT at the same share the
		// supernodes are exactly the datacenter block.
		nSuper = max(1, cfg.superPct*(n-1)/100)
	}
	for i := range n {
		if i == 0 || i <= nSuper {
			d.custody[i] = all
			d.super[i] = i > 0
			continue
		}
		d.custody[i] = dasCustody(t, dasNodeID(seed, i), cfg.cgc)
	}
	// The rows network (dump only): a row subnet per node but the source, and the reconstructors,
	// a seeded rank of the nodes that are neither the source nor supernodes, on a domain of its
	// own, each custodying 64 columns (EIP-8371's reconstructors; the toy's --reconstructors).
	d.rowSubnet = make([]int, n)
	d.recon = make([]bool, n)
	for i := range n {
		d.rowSubnet[i] = -1
		if i > 0 && cfg.rowSubnets > 0 {
			d.rowSubnet[i] = dasRowSubnet(dasNodeID(seed, i), cfg.rowSubnets)
		}
	}
	if cfg.reconPct > 0 {
		var pool []int
		for i := nSuper + 1; i < n; i++ {
			pool = append(pool, i)
		}
		s := geoMix(seed ^ 0x5EC0_4EC0_4EC0_4EC0)
		sort.Slice(pool, func(a, b int) bool { return geoMix(s^uint64(pool[a])) > geoMix(s^uint64(pool[b])) }) // lint:ignore uintcast -- node indices.
		k := max(1, (cfg.reconPct*(n-1)+50)/100)
		for _, i := range pool[:min(k, len(pool))] {
			d.recon[i] = true
			d.custody[i] = dasCustody(t, dasNodeID(seed, i), 64)
		}
	}
	d.custodians = make([][]int, dasColumns)
	for i := 1; i < n; i++ {
		for _, c := range d.custody[i] {
			d.custodians[c] = append(d.custodians[c], i)
		}
	}
	if cfg.trace != "" {
		d.trace = &dasTrace{}
	}
	if cfg.verifies() {
		d.verifiers = make([]*dasVerifier, n)
		for i := range d.verifiers {
			d.verifiers[i] = newDasVerifier(cfg)
		}
	}
	// Pre-seeding by a seeded rank of the other nodes, on a domain of its own.
	if cfg.preseedFull+cfg.preseedMiss > 0 {
		order := make([]int, 0, n-1)
		for i := 1; i < n; i++ {
			order = append(order, i)
		}
		s := geoMix(seed ^ 0xDA5DA5DA5DA5DA5D)
		sort.Slice(order, func(a, b int) bool { return geoMix(s^uint64(order[a])) > geoMix(s^uint64(order[b])) }) // lint:ignore uintcast -- node indices.
		full := (cfg.preseedFull*(n-1) + 50) / 100
		miss := (cfg.preseedMiss*(n-1) + 50) / 100
		for k, i := range order {
			switch {
			case k < full:
				d.preseed[i] = 1
			case k < full+miss:
				d.preseed[i] = 2
			}
		}
	}
	return d
}

// shape adds the links subnet peer search would: in a seeded order each node other than the
// source adds custodian links for each of its columns until it has cfg.floor of them or all there
// are, then the source until it has cfg.sourceFloor for every column (the toy's custody_topology).
func (d *dasState) shape(edges []edge) []edge {
	conns := make([]map[int]bool, d.n)
	for i := range conns {
		conns[i] = map[int]bool{}
	}
	for _, e := range edges {
		conns[e.A][e.B], conns[e.B][e.A] = true, true
	}
	isCust := func(u, c int) bool { _, ok := slices.BinarySearch(d.custody[u], c); return ok }
	rng := rand.New(rand.NewPCG(d.seed, 0xDA5F100D))
	link := func(a, b int, pass string) {
		conns[a][b], conns[b][a] = true, true
		edges = append(edges, newEdge(a, b))
		d.shaped = append(d.shaped, xcShapeEdge{A: min(a, b), B: max(a, b), Pass: pass})
	}
	order := rng.Perm(d.n - 1)
	for _, o := range order {
		v := o + 1
		for _, c := range d.custody[v] {
			have := 0
			var pool []int
			for _, u := range d.custodians[c] {
				switch {
				case u == v:
				case conns[v][u]:
					have++
				default:
					pool = append(pool, u)
				}
			}
			need := min(d.cfg.floor, len(d.custodians[c])-1) - have
			rng.Shuffle(len(pool), func(a, b int) { pool[a], pool[b] = pool[b], pool[a] })
			for k := 0; k < need && k < len(pool); k++ {
				link(v, pool[k], "custody_floor")
				d.addedCustody++
			}
		}
	}
	for c := range dasColumns {
		have := 0
		var pool []int
		for _, u := range d.custodians[c] {
			if conns[0][u] {
				have++
			} else {
				pool = append(pool, u)
			}
		}
		need := min(d.cfg.sourceFloor, len(d.custodians[c])) - have
		rng.Shuffle(len(pool), func(a, b int) { pool[a], pool[b] = pool[b], pool[a] })
		for k := 0; k < need && k < len(pool); k++ {
			link(0, pool[k], "source_fanout")
			d.addedSource++
		}
	}
	// The subnet floor (dump only, the toy's family_topology over the row subnets, as peer search
	// for subnet coverage does): each row member, in a seeded order, adds fellow members of its
	// subnet until it has cfg.floor of them, or all there are; the source is in no subnet. Drawn
	// from a generator of its own, after the custody floor and the source's fanout, so that with
	// reconstructors at 0 those two passes draw what a cell without rows draws.
	if d.cfg.rowSubnets > 0 {
		members := make([][]int, d.cfg.rowSubnets)
		for v := 1; v < d.n; v++ {
			if s := d.rowSubnet[v]; s >= 0 {
				members[s] = append(members[s], v)
			}
		}
		srng := rand.New(rand.NewPCG(d.seed, 0xDA5_5B4E7))
		order := srng.Perm(d.n - 1)
		for _, o := range order {
			v := o + 1
			s := d.rowSubnet[v]
			if s < 0 {
				continue
			}
			have := 0
			var pool []int
			for _, u := range members[s] {
				switch {
				case u == v:
				case conns[v][u]:
					have++
				default:
					pool = append(pool, u)
				}
			}
			need := min(d.cfg.floor, len(members[s])-1) - have
			srng.Shuffle(len(pool), func(a, b int) { pool[a], pool[b] = pool[b], pool[a] })
			for k := 0; k < need && k < len(pool); k++ {
				link(v, pool[k], "subnet_floor")
				d.addedSubnet++
			}
		}
	}
	// The repair floor (dump only, the toy's custody_topology rule): each row member, in index
	// order, adds custodian links for every column it does not custody until it has the floor of
	// them, or all there are; drawn from a generator of its own after the other passes.
	if d.cfg.repairFloor > 0 {
		rrng := rand.New(rand.NewPCG(d.seed, 0xDA54EFA12))
		for v := 1; v < d.n; v++ {
			if d.rowSubnet[v] < 0 {
				continue
			}
			for c := range dasColumns {
				if isCust(v, c) {
					continue
				}
				have := 0
				var pool []int
				for _, u := range d.custodians[c] {
					switch {
					case u == v:
					case conns[v][u]:
						have++
					default:
						pool = append(pool, u)
					}
				}
				need := min(d.cfg.repairFloor, len(d.custodians[c])) - have
				rrng.Shuffle(len(pool), func(a, b int) { pool[a], pool[b] = pool[b], pool[a] })
				for k := 0; k < need && k < len(pool); k++ {
					link(v, pool[k], "repair_floor")
					d.addedRepair++
				}
			}
		}
	}
	for v := 1; v < d.n; v++ {
		for _, c := range d.custody[v] {
			k := 0
			for u := range conns[v] {
				if u != 0 && isCust(u, c) {
					k++
				}
			}
			d.linksPerNodeCol = append(d.linksPerNodeCol, k)
		}
	}
	d.sourceLinks = make([]int, dasColumns)
	for u := range conns[0] {
		for _, c := range d.custody[u] {
			d.sourceLinks[c]++
		}
	}
	return edges
}

// join joins and subscribes every node to its columns' topics, with the stub verifier on each, and
// waits for the meshes as the custody wait does: a loose floor, what formed is reported.
func (d *dasState) join(t *testing.T, nw *simNetwork, v *q6Variant) {
	t.Helper()
	d.topics = make([]map[int]*pubsub.Topic, d.n)
	d.subs = make([]map[int]*pubsub.Subscription, d.n)
	d.peerIdx = make(map[peer.ID]int, d.n)
	for i, h := range nw.Hosts {
		d.peerIdx[h.ID()] = i
	}
	for i, ps := range nw.Pubsubs {
		d.topics[i], d.subs[i] = map[int]*pubsub.Topic{}, map[int]*pubsub.Subscription{}
		self := nw.Hosts[i].ID()
		for c := range dasColumns {
			// A node verifies its custody's columns.
			if !slices.Contains(d.custody[i], c) {
				continue
			}
			ts := dasTopic(c)
			col := c
			opts := []pubsub.ValidatorOpt{}
			if gossipsub.ProcCost() == 0 && !d.cfg.verifies() {
				opts = append(opts, pubsub.WithValidatorInline(true))
			}
			// The source built every cell and receives none it needs; it verifies nothing, which is
			// also what lets the control cell (SEGMENT_DAS_CONTROL) leave it.
			if i > 0 {
				require.NoError(t, ps.RegisterTopicValidator(ts, func(_ context.Context, _ peer.ID, m *pubsub.Message) pubsub.ValidationResult {
					var entry time.Time
					if d.trace != nil {
						entry = time.Now()
					}
					if dc := gossipsub.ProcCost(); dc > 0 {
						time.Sleep(dc)
					}
					// A node's own publication (its mempool's or its reconstruction's cells) is
					// built, not received: no proof to check.
					if d.verifiers != nil && m.ReceivedFrom != self {
						d.verifiers[i].verify(d.cfg.msgCells())
					}
					ok := false
					if d.cfg.sidecars {
						ok = dasVerifySidecar(m.Data, col, d.cfg.rows, d.cfg.cellBytes)
					} else {
						ok = dasVerify(m.Data, col, d.cfg.rows, d.cfg.cellBytes)
					}
					if !ok {
						d.rejects.Add(1)
						return pubsub.ValidationReject
					}
					d.accepts.Add(1)
					if d.trace != nil {
						row := -1
						if !d.cfg.sidecars {
							k, _ := workload.PrefixFromGossip(m.Data)
							row = int(k.Index) // lint:ignore uintcast -- a row below 2^31.
						}
						from, known := d.peerIdx[m.ReceivedFrom]
						if !known {
							from = -1
						}
						d.trace.add(i, from, col, row, entry, time.Now())
					}
					return pubsub.ValidationAccept
				}, opts...))
			}
			topic, err := ps.Join(ts)
			require.NoError(t, err)
			sub, err := topic.Subscribe(pubsub.WithBufferSize(network.SubscriptionBuffer))
			require.NoError(t, err)
			d.topics[i][c], d.subs[i][c] = topic, sub
			d.tracers[i].join(ts)
		}
	}
	time.Sleep(network.MeshFormation)
	network.Settle(false)
}

func (d *dasState) cancel() {
	for _, m := range d.subs {
		for _, s := range m {
			s.Cancel()
		}
	}
}

// settle waits for the column meshes on a loose floor (half of Dlo per column, capped at the
// custodian links a node has) and summarises mesh slots per node-column.
func (d *dasState) settle(t *testing.T, tracers []*recordingTracer) string {
	t.Helper()
	lo := gossipsub.MeshParams().Dlo / 2
	deadline := time.Now().Add(meshSettleTimeout)
	for {
		short := 0
		for i := 1; i < d.n; i++ {
			if tracers[i].MeshSlots() < lo*len(d.custody[i]) {
				short++
			}
		}
		if short <= d.n/20 || time.Now().After(deadline) {
			break
		}
		time.Sleep(meshPollInterval)
		settle(false)
	}
	per := make([]int, 0, d.n-1)
	for i := 1; i < d.n; i++ {
		per = append(per, tracers[i].MeshSlots()*100/max(1, len(d.custody[i])))
	}
	sort.Ints(per)
	return fmt.Sprintf("column meshes: slots per node-column min %.2f median %.2f max %.2f (source %d slots over %d columns)",
		float64(per[0])/100, float64(per[len(per)/2])/100, float64(per[len(per)-1])/100, tracers[0].MeshSlots(), dasColumns)
}

// graphLine describes the custody draw and the graph.
func (d *dasState) graphLine() string {
	per := make([]int, dasColumns)
	for c := range per {
		per[c] = len(d.custodians[c])
	}
	sort.Ints(per)
	links := append([]int(nil), d.linksPerNodeCol...)
	sort.Ints(links)
	zero := 0
	for _, k := range links {
		if k == 0 {
			zero++
		}
	}
	src := append([]int(nil), d.sourceLinks...)
	sort.Ints(src)
	nSuper, full, miss := 0, 0, 0
	for i := range d.n {
		if d.super[i] {
			nSuper++
		}
		switch d.preseed[i] {
		case 1:
			full++
		case 2:
			miss++
		}
	}
	line := fmt.Sprintf("%s: %d columns x %d rows, cell %d B + %d B stub proof; custody %d columns per node (das-core get_custody_groups), %d supernodes; "+
		"custodians per column min %d median %d max %d; custodian links per node-column min %d median %d max %d (%d with none), floor %d added %d links, source floor %d added %d (source's custodian links per column min %d median %d max %d; it is a member of every column's mesh, the toy's source of none); "+
		"pre-seeded %d with every blob, %d missing the last, at +%v; withheld %d columns",
		dasLabel, dasColumns, d.cfg.rows, d.cfg.cellBytes, dasProofBytes, d.cfg.cgc, nSuper,
		per[0], per[len(per)/2], per[len(per)-1], links[0], links[len(links)/2], links[len(links)-1], zero,
		d.cfg.floor, d.addedCustody, d.cfg.sourceFloor, d.addedSource, src[0], src[len(src)/2], src[len(src)-1], full, miss, d.cfg.preseedDelay, d.cfg.withhold)
	if d.cfg.rowSubnets > 0 {
		members, recon := 0, 0
		for i := range d.n {
			if d.rowSubnet[i] >= 0 {
				members++
			}
			if d.recon[i] {
				recon++
			}
		}
		line += fmt.Sprintf("; rows network (dump only): %d row subnets over %d members, %d reconstructors of 64 columns, subnet floor %d added %d links, repair floor %d added %d links", d.cfg.rowSubnets, members, recon, d.cfg.floor, d.addedSubnet, d.cfg.repairFloor, d.addedRepair)
	}
	return line
}

// predictedComplete is the withholding known answer: the nodes other than the source whose custody
// lies wholly in the published columns, which are the only ones that can complete without repair.
func (d *dasState) predictedComplete() int {
	k := 0
	for i := 1; i < d.n; i++ {
		if d.super[i] || len(d.custody[i]) == 0 {
			continue // supernodes rebuild; a sampler custodies nothing
		}
		if d.custody[i][len(d.custody[i])-1] < dasColumns-d.cfg.withhold {
			k++
		}
	}
	return k
}

// newMessage starts block m.
func (d *dasState) newMessage(b *dasBlock) {
	d.mu.Lock()
	d.block = b
	d.colAt = make([]map[int]time.Duration, d.n)
	d.reconFirst, d.reconLast = 0, 0
	d.mu.Unlock()
	d.accepts.Store(0)
	d.rejects.Store(0)
	d.misroute.Store(0)
	d.preseedCells.Store(0)
	d.reconCells.Store(0)
	d.reconRows.Store(0)
	for i := range d.fromLocal {
		d.fromLocal[i].Store(0)
		d.fromGossip[i].Store(0)
	}
	d.mu.Lock()
	d.reconBy, d.superRows = nil, nil
	d.mu.Unlock()
	for _, tr := range d.tracers {
		tr.reset()
	}
	for _, v := range d.verifiers {
		v.reset()
	}
	if d.trace != nil {
		d.trace.mu.Lock()
		d.trace.recs, d.trace.recon = nil, nil
		d.trace.mu.Unlock()
	}
}

// arm takes the message's publish instant, which every completion and delay is measured from, and
// the wait group its goroutines join. Called by q6Run.Watch before any watcher starts.
func (d *dasState) arm(wg *sync.WaitGroup, start time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.wg, d.start = wg, start
	if d.trace != nil {
		d.trace.mu.Lock()
		d.trace.start = start
		d.trace.mu.Unlock()
	}
}

// heldRows is what node i's mempool gives it of column c: every row, every row but the last, or none.
func (d *dasState) heldRows(i int) int {
	switch d.preseed[i] {
	case 1:
		return d.cfg.rows
	case 2:
		return d.cfg.rows - 1
	}
	return 0
}

// publish sends the block: the source's cells of every published column in one batch, column by
// column, and each pre-seeded node's cells of its own columns at the pre-seed delay.
func (d *dasState) publish(ctx context.Context, nw *simNetwork) error {
	d.mu.Lock()
	b := d.block
	d.mu.Unlock()
	for i := 1; i < d.n; i++ {
		rows := d.heldRows(i)
		// A sidecar needs every blob: engine_getBlobsV2 returns all of them or none.
		if rows == 0 || (d.cfg.sidecars && rows < d.cfg.rows) {
			continue
		}
		d.wg.Add(1)
		go func(i, rows int) {
			defer d.wg.Done()
			time.Sleep(d.cfg.preseedDelay)
			var batch pubsub.MessageBatch
			k := 0
			for _, c := range d.custody[i] {
				if d.cfg.sidecars {
					if err := d.topics[i][c].AddToBatch(ctx, &batch, b.side[c]); err == nil {
						k += rows
					}
					continue
				}
				for r := range rows {
					if err := d.topics[i][c].AddToBatch(ctx, &batch, b.wire[c][r]); err == nil {
						k++
					}
				}
			}
			if err := nw.Pubsubs[i].PublishBatch(&batch); err == nil {
				d.preseedCells.Add(int64(k))
			}
		}(i, rows)
	}
	var batch pubsub.MessageBatch
	k := 0
	for c := range dasColumns - d.cfg.withhold {
		if d.cfg.sidecars {
			if err := d.topics[0][c].AddToBatch(ctx, &batch, b.side[c]); err != nil {
				return err
			}
			k++
			continue
		}
		for r := range d.cfg.rows {
			if err := d.topics[0][c].AddToBatch(ctx, &batch, b.wire[c][r]); err != nil {
				return err
			}
			k++
		}
	}
	if k == 0 {
		return nil
	}
	return nw.Pubsubs[0].PublishBatch(&batch)
}

// watchNode reads node idx's column subscriptions until every column of its custody is complete. A
// supernode holding half the columns schedules its reconstruction. (In Prysm a completed column was
// also filed with the stop-pull gate and announced whole under SEGMENT_STOP_PULL and
// SEGMENT_HAVE_COMPLETE; both need SEGMENT_STRUCTURED_IDS, which the whole arm's cells refuse.)
func (d *dasState) watchNode(ctx context.Context, v *q6Variant, idx int, ps *pubsub.PubSub, self peer.ID) bool {
	d.mu.Lock()
	b, start := d.block, d.start
	d.colAt[idx] = map[int]time.Duration{}
	d.mu.Unlock()
	rows := d.cfg.rows
	type got struct {
		msg *pubsub.Message
		col int
	}
	ch := make(chan got, 256)
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	for c, sub := range d.subs[idx] {
		go func(c int, sub *pubsub.Subscription) {
			for {
				msg, err := sub.Next(rctx)
				if err != nil {
					return
				}
				select {
				case ch <- got{msg, c}:
				case <-rctx.Done():
					return
				}
			}
		}(c, sub)
	}
	held := make(map[int][]bool, len(d.custody[idx]))
	count := make(map[int]int, len(d.custody[idx]))
	for _, c := range d.custody[idx] {
		held[c] = make([]bool, rows)
	}
	done, total := 0, 0
	// A supernode rebuilds a row once it holds half its cells (recover_cells_and_kzg_proofs needs
	// any 64 of 128), at the reconstruction delay or when the row reaches half if later: the toy's
	// second phase, per row, PeerDAS's reconstruction delayed.
	var recon <-chan time.Time
	reconArmed := false
	rowCols := make([]int, rows)
	rebuilt := make([]bool, rows)
	rebuildRows := func(rs []int) {
		var cells [][2]int
		for _, r := range rs {
			rebuilt[r] = true
			for c := range dasColumns {
				if !held[c][r] {
					cells = append(cells, [2]int{c, r})
				}
			}
		}
		if d.cfg.reconByColumn {
			sort.Slice(cells, func(a, b int) bool {
				return cells[a][0] < cells[b][0] || (cells[a][0] == cells[b][0] && cells[a][1] < cells[b][1])
			})
		}
		if len(cells) > 0 {
			d.reconstruct(ctx, idx, ps, b, cells, len(rs), start)
		}
	}
	if d.super[idx] {
		reconAt := start.Add(d.cfg.reconDelay)
		if d.cfg.reconJitter > 0 {
			reconAt = reconAt.Add(time.Duration(geoMix(d.seed^uint64(idx)^uint64(b.slot)) % uint64(d.cfg.reconJitter))) // lint:ignore uintcast -- a node index and a slot.
		}
		recon = time.After(max(0, time.Until(reconAt)))
	}
	for done < len(d.custody[idx]) {
		var g got
		var c int
		var rs []int
		select {
		case g = <-ch:
		case <-recon:
			recon, reconArmed = nil, true
			var rs []int
			for r := range rows {
				if 2*rowCols[r] >= dasColumns && rowCols[r] < dasColumns {
					rs = append(rs, r)
				}
			}
			rebuildRows(rs)
			continue
		case <-ctx.Done():
			return false
		}
		// The rows this message brings: its cell's, or every row a sidecar's column still lacks.
		if d.cfg.sidecars {
			ci, ok := b.sideArm.known[digestOf(g.msg.Data)]
			if !ok {
				continue
			}
			c = ci
			if c == g.col {
				for r := range rows {
					if !held[c][r] {
						rs = append(rs, r)
					}
				}
			}
		} else {
			gi, ok := b.arm.known[digestOf(g.msg.Data)]
			if !ok {
				continue
			}
			c = gi / rows
			if c == g.col && !held[c][gi%rows] {
				rs = []int{gi % rows}
			}
		}
		if c != g.col {
			d.misroute.Add(1)
			continue
		}
		if len(rs) == 0 {
			continue
		}
		var ready []int
		for _, r := range rs {
			held[c][r] = true
			count[c]++
			total++
			rowCols[r]++
			if reconArmed && !rebuilt[r] && 2*rowCols[r] >= dasColumns && rowCols[r] < dasColumns {
				ready = append(ready, r)
			}
		}
		if g.msg.ReceivedFrom == self {
			d.fromLocal[idx].Add(int64(len(rs)))
		} else {
			d.fromGossip[idx].Add(int64(len(rs)))
		}
		if d.super[idx] {
			d.mu.Lock()
			if d.superRows == nil {
				d.superRows = map[int][]int{}
			}
			d.superRows[idx] = append(d.superRows[idx][:0], rowCols...)
			d.mu.Unlock()
		}
		if len(ready) > 0 {
			rebuildRows(ready)
		}
		if count[c] < rows {
			continue
		}
		done++
		at := time.Since(start)
		d.mu.Lock()
		d.colAt[idx][c] = at
		d.mu.Unlock()
	}
	return true
}

// reconstruct publishes, from supernode idx, the cells of rows it rebuilt (column, row pairs it did
// not hold). Published in a goroutine of its own, since its own subscriptions deliver what it
// publishes and the watcher must drain them.
func (d *dasState) reconstruct(ctx context.Context, idx int, ps *pubsub.PubSub, b *dasBlock, missing [][2]int, rows int, start time.Time) {
	at := time.Since(start)
	d.mu.Lock()
	if d.reconFirst == 0 || at < d.reconFirst {
		d.reconFirst = at
	}
	d.reconLast = max(d.reconLast, at)
	if d.reconBy == nil {
		d.reconBy = map[int]bool{}
	}
	d.reconBy[idx] = true
	d.mu.Unlock()
	if d.trace != nil {
		d.trace.mu.Lock()
		d.trace.recon = append(d.trace.recon, dasTraceRecon{node: idx, at: at, rows: rows, cells: len(missing)})
		d.trace.mu.Unlock()
	}
	d.reconRows.Add(int64(rows))
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		var batch pubsub.MessageBatch
		k := 0
		// A sidecar node rebuilds whole columns: the sidecars of the columns it lacked. (Prysm marked
		// these publications WithRebuiltPublication, which only the old fork's own-chunks-first
		// writer rule read, under its HAVE bitmaps: nothing on stock gossipsub.)
		sent := map[int]bool{}
		for _, cr := range missing {
			if d.cfg.sidecars {
				if !sent[cr[0]] {
					sent[cr[0]] = true
					if err := d.topics[idx][cr[0]].AddToBatch(ctx, &batch, b.side[cr[0]]); err == nil {
						k += d.cfg.rows
					}
				}
				continue
			}
			if err := d.topics[idx][cr[0]].AddToBatch(ctx, &batch, b.wire[cr[0]][cr[1]]); err == nil {
				k++
			}
		}
		if err := ps.PublishBatch(&batch); err == nil {
			d.reconCells.Add(int64(k))
		}
	}()
}

// memoryWatch samples the live heap after the last collection and the goroutine stacks every 200 ms
// of real time, outside the bubble, keeping their maxima; no profile and no forced collection (the
// profile hook's own collections inflated the peaks). Started once per process.
var memoryWatch struct {
	once        sync.Once
	mu          sync.Mutex
	live, stack uint64
}

func startMemoryWatch() {
	memoryWatch.once.Do(func() {
		go func() {
			s := []metrics.Sample{{Name: "/gc/heap/live:bytes"}, {Name: "/memory/classes/heap/stacks:bytes"}}
			for range time.Tick(200 * time.Millisecond) {
				metrics.Read(s)
				memoryWatch.mu.Lock()
				memoryWatch.live = max(memoryWatch.live, s[0].Value.Uint64())
				memoryWatch.stack = max(memoryWatch.stack, s[1].Value.Uint64())
				memoryWatch.mu.Unlock()
			}
		}()
	})
}

// memoryLine is the block's memory line: the maxima so far, their 1.5 × sum (the limit's basis)
// and the limit in force, for the gate's check of each cell against the table.
func memoryLine() string {
	s := []metrics.Sample{{Name: "/gc/heap/live:bytes"}, {Name: "/memory/classes/heap/stacks:bytes"}}
	metrics.Read(s)
	memoryWatch.mu.Lock()
	memoryWatch.live = max(memoryWatch.live, s[0].Value.Uint64())
	memoryWatch.stack = max(memoryWatch.stack, s[1].Value.Uint64())
	live, stack := memoryWatch.live, memoryWatch.stack
	memoryWatch.mu.Unlock()
	limit := "none"
	if l := debug.SetMemoryLimit(-1); l < math.MaxInt64 {
		limit = fmt.Sprintf("%d MiB", l>>20)
	}
	return fmt.Sprintf("memory: live heap max %d MiB, stacks max %d MiB, (live + stacks) × 1.5 = %d MiB; GOMEMLIMIT %s", live>>20, stack>>20, (live+stack)*3/2>>20, limit)
}

// line is one block's report.
func (d *dasState) line(s cell.DiffusionStats, nw *simNetwork) []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	// Exact encoded bytes per column, as the arm carries it (cells or a sidecar); a node's custody
	// and the block are sums of them.
	label := dasLabel
	if d.cfg.sidecars {
		label = dasSidecarLabel
	}
	colBytes := make([]float64, dasColumns)
	block := 0.0
	for c := range dasColumns {
		if d.cfg.sidecars {
			colBytes[c] = float64(len(d.block.side[c]))
		} else {
			for _, w := range d.block.wire[c] {
				colBytes[c] += float64(len(w))
			}
		}
		block += colBytes[c]
	}
	// Per column, the last custodian's completion; columns some custodian never completed; columns
	// nobody custodies (possible at small n) apart.
	lastPerCol := make([]time.Duration, 0, dasColumns)
	short, unassigned := 0, 0
	for c := range dasColumns {
		if len(d.custodians[c]) == 0 {
			unassigned++
			continue
		}
		var last time.Duration
		ok := true
		for _, i := range d.custodians[c] {
			at, done := d.colAt[i][c]
			if !done {
				ok = false
				break
			}
			last = max(last, at)
		}
		if ok {
			lastPerCol = append(lastPerCol, last)
		} else {
			short++
		}
	}
	slices.Sort(lastPerCol)
	q := func(xs []time.Duration, p float64) string {
		if len(xs) == 0 {
			return "-"
		}
		return xs[int(float64(len(xs)-1)*p)].Round(time.Millisecond).String()
	}
	// Copies of own custody, per node other than the source, supernodes apart: payload bytes received
	// to completion (the driver's rxAtComp) and by this report (after the horizon), control bytes
	// received, and bytes written to the wire since publish (the fork's UploadStats, write side, so a
	// push cancelled in the queue does not count), each over the node's own custody's encoded bytes.
	type copies struct{ toComp, rxAll, ctrl, up []float64 }
	var regular, supers copies
	outside, received := int64(0), int64(0)
	exact, withheldNodes := 0, 0
	for i := 1; i < d.n; i++ {
		own := 0.0
		for _, c := range d.custody[i] {
			own += colBytes[c]
		}
		_, _, rx, _ := s.Tracers[i].Counts()
		cp := &regular
		if d.super[i] {
			cp = &supers
		}
		rxAtComp := int64(s.RxAtComp[i])
		cp.rxAll = append(cp.rxAll, float64(int64(rx))/own)
		cp.ctrl = append(cp.ctrl, float64(s.Tracers[i].ControlSeen().BytesRecv)/own)
		cp.up = append(cp.up, float64(uploadStatsOf(nw.Pubsubs[i]).AllBytes)/own)
		if s.CompAt[i] > 0 {
			cp.toComp = append(cp.toComp, float64(rxAtComp)/own)
		}
		o, r := d.tracers[i].counts()
		outside += o
		received += r
		// The withholding known answer, per node: the columns it never completed are exactly its
		// withheld ones.
		if d.cfg.withhold > 0 && !d.super[i] {
			withheldNodes++
			ok := true
			for _, c := range d.custody[i] {
				_, done := d.colAt[i][c]
				if done == (c >= dasColumns-d.cfg.withhold) {
					ok = false
				}
			}
			if ok {
				exact++
			}
		}
	}
	qf := func(xs []float64, p float64) string {
		if len(xs) == 0 {
			return "-"
		}
		ys := append([]float64(nil), xs...)
		sort.Float64s(ys)
		return fmt.Sprintf("%.2f", ys[int(float64(len(ys)-1)*p)])
	}
	// qd is q for sorted short durations, to a tenth of a millisecond.
	qd := func(xs []time.Duration, p float64) string {
		if len(xs) == 0 {
			return "-"
		}
		return xs[int(float64(len(xs)-1)*p)].Round(100 * time.Microsecond).String()
	}
	cline := func(name string, c copies) string {
		return fmt.Sprintf("%s (%d): copies of own custody to completion median %s p99 %s, at the report median %s p99 %s, control median %s; upload in own custodies median %s max %s",
			name, len(c.rxAll), qf(c.toComp, 0.5), qf(c.toComp, 0.99), qf(c.rxAll, 0.5), qf(c.rxAll, 0.99), qf(c.ctrl, 0.5), qf(c.up, 0.5), qf(c.up, 1))
	}
	src := uploadStatsOf(nw.Pubsubs[0])
	// The custodians' own completion times (supernodes apart): the timing the gate reads by role.
	var custComp []time.Duration
	for i := 1; i < d.n; i++ {
		if !d.super[i] && len(d.custody[i]) > 0 && i < len(s.CompAt) && s.CompAt[i] > 0 {
			custComp = append(custComp, s.CompAt[i])
		}
	}
	slices.Sort(custComp)
	out := []string{
		fmt.Sprintf("%s: columns complete at every custodian %d of %d (%d with no custodian left out), last custodian per column median %s max %s; source upload %.2f blocks written (%.2f of it data), a block %.3f MB on the wire; %s; custodians' completion p50 %s p99 %s over %d",
			label, len(lastPerCol), dasColumns-unassigned, unassigned, q(lastPerCol, 0.5), q(lastPerCol, 1), float64(src.AllBytes)/block, float64(src.PushBytes+src.AnswerBytes)/block, block/1e6, cline("custodians", regular),
			q(custComp, 0.5), q(custComp, 0.99), len(custComp)),
		fmt.Sprintf("das checks: stub verifier %d accepted, %d rejected; %d messages on another column's topic; %d data messages received on topics outside the node's columns (of %d); %d columns short at some custodian",
			d.accepts.Load(), d.rejects.Load(), d.misroute.Load(), outside, received, short),
	}
	if d.verifiers != nil {
		// Verification per node other than the source (supernodes included): CPU time spent,
		// calls and cells per call, and each message's wait from the validator to the verdict.
		var busy []float64
		calls, cells, largest := 0, 0, 0
		var waits []time.Duration
		for i := 1; i < d.n; i++ {
			v := d.verifiers[i]
			v.mu.Lock()
			busy = append(busy, float64(v.busy)/float64(time.Millisecond))
			calls += v.calls
			cells += v.cells
			largest = max(largest, v.largest)
			waits = append(waits, v.waits...)
			v.mu.Unlock()
		}
		slices.Sort(waits)
		out = append(out, fmt.Sprintf("das verification: %v + %v a cell per call, %d workers, batch %d cells (0: one message a call), batching wait %v; CPU per node ms median %s p99 %s max %s; %d calls, %.2f cells a call, largest %d; wait to verdict p50 %s p99 %s max %s over %d messages",
			d.cfg.verifyFixed, d.cfg.verifyPerCell, d.cfg.verifyWorkers, d.cfg.verifyBatch, d.cfg.verifyWait, qf(busy, 0.5), qf(busy, 0.99), qf(busy, 1),
			calls, float64(cells)/float64(max(1, calls)), largest, qd(waits, 0.5), qd(waits, 0.99), qd(waits, 1), len(waits)))
	}
	// Losses by class: RPCs dropped at a full outbound queue and messages a full subscription could
	// not take, as the node's tracer counted them.
	var drops, undeliv [3]int
	for i := range d.n {
		k := 2
		switch {
		case i == 0:
			k = 0
		case d.super[i]:
			k = 1
		}
		dr, un := s.Tracers[i].Losses()
		drops[k] += dr
		undeliv[k] += un
	}
	var vqFull, vThrottled int64
	for _, tr := range d.tracers {
		q, th := tr.validationDrops()
		vqFull += q
		vThrottled += th
	}
	out = append(out, fmt.Sprintf("das losses: dropped RPCs source %d supernodes %d others %d; undeliverable source %d supernodes %d others %d; dropped before validation: queue full %d, throttled %d",
		drops[0], drops[1], drops[2], undeliv[0], undeliv[1], undeliv[2], vqFull, vThrottled))
	if len(d.superRows) > 0 {
		var parts []string
		for i := 1; i < d.n && len(parts) < 8; i++ {
			rc, ok := d.superRows[i]
			if !ok {
				continue
			}
			lo, sum := dasColumns, 0
			for _, x := range rc {
				lo, sum = min(lo, x), sum+x
			}
			parts = append(parts, fmt.Sprintf("node %d held %d cells, thinnest row %d", i, sum, lo))
		}
		out = append(out, "das supernode holdings at the report: "+strings.Join(parts, "; "))
	}
	if len(supers.rxAll) > 0 {
		out = append(out, "das "+cline("supernodes", supers))
	}
	if d.cfg.preseedFull+d.cfg.preseedMiss > 0 {
		// Completion per pre-seed class: a node holding every blob completes at the delay by
		// construction, so the driver's percentiles over all nodes mix three populations.
		var by [3][]time.Duration
		var short [3]int
		for i := 1; i < d.n; i++ {
			if d.super[i] {
				continue
			}
			if s.CompAt[i] > 0 {
				by[d.preseed[i]] = append(by[d.preseed[i]], s.CompAt[i])
			} else {
				short[d.preseed[i]]++
			}
		}
		for k := range by {
			slices.Sort(by[k])
		}
		// The share of each node's cells that came from a peer rather than its own mempool, per class.
		var share [3][]float64
		for i := 1; i < d.n; i++ {
			if d.super[i] {
				continue
			}
			l, g := d.fromLocal[i].Load(), d.fromGossip[i].Load()
			if l+g > 0 {
				share[d.preseed[i]] = append(share[d.preseed[i]], float64(g)/float64(l+g))
			}
		}
		out = append(out, fmt.Sprintf("das pre-seeding: %d cells submitted by pre-seeded nodes at +%v (before pubsub drops those already delivered); completion by class: every blob %d nodes p50 %s p99 %s (%d short), all but the last %d p50 %s p99 %s (%d short), none %d p50 %s p99 %s (%d short); cells first from a peer, median share by class: every blob %s, all but the last %s, none %s",
			d.preseedCells.Load(), d.cfg.preseedDelay,
			len(by[1]), q(by[1], 0.5), q(by[1], 0.99), short[1], len(by[2]), q(by[2], 0.5), q(by[2], 0.99), short[2], len(by[0]), q(by[0], 0.5), q(by[0], 0.99), short[0],
			qf(share[1], 0.5), qf(share[2], 0.5), qf(share[0], 0.5)))
	}
	out = append(out, memoryLine())
	if d.cfg.withhold > 0 {
		out = append(out, fmt.Sprintf("das withholding: the source published %d of %d columns; known answer without repair: %d nodes can complete, %d completed; %d of %d custodians short of exactly their withheld columns",
			dasColumns-d.cfg.withhold, dasColumns, d.predictedComplete(), s.Completed, exact, withheldNodes))
	}
	if d.cfg.superPct > 0 {
		out = append(out, fmt.Sprintf("das reconstruction: %d supernodes rebuilt %d rows, first scheduled at %v, last at %v, submitting %d cells",
			len(d.reconBy), d.reconRows.Load(), d.reconFirst.Round(time.Millisecond), d.reconLast.Round(time.Millisecond), d.reconCells.Load()))
	}
	if d.trace != nil {
		d.trace.mu.Lock()
		recs, recon := len(d.trace.recs), len(d.trace.recon)
		d.trace.mu.Unlock()
		if err := d.dumpTrace(s.Msg); err != nil {
			out = append(out, fmt.Sprintf("das trace: block %d not written: %v", s.Msg, err))
		} else {
			out = append(out, fmt.Sprintf("das trace: block %d, %d first copies and %d reconstructions written to %s.m%d.tsv.gz", s.Msg, recs, recon, d.cfg.trace, s.Msg))
		}
	}
	return out
}

// dasTracer counts, per node, the data messages received and those on a topic the node did not
// join: nothing may be pushed outside a node's interest (I3), which the topics make structural and
// this checks.
type dasTracer struct {
	trace.Noop        // the RawTracer events it doesn't read
	mu                sync.Mutex
	joined            map[string]bool
	mesh              map[string]map[peer.ID]int // per topic, the peers grafted (the dump's mesh records)
	outside, received int64
	// queueFull and throttled are the messages pubsub dropped before validation: its validation
	// queue full, or its concurrency limits reached (a priced check runs asynchronously).
	queueFull, throttled int64
}

func (d *dasTracer) RejectMessage(_ *pubsub.Message, reason string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	switch reason {
	case pubsub.RejectValidationQueueFull:
		d.queueFull++
	case pubsub.RejectValidationThrottled:
		d.throttled++
	}
}

func (d *dasTracer) validationDrops() (queueFull, throttled int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.queueFull, d.throttled
}

func (d *dasTracer) join(topic string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.joined == nil {
		d.joined = map[string]bool{}
	}
	d.joined[topic] = true
}

func (d *dasTracer) reset() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.outside, d.received, d.queueFull, d.throttled = 0, 0, 0, 0
}

func (d *dasTracer) counts() (outside, received int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.outside, d.received
}

func (d *dasTracer) RecvRPC(rpc *pubsub.RPC) {
	if rpc == nil || len(rpc.GetPublish()) == 0 {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, m := range rpc.GetPublish() {
		if !strings.HasPrefix(m.GetTopic(), workload.Topic()+"/col/") {
			continue
		}
		d.received++
		if !d.joined[m.GetTopic()] {
			d.outside++
		}
	}
}

// Graft and Prune keep the mesh per topic, read at a block's publish for the dump.
func (d *dasTracer) Graft(p peer.ID, topic string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.mesh == nil {
		d.mesh = map[string]map[peer.ID]int{}
	}
	if d.mesh[topic] == nil {
		d.mesh[topic] = map[peer.ID]int{}
	}
	d.mesh[topic][p]++
}

func (d *dasTracer) Prune(p peer.ID, topic string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.mesh != nil && d.mesh[topic] != nil {
		d.mesh[topic][p]--
	}
}

// meshOf is the topic's mesh peers as the tracer saw them.
func (d *dasTracer) meshOf(topic string) []peer.ID {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []peer.ID
	for p, k := range d.mesh[topic] {
		if k > 0 {
			out = append(out, p)
		}
	}
	return out
}

// dasRowSubnet is EIP-8371's get_row_subnet over a node id: bytes 8 to 16 of its hash, little
// endian, modulo the subnet count (the toy's row_subnet).
func dasRowSubnet(id consensus.NodeID, count int) int {
	h := sha256.Sum256(id[:])
	return int(binary.LittleEndian.Uint64(h[8:16]) % uint64(count)) // lint:ignore uintcast -- a subnet index.
}

// xcShape is the dump's shape record: the links shape() added, each with its pass and the
// latency model's one-way delay, and the floors.
func (d *dasState) xcShape(geo cellGeo) xcShapeRecord {
	rec := xcShapeRecord{Kind: "shape", Edges: make([]xcShapeEdge, len(d.shaped)), Floor: d.cfg.floor, SourceFloor: d.cfg.sourceFloor, RepairFloor: d.cfg.repairFloor}
	for i, e := range d.shaped {
		e.OWD = float64(geo.oneWay(e.A, e.B).Microseconds()) / 1000
		rec.Edges[i] = e
	}
	return rec
}

// xcDas is the dump's assignment record.
func (d *dasState) xcDas() xcDasRecord {
	rec := xcDasRecord{Kind: "das", Columns: dasColumns, Rows: d.cfg.rows, CellBytes: d.cfg.cellBytes, ProofBytes: dasProofBytes, Cgc: d.cfg.cgc,
		Custody: make([][]int, d.n), Supernodes: []int{}, Reconstructors: []int{}, RowSubnet: make([]*int, d.n), Samplers: []int{}, RowSubnets: d.cfg.rowSubnets}
	for i := range d.n {
		rec.Custody[i] = append([]int{}, d.custody[i]...)
		if len(d.custody[i]) == dasColumns {
			rec.Supernodes = append(rec.Supernodes, i)
		}
		if d.recon[i] {
			rec.Reconstructors = append(rec.Reconstructors, i)
		}
		if d.rowSubnet[i] >= 0 {
			s := d.rowSubnet[i]
			rec.RowSubnet[i] = &s
		}
	}
	if d.cfg.verifies() {
		rec.VerifyUS = &struct {
			Fixed   int64 `json:"fixed"`
			PerCell int64 `json:"per_cell"`
		}{d.cfg.verifyFixed.Microseconds(), d.cfg.verifyPerCell.Microseconds()}
	}
	return rec
}

// xcBlock is the dump's block record: node pub proposes block m, the source withholds the last
// columns, the pre-seeded nodes hold every blob or every blob but the last.
func (d *dasState) xcBlock(m, pub int) xcBlockRecord {
	rec := xcBlockRecord{Kind: "block", Msg: m, Proposer: pub, Withheld: []int{}}
	for c := dasColumns - d.cfg.withhold; c < dasColumns; c++ {
		rec.Withheld = append(rec.Withheld, c)
	}
	rec.Preseeded.Full, rec.Preseeded.Miss = []int{}, []int{}
	for i := range d.n {
		switch d.preseed[i] {
		case 1:
			rec.Preseeded.Full = append(rec.Preseeded.Full, i)
		case 2:
			rec.Preseeded.Miss = append(rec.Preseeded.Miss, i)
		}
	}
	return rec
}

// xcTopicMeshes is one mesh record per column topic at block m's publish: every node's mesh
// peers in it, empty for a node not in the topic.
func (d *dasState) xcTopicMeshes(m, pub int) []xcTopicMeshRecord {
	out := make([]xcTopicMeshRecord, 0, dasColumns)
	for c := range dasColumns {
		rec := xcTopicMeshRecord{Kind: "mesh", Msg: m, Topic: fmt.Sprintf("col/%d", c), Pub: pub, Mesh: make([][]int, d.n)}
		for i, tr := range d.tracers {
			ps := []int{}
			for _, p := range tr.meshOf(dasTopic(c)) {
				if j, ok := d.peerIdx[p]; ok {
					ps = append(ps, j)
				}
			}
			sort.Ints(ps)
			rec.Mesh[i] = ps
		}
		out = append(out, rec)
	}
	return out
}

// TestDasRowSubnetKnownAnswer pins the row-subnet draw to the toy's row_subnet (the spec's toy/scenario.py)
// on fixed ids: EIP-8371's get_row_subnet over dasNodeID at seed 7, computed with the toy's rule
// on 2026-11-01 (sha256 of the id, bytes 8 to 16 little endian, modulo the count).
func TestDasRowSubnetKnownAnswer(t *testing.T) {
	want32 := map[int]int{1: 7, 2: 22, 3: 25, 4: 22}
	want128 := map[int]int{1: 7, 2: 118, 3: 57, 4: 118}
	for i := 1; i <= 4; i++ {
		id := dasNodeID(7, i)
		require.Equal(t, want32[i], dasRowSubnet(id, 32), fmt.Sprintf("node %d, 32 subnets", i))
		require.Equal(t, want128[i], dasRowSubnet(id, 128), fmt.Sprintf("node %d, 128 subnets", i))
	}
}

// TestDasShapePasses checks the shape record against graphLine's counts, and the rows network's
// repair floor: every row member has the floor's custodian links, or all there are, for every
// column it does not custody. With row subnets and the repair floor but no reconstructors, the
// first two passes' links are the plain cell's exactly; reconstructors change the custodians and
// so the floors' draws.
func TestDasShapePasses(t *testing.T) {
	t.Setenv("SEGMENT_DEGREE", "70")
	t.Setenv("SEGMENT_SEED", "7")
	base := meshGraph(t, 500)
	plain := &dasConfig{rows: 32, cellBytes: 2048, cgc: 8, floor: 6, sourceFloor: 2}
	d0 := newDasState(t, plain, 500, 7)
	e0 := d0.shape(append([]edge(nil), base...))
	require.Equal(t, len(e0)-len(base), len(d0.shaped))
	require.Equal(t, d0.addedCustody+d0.addedSource, len(d0.shaped))
	// Row subnets and the repair floor alone: the floors' passes are the plain cell's, link for link.
	norecon := &dasConfig{rows: 32, cellBytes: 2048, cgc: 8, floor: 6, sourceFloor: 2, rowSubnets: 32, repairFloor: 1}
	dn := newDasState(t, norecon, 500, 7)
	dn.shape(append([]edge(nil), base...))
	require.Equal(t, d0.addedCustody, dn.addedCustody)
	require.Equal(t, d0.addedSource, dn.addedSource)
	for i := range d0.shaped {
		require.Equal(t, d0.shaped[i], dn.shaped[i], fmt.Sprintf("added link %d", i))
	}
	require.Equal(t, true, dn.addedSubnet > 0, "the subnet floor added links")
	require.Equal(t, true, dn.addedRepair > 0, "the repair floor added links without reconstructors")
	rows := &dasConfig{rows: 32, cellBytes: 2048, cgc: 8, floor: 6, sourceFloor: 2, rowSubnets: 32, reconPct: 10, repairFloor: 1}
	d1 := newDasState(t, rows, 500, 7)
	e1 := d1.shape(append([]edge(nil), base...))
	require.Equal(t, len(e1)-len(base), len(d1.shaped))
	require.Equal(t, d1.addedCustody+d1.addedSource+d1.addedSubnet+d1.addedRepair, len(d1.shaped))
	require.Equal(t, true, d1.addedRepair > 0, "the repair floor added links")
	recon := 0
	for i := range 500 {
		if d1.recon[i] {
			recon++
			require.Equal(t, 64, len(d1.custody[i]), fmt.Sprintf("reconstructor %d", i))
		}
		if i > 0 {
			require.Equal(t, true, d1.rowSubnet[i] >= 0 && d1.rowSubnet[i] < 32, fmt.Sprintf("node %d's subnet", i))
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
		members[d1.rowSubnet[v]]++
	}
	for v := 1; v < 500; v++ {
		fellows := 0
		for u := range conns[v] {
			if u != 0 && d1.rowSubnet[u] == d1.rowSubnet[v] {
				fellows++
			}
		}
		require.Equal(t, true, fellows >= min(6, members[d1.rowSubnet[v]]-1), fmt.Sprintf("node %d has %d fellow members of subnet %d (of %d)", v, fellows, d1.rowSubnet[v], members[d1.rowSubnet[v]]))
	}
	for v := 1; v < 500; v++ {
		for c := range dasColumns {
			if _, ok := slices.BinarySearch(d1.custody[v], c); ok || len(d1.custodians[c]) == 0 {
				continue
			}
			have := 0
			for _, u := range d1.custodians[c] {
				if u != v && conns[v][u] {
					have++
				}
			}
			require.Equal(t, true, have >= 1, fmt.Sprintf("node %d has no custodian link for column %d", v, c))
		}
	}
	t.Logf("%s", d1.graphLine())
}

// TestDasCustodyKnownAnswer pins the custody draw to the toy's custody_columns
// (the spec's toy/scenario.py) on fixed ids: the same function, das-core's get_custody_groups.
func TestDasCustodyKnownAnswer(t *testing.T) {
	// The toy's values: scenario.custody_columns over sha256("dasnode1" ‖ LE64(7) ‖ LE64(i)), dasNodeID at
	// seed 7, computed with the spec repository's toy model on 2026-10-21.
	want := map[int][]int{
		1: {45, 58, 65, 75, 90, 100, 115, 126},
		2: {8, 15, 18, 37, 79, 108, 115, 125},
		3: {6, 17, 66, 77, 106, 109, 121, 124},
		4: {2, 10, 54, 65, 79, 95, 99, 108},
	}
	for i, cols := range want {
		got := dasCustody(t, dasNodeID(7, i), 8)
		require.DeepEqual(t, cols, got, fmt.Sprintf("node %d", i))
	}
	all := dasCustody(t, dasNodeID(7, 1), 128)
	require.Equal(t, 128, len(all))
}

// TestDasCellsAndStubVerifier checks the block's layout and the stub verifier's verdicts.
func TestDasCellsAndStubVerifier(t *testing.T) {
	cell.ForceStructuredIDs = true
	defer func() { cell.ForceStructuredIDs = false }()
	cfg := &dasConfig{rows: 32, cellBytes: 2048}
	b1, b2 := dasBuild(t, cfg, 1), dasBuild(t, cfg, 2)
	require.Equal(t, dasColumns*32, len(b1.arm.known))
	roots := map[[32]byte]bool{}
	for _, b := range []*dasBlock{b1, b2} {
		for _, r := range b.roots {
			roots[r] = true
		}
	}
	require.Equal(t, 2*dasColumns, len(roots))
	id := workload.StructuredMsgID()
	topic := dasTopic(5)
	k, ok := workload.KeyOfID(id(&pubsubpb.Message{Data: b1.wire[5][7], Topic: &topic}))
	require.Equal(t, true, ok)
	require.Equal(t, uint32(7), k.Index)
	require.Equal(t, b1.roots[5], k.Group)
	require.Equal(t, true, dasVerify(b1.wire[5][7], 5, 32, 2048))
	require.Equal(t, false, dasVerify(b1.wire[5][7], 6, 32, 2048), "a cell on another column's topic")
	// A flipped data byte and a flipped proof byte, re-encoded.
	for _, at := range []int{workload.PrefixLen + 100, workload.PrefixLen + 2048 + 3} {
		decoded, err := clp2pinterface.DecodeSnappy(b1.wire[5][7], consensus.MaxPayloadSize)
		require.NoError(t, err)
		seg := append([]byte(nil), decoded[workload.SSZBytesFieldOffset:]...)
		seg[at] ^= 1
		var buf bytes.Buffer
		_, err = clp2pinterface.EncodeGossip(&buf, &consensus.ExecutionPayloadSegment{Segment: seg})
		require.NoError(t, err)
		require.Equal(t, false, dasVerify(buf.Bytes(), 5, 32, 2048), fmt.Sprintf("byte %d flipped", at))
	}
}

// TestDasSidecarsAndStubVerifier checks the whole arm's sidecars: one per column, of a sidecar's
// size, accepted on their own column, rejected on another column's topic and with a flipped cell
// byte.
func TestDasSidecarsAndStubVerifier(t *testing.T) {
	cfg := &dasConfig{rows: 32, cellBytes: 2048, sidecars: true}
	b := dasBuild(t, cfg, 2)
	require.Equal(t, dasColumns, len(b.sideArm.known))
	// Fulu's DataColumnSidecar of 32 blobs: 8 + 32 x 2048 + 2 x 32 x 48 + 208 + 4 x 32 + 3 offsets x 4
	// = 68 964 bytes of SSZ; snappy shrinks only the zero bytes of the small integers.
	require.Equal(t, true, len(b.side[5]) > 68900 && len(b.side[5]) < 69400, fmt.Sprintf("sidecar %d B", len(b.side[5])))
	require.Equal(t, true, dasVerifySidecar(b.side[5], 5, 32, 2048))
	require.Equal(t, false, dasVerifySidecar(b.side[5], 6, 32, 2048), "a sidecar on another column's topic")
	sc := &consensus.DataColumnSidecar{}
	require.NoError(t, clp2pinterface.DecodeGossip(b.side[5], sc))
	sc.Column[7][100] ^= 1
	var buf bytes.Buffer
	_, err := clp2pinterface.EncodeGossip(&buf, sc)
	require.NoError(t, err)
	require.Equal(t, false, dasVerifySidecar(buf.Bytes(), 5, 32, 2048), "a flipped cell byte")
	t.Logf("sidecar %d B on the wire, block %d B as sidecars and %d B as cells", len(b.side[5]), b.sideArm.total, b.arm.total)
}

// TestDasVerifierBatches checks the verification CPU's virtual time: 64 single cells at once on two
// workers cost 64 calls of fixed + per cell without a batch, the last verdict after 32 calls on each
// worker; with a batch of 32, the cells that wait share calls of at most 32 cells, fewer and sooner.
func TestDasVerifierBatches(t *testing.T) {
	for _, batch := range []int{0, 32} {
		synctest.Test(t, func(t *testing.T) {
			v := newDasVerifier(&dasConfig{verifyFixed: 2300 * time.Microsecond, verifyPerCell: 200 * time.Microsecond, verifyWorkers: 2, verifyBatch: batch})
			start := time.Now()
			var wg sync.WaitGroup
			for range 64 {
				wg.Go(func() { v.verify(1) })
			}
			wg.Wait()
			took := time.Since(start)
			require.Equal(t, 64, v.cells)
			require.Equal(t, 64, len(v.waits))
			if batch == 0 {
				require.Equal(t, 64, v.calls)
				require.Equal(t, 1, v.largest)
				require.Equal(t, 32*2500*time.Microsecond, took)
				return
			}
			require.Equal(t, true, v.calls >= 3 && v.calls <= 6, fmt.Sprintf("%d calls", v.calls))
			require.Equal(t, true, v.largest <= 32, fmt.Sprintf("largest call %d cells", v.largest))
			require.Equal(t, true, took < 20*time.Millisecond, fmt.Sprintf("took %v", took))
		})
	}
	// A full batch cuts the wait short: 64 cells at once on one worker with a 5 ms wait start their
	// call at once and get their verdict after 2.3 + 64 x 0.2 ms.
	synctest.Test(t, func(t *testing.T) {
		v := newDasVerifier(&dasConfig{verifyFixed: 2300 * time.Microsecond, verifyPerCell: 200 * time.Microsecond, verifyWorkers: 1, verifyBatch: 64, verifyWait: 5 * time.Millisecond})
		start := time.Now()
		var wg sync.WaitGroup
		for range 64 {
			wg.Go(func() { v.verify(1) })
		}
		wg.Wait()
		require.Equal(t, 1, v.calls)
		require.Equal(t, 2300*time.Microsecond+64*200*time.Microsecond, time.Since(start))
	})
	// Two full batches wake two waiting workers: 128 cells at once on two workers with a 5 ms wait
	// start both calls at once (a single wake-up token would wake one).
	synctest.Test(t, func(t *testing.T) {
		v := newDasVerifier(&dasConfig{verifyFixed: 2300 * time.Microsecond, verifyPerCell: 200 * time.Microsecond, verifyWorkers: 2, verifyBatch: 64, verifyWait: 5 * time.Millisecond})
		start := time.Now()
		var wg sync.WaitGroup
		for range 128 {
			wg.Go(func() { v.verify(1) })
		}
		wg.Wait()
		require.Equal(t, 2, v.calls)
		require.Equal(t, 2300*time.Microsecond+64*200*time.Microsecond, time.Since(start))
	})
	// The batching wait: ten cells a millisecond apart on one worker with a 5 ms wait go in two
	// calls (the first after 5 ms holds the six arrived by then), not ten.
	synctest.Test(t, func(t *testing.T) {
		v := newDasVerifier(&dasConfig{verifyFixed: 2300 * time.Microsecond, verifyPerCell: 200 * time.Microsecond, verifyWorkers: 1, verifyBatch: 64, verifyWait: 5 * time.Millisecond})
		var wg sync.WaitGroup
		for range 10 {
			wg.Go(func() { v.verify(1) })
			time.Sleep(time.Millisecond)
		}
		wg.Wait()
		require.Equal(t, 10, v.cells)
		require.Equal(t, true, v.calls == 2, fmt.Sprintf("%d calls", v.calls))
	})
	// The adaptive wait: a cell at an idle verifier starts at once (2.5 ms, not 7.5); ten cells a
	// millisecond apart on two workers batch behind the call that runs, in fewer calls than cells.
	for _, ten := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			v := newDasVerifier(&dasConfig{verifyFixed: 2300 * time.Microsecond, verifyPerCell: 200 * time.Microsecond, verifyWorkers: 2, verifyBatch: 64,
				verifyWait: 5 * time.Millisecond, verifyAdapt: true})
			if !ten {
				start := time.Now()
				v.verify(1)
				require.Equal(t, 2500*time.Microsecond, time.Since(start))
				return
			}
			var wg sync.WaitGroup
			for range 10 {
				wg.Go(func() { v.verify(1) })
				time.Sleep(time.Millisecond)
			}
			wg.Wait()
			require.Equal(t, 10, v.cells)
			require.Equal(t, 2500*time.Microsecond, v.waits[0])
			require.Equal(t, true, v.calls >= 3 && v.calls <= 6, fmt.Sprintf("%d calls", v.calls))
		})
	}
}

// TestDasTracerOutsideCustody is the I3 counter's positive control: a cell on a topic the node did
// not join is counted, one on a joined topic is not.
func TestDasTracerOutsideCustody(t *testing.T) {
	tr := &dasTracer{}
	tr.join(dasTopic(3))
	in, out := dasTopic(3), dasTopic(4)
	tr.RecvRPC(&pubsub.RPC{RPC: pubsubpb.RPC{Publish: []*pubsubpb.Message{{Topic: &in}, {Topic: &out}, {Topic: &out}}}})
	o, r := tr.counts()
	require.Equal(t, int64(2), o)
	require.Equal(t, int64(3), r)
}

// TestDasGraphFloor checks the custodian-link floor on a 500-node draw at degree 70: every node has
// cfg.floor custodian links for each of its columns, or every other custodian, and the source
// cfg.sourceFloor for every column.
func TestDasGraphFloor(t *testing.T) {
	cfg := &dasConfig{rows: 32, cellBytes: 2048, cgc: 8, floor: 6, sourceFloor: 2}
	const n = 500
	d := newDasState(t, cfg, n, 7)
	base, err := randomRegular(n, 70, 7)
	require.NoError(t, err)
	edges := d.shape(base)
	adj := make([]map[int]bool, n)
	for i := range adj {
		adj[i] = map[int]bool{}
	}
	for _, e := range edges {
		adj[e.A][e.B], adj[e.B][e.A] = true, true
	}
	for v := 1; v < n; v++ {
		for _, c := range d.custody[v] {
			k := 0
			for u := range adj[v] {
				if u != 0 && slices.Contains(d.custody[u], c) {
					k++
				}
			}
			require.Equal(t, true, k >= min(cfg.floor, len(d.custodians[c])-1), fmt.Sprintf("node %d column %d: %d custodian links", v, c, k))
		}
	}
	for c := range dasColumns {
		require.Equal(t, true, d.sourceLinks[c] >= min(cfg.sourceFloor, len(d.custodians[c])), fmt.Sprintf("source column %d", c))
	}
	t.Logf("%s", d.graphLine())
}
