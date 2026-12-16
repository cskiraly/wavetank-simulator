// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

// The column proxy: a block of
// SEGMENT_DAS_ROWS blobs (32) carried as 128 column groups of one cell per blob, each column on a
// topic of its own, and each node subscribed to the columns of its custody, drawn by das-core's
// get_custody_groups (Prysm's peerdas.CustodyGroups) over a node id of the cell's own. Tier 4 runs
// unchanged on every column: to the fork a column is one structured-id group of 32 frames, its root
// the column's, its index the row. SEGMENT_DAS=columns turns it on (in Prysm on the phase arm too).
//
// On Wavetank the phase arm's cells are refused (DasFromEnv): tier 4 and old SEACAST's path stay in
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
	"compress/gzip"
	"context"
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
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/consensus"
	"github.com/cskiraly/wavetank-simulator/internal/diag"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
)

const (
	DasLabel        = "das proxy (column proxy on tier 4, not PeerDAS, not v2)"
	DasSidecarLabel = "das peerdas (column sidecars on stock gossipsub, Fulu's gossip; no req/resp, stub KZG)"
)

// DasConfig is what the environment says about the column proxy; nil when SEGMENT_DAS is unset.
type DasConfig struct {
	// Fields by type (Bazel's maligned check): the counts, then the durations, then the strings
	// and the flags.
	Rows, CellBytes, Cgc     int
	Floor, SourceFloor       int
	PreseedFull, PreseedMiss int
	Withhold, SuperPct       int
	// The verification cost's workers and batch (SEGMENT_DAS_VERIFY_WORKERS, _BATCH), as the header
	// says.
	VerifyWorkers, VerifyBatch int
	// The rows network's knobs: row subnets, reconstructors percent, repair floor (the dump's).
	RowSubnets, ReconPct, RepairFloor int
	PreseedDelay                      time.Duration
	ReconDelay, ReconJitter           time.Duration
	// The verification cost (SEGMENT_DAS_VERIFY_US), zero when free, and the batch's wait.
	VerifyFixed, VerifyPerCell time.Duration
	VerifyWait                 time.Duration
	// Trace is SEGMENT_DAS_TRACE's file prefix, empty for none.
	Trace string
	// Sidecars is the whole arm: each column one DataColumnSidecar instead of one message per cell.
	Sidecars bool
	// VerifyAdapt is SEGMENT_DAS_VERIFY_ADAPT: the batch's wait only while another call runs.
	VerifyAdapt bool
	// ReconByColumn is SEGMENT_DAS_RECON_ORDER=column: rebuilt cells published column-major.
	ReconByColumn bool
}

// Verifies says whether verification is priced.
func (c *DasConfig) Verifies() bool { return c.VerifyFixed+c.VerifyPerCell > 0 }

// MsgCells is a message's cells: a column's rows for a sidecar, one otherwise.
func (c *DasConfig) MsgCells() int {
	if c.Sidecars {
		return c.Rows
	}
	return 1
}

func DasFromEnv(t TB, arms []string) *DasConfig {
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
		if StructuredIDs() {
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
	c := &DasConfig{
		Rows:         atoi("SEGMENT_DAS_ROWS", 32, 1),
		CellBytes:    atoi("SEGMENT_DAS_CELL_BYTES", 2048, 1),
		Cgc:          atoi("SEGMENT_DAS_CGC", 8, 1),
		Floor:        atoi("SEGMENT_DAS_FLOOR", 6, 0),
		SourceFloor:  atoi("SEGMENT_DAS_SOURCE_FLOOR", 2, 0),
		Withhold:     atoi("SEGMENT_DAS_WITHHOLD", 0, 0),
		SuperPct:     atoi("SEGMENT_DAS_SUPERNODES", 0, 0),
		PreseedDelay: time.Duration(atoi("SEGMENT_DAS_PRESEED_MS", 100, 0)) * time.Millisecond,
		ReconDelay:   time.Duration(atoi("SEGMENT_DAS_RECON_MS", 1000, 0)) * time.Millisecond,
		ReconJitter:  time.Duration(atoi("SEGMENT_DAS_RECON_JITTER_MS", 200, 0)) * time.Millisecond,
	}
	c.Sidecars = sidecars
	c.Trace = scenario.Getenv("SEGMENT_DAS_TRACE")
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
	c.RowSubnets = atoi("SEGMENT_DAS_ROW_SUBNETS", 0, 0)
	c.ReconPct = atoi("SEGMENT_DAS_RECONSTRUCTORS", 0, 0)
	c.RepairFloor = atoi("SEGMENT_DAS_REPAIR_FLOOR", 0, 0)
	switch v := scenario.Getenv("SEGMENT_DAS_ROWS_MODE"); v {
	case "", "live":
	case "floors":
		if c.RowSubnets == 0 {
			t.Fatal("SEGMENT_DAS_ROWS_MODE=floors needs SEGMENT_DAS_ROW_SUBNETS")
		}
	default:
		t.Fatalf("bad SEGMENT_DAS_ROWS_MODE %q (want live or floors)", v)
	}
	if (c.RowSubnets > 0 || c.ReconPct > 0 || c.RepairFloor > 0) && scenario.Getenv("SEGMENT_XC_DUMP_ONLY") == "" {
		t.Fatal("SEGMENT_DAS_ROW_SUBNETS, SEGMENT_DAS_RECONSTRUCTORS and SEGMENT_DAS_REPAIR_FLOOR resolve the rows network for the dump (SEGMENT_XC_DUMP_ONLY=1)")
	}
	if (c.ReconPct > 0 || c.RepairFloor > 0) && c.RowSubnets == 0 {
		t.Fatal("SEGMENT_DAS_RECONSTRUCTORS and SEGMENT_DAS_REPAIR_FLOOR need SEGMENT_DAS_ROW_SUBNETS")
	}
	switch v := scenario.Getenv("SEGMENT_DAS_RECON_ORDER"); v {
	case "", "row":
	case "column":
		c.ReconByColumn = true
	default:
		t.Fatalf("bad SEGMENT_DAS_RECON_ORDER %q (want row or column)", v)
	}
	if v := scenario.Getenv("SEGMENT_DAS_VERIFY_US"); v != "" {
		var f, p int
		if n, err := fmt.Sscanf(v, "%d,%d", &f, &p); err != nil || n != 2 || f < 0 || p < 0 {
			t.Fatalf("bad SEGMENT_DAS_VERIFY_US %q (want fixed,per-cell in microseconds)", v)
		}
		c.VerifyFixed, c.VerifyPerCell = time.Duration(f)*time.Microsecond, time.Duration(p)*time.Microsecond
		if gossipsub.ProcCost() > 0 {
			t.Fatal("SEGMENT_DAS_VERIFY_US and SEGMENT_PROC_US would both price the check")
		}
	}
	c.VerifyWorkers = atoi("SEGMENT_DAS_VERIFY_WORKERS", 4, 1)
	c.VerifyBatch = atoi("SEGMENT_DAS_VERIFY_BATCH", 0, 0)
	c.VerifyWait = time.Duration(atoi("SEGMENT_DAS_VERIFY_WAIT_US", 0, 0)) * time.Microsecond
	if c.VerifyWait > 0 && c.VerifyBatch == 0 {
		t.Fatal("SEGMENT_DAS_VERIFY_WAIT_US waits to fill a batch: set SEGMENT_DAS_VERIFY_BATCH")
	}
	c.VerifyAdapt = scenario.Getenv("SEGMENT_DAS_VERIFY_ADAPT") == "1"
	if c.VerifyAdapt && c.VerifyWait == 0 {
		t.Fatal("SEGMENT_DAS_VERIFY_ADAPT adapts the batching wait: set SEGMENT_DAS_VERIFY_WAIT_US")
	}
	if c.Cgc > workload.DasColumns || c.Withhold > workload.DasColumns || c.SuperPct > 100 {
		t.Fatalf("bad column proxy: cgc %d, withhold %d, supernodes %d %% (columns %d)", c.Cgc, c.Withhold, c.SuperPct, workload.DasColumns)
	}
	// Every per-block goroutine must be done before the next block resets the counters: the
	// pre-seed and the reconstruction start within the deadline, which the multi-message plan
	// already holds below the gap between blocks.
	if dl := FailureDeadline(t); c.PreseedDelay >= dl || c.ReconDelay+c.ReconJitter >= dl {
		t.Fatalf("SEGMENT_DAS_PRESEED_MS %v and SEGMENT_DAS_RECON_MS + _JITTER_MS %v must be below the deadline %v", c.PreseedDelay, c.ReconDelay+c.ReconJitter, dl)
	}
	if v := scenario.Getenv("SEGMENT_DAS_PRESEED"); v != "" {
		if n, err := fmt.Sscanf(v, "%d,%d", &c.PreseedFull, &c.PreseedMiss); err != nil || n != 2 ||
			c.PreseedFull < 0 || c.PreseedMiss < 0 || c.PreseedFull+c.PreseedMiss > 100 {
			t.Fatalf("bad SEGMENT_DAS_PRESEED %q (want full,miss1 in percent, summing to at most 100)", v)
		}
	}
	if n := consensus.NumberOfCustodyGroups; n != workload.DasColumns {
		t.Fatalf("the column proxy assumes %d custody groups, one column each; the config has %d", workload.DasColumns, n)
	}
	return c
}

// DasCustody is das-core's get_custody_groups and compute_columns_for_custody_group for one id:
// the node's custody columns, sorted.
func DasCustody(t TB, id consensus.NodeID, cgc int) []int {
	t.Helper()
	cols, err := workload.DasCustodyOf(id, cgc)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	return cols
}

// DasBlock is one block's cells (workload.DasBytes) and the arms that carry them.
type DasBlock struct {
	workload.DasBytes
	Index int     // the block's number in the cell (the path's slot, seacast_window.go)
	Arm   WireArm // every cell, index column*rows+row; need is a column's row count
	// The whole arm's: every sidecar, index the column.
	SideArm WireArm
}

// MsgArm is the arm a variant carries: the sidecars on the whole arm, the cells otherwise.
func (b *DasBlock) MsgArm(cfg *DasConfig) WireArm {
	if cfg.Sidecars {
		return b.SideArm
	}
	return b.Arm
}

// DasBuild makes block m's cells (workload.DasEncode) and the arms that carry them: every cell, and on the
// whole arm every sidecar.
func DasBuild(t TB, cfg *DasConfig, m int) *DasBlock {
	t.Helper()
	enc, err := workload.DasEncode(cfg.Rows, cfg.CellBytes, cfg.Sidecars, m)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	b := &DasBlock{DasBytes: *enc, Index: m}
	b.Arm = WireArm{Name: fmt.Sprintf("das/%dx%d", workload.DasColumns, cfg.Rows), Known: make(map[trace.Digest]int, workload.DasColumns*cfg.Rows), Need: cfg.Rows}
	if cfg.Sidecars {
		b.SideArm = WireArm{Name: fmt.Sprintf("das/%d sidecars of %d", workload.DasColumns, cfg.Rows), Known: make(map[trace.Digest]int, workload.DasColumns), Need: 1}
	}
	for c := range workload.DasColumns {
		for r, w := range b.Wire[c] {
			b.Arm.Msgs = append(b.Arm.Msgs, w)
			b.Arm.Known[trace.DigestOf(w)] = c*cfg.Rows + r
			b.Arm.Total += len(w)
			b.Arm.Max = max(b.Arm.Max, len(w))
		}
		if cfg.Sidecars {
			w := b.Side[c]
			b.SideArm.Msgs = append(b.SideArm.Msgs, w)
			b.SideArm.Known[trace.DigestOf(w)] = c
			b.SideArm.Total += len(w)
			b.SideArm.Max = max(b.SideArm.Max, len(w))
		}
	}
	return b
}

// dasVerifier is a node's verification CPU under SEGMENT_DAS_VERIFY_US: at most the configured
// workers verify at once, a call costing fixed + per cell × its cells of virtual time. With a batch
// a free worker takes every waiting message whose cells fit (at least one) into one call, as a node
// receiving single cells would; without, each message is its own call, as Prysm checks each gossip
// sidecar. Per block it keeps the CPU time, the calls, the cells and each message's wait from its
// arrival at the validator to the verdict.
type dasVerifier struct {
	cfg    *DasConfig
	mu     sync.Mutex
	queue  []*dasVerifyReq
	queued int // the cells in queue
	// full is closed, and replaced, when a full batch has queued: every worker waiting out the
	// batching wait captured it under mu, so all of them wake.
	full   chan struct{}
	active int
	// inCall is the calls running; under SEGMENT_DAS_VERIFY_ADAPT a call's end also closes full.
	inCall int
	Busy   time.Duration
	Calls  int
	Cells  int
	// Largest is the most cells one call took.
	Largest int
	Waits   []time.Duration
}

// NewDasVerifier is a verifier for cfg. Its wake-up channel is made at the first message, inside the
// cell's synctest bubble: a worker waiting on a channel made outside it would not be durably
// blocked, and virtual time would stop.
func NewDasVerifier(cfg *DasConfig) *dasVerifier {
	return &dasVerifier{cfg: cfg}
}

type dasVerifyReq struct {
	cells int
	at    time.Time
	done  chan struct{}
}

// Verify blocks for the message's verification.
func (v *dasVerifier) Verify(cells int) {
	r := &dasVerifyReq{cells: cells, at: time.Now(), done: make(chan struct{})}
	v.mu.Lock()
	if v.full == nil {
		v.full = make(chan struct{})
	}
	v.queue = append(v.queue, r)
	v.queued += cells
	if v.cfg.VerifyWait > 0 && v.queued >= v.cfg.VerifyBatch {
		close(v.full)
		v.full = make(chan struct{})
	}
	if v.active < v.cfg.VerifyWorkers {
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
		if w := v.cfg.VerifyWait; w > 0 && (!v.cfg.VerifyAdapt || v.inCall > 0) {
			if age := time.Since(v.queue[0].at); age < w && v.queued < v.cfg.VerifyBatch {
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
		for v.cfg.VerifyBatch > 0 && n < len(v.queue) && cells+v.queue[n].cells <= v.cfg.VerifyBatch {
			cells += v.queue[n].cells
			n++
		}
		take := append([]*dasVerifyReq(nil), v.queue[:n]...)
		v.queue = v.queue[n:]
		v.queued -= cells
		cost := v.cfg.VerifyFixed + time.Duration(cells)*v.cfg.VerifyPerCell
		v.Busy += cost
		v.Calls++
		v.Cells += cells
		v.Largest = max(v.Largest, cells)
		v.inCall++
		v.mu.Unlock()
		time.Sleep(cost)
		now := time.Now()
		v.mu.Lock()
		for _, r := range take {
			v.Waits = append(v.Waits, now.Sub(r.at))
		}
		v.inCall--
		if v.cfg.VerifyAdapt && v.inCall == 0 {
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

func (v *dasVerifier) Reset() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.Busy, v.Calls, v.Cells, v.Largest, v.Waits = 0, 0, 0, 0, nil
}

// DasState is the column proxy's live state for a cell.
type DasState struct {
	Cfg  *DasConfig
	N    int
	seed uint64
	// Custody per node, sorted; node 0 and the supernodes hold every column.
	Custody    [][]int
	Custodians [][]int // per column, node 0 excluded
	Super      []bool
	// Preseed per node: 0 none, 1 every blob, 2 every blob but the block's last.
	Preseed []int8
	// the graph: links the floor added for custody, for the source and for the repair floor, each
	// added link with its pass (the dump's shape record), and each node-column's custodian links
	// after it (node 0 excluded).
	AddedCustody, AddedSource, AddedSubnet, AddedRepair int
	Shaped                                              []XcShapeEdge
	LinksPerNodeCol                                     []int
	// The rows network (dump only): each node's row subnet, -1 for none; the row reconstructors.
	RowSubnet []int
	Recon     []bool
	// SourceLinks is, per column, the source's links to its custodians: its topic peers there.
	SourceLinks []int
	// per node, column -> topic and subscription.
	topics  []map[int]*pubsub.Topic
	subs    []map[int]*pubsub.Subscription
	Tracers []*DasTracer
	// Verifiers per node when verification is priced, nil when it is free.
	Verifiers []*dasVerifier
	block     *DasBlock
	wg        *sync.WaitGroup
	// per message
	mu                       sync.Mutex
	ColAt                    []map[int]time.Duration // per node, column -> completion after publish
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
	// Trace is SEGMENT_DAS_TRACE's record, nil without it; peerIdx maps a host to its node index.
	Trace   *dasTrace
	PeerIdx map[peer.ID]int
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
	Recon []DasTraceRecon
}

type dasTraceRec struct {
	node, from  int32
	col, row    int16 // row -1: a sidecar, every row
	at, verdict time.Duration
}

type DasTraceRecon struct {
	Node        int
	At          time.Duration
	Rows, Cells int
}

func (tr *dasTrace) Add(node, from, col, row int, at, verdict time.Time) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.recs = append(tr.recs, dasTraceRec{node: int32(node), from: int32(from), col: int16(col), row: int16(row), // lint:ignore uintcast -- node indices and a column and row below 2^15.
		at: at.Sub(tr.start), verdict: verdict.Sub(tr.start)})
}

// DumpTrace writes the block's trace, gzip'd, one record a line, times in µs after the publish:
//
//	n node super preseed custody   (custody comma-separated)
//	u node col row from at verdict (row -1: a sidecar)
//	r node at rows cells           (a supernode's reconstruction)
//	c node col at                  (the node completed the column)
func (d *DasState) DumpTrace(msg int) error {
	tr := d.Trace
	tr.mu.Lock()
	defer tr.mu.Unlock()
	f, err := os.Create(fmt.Sprintf("%s.m%d.tsv.gz", d.Cfg.Trace, msg))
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
		d.seed, msg, d.N, d.Cfg.Sidecars, d.Cfg.Rows, d.Cfg.Withhold, d.Cfg.VerifyFixed, d.Cfg.VerifyPerCell, d.Cfg.VerifyBatch, d.Cfg.VerifyWait)
	for i := range d.N {
		cs := make([]string, len(d.Custody[i]))
		for k, c := range d.Custody[i] {
			cs[k] = strconv.Itoa(c)
		}
		sup := 0
		if d.Super[i] {
			sup = 1
		}
		write("n %d %d %d %s\n", i, sup, d.Preseed[i], strings.Join(cs, ","))
	}
	for _, r := range tr.recs {
		write("u %d %d %d %d %d %d\n", r.node, r.col, r.row, r.from, us(r.at), us(r.verdict))
	}
	for _, r := range tr.Recon {
		write("r %d %d %d %d\n", r.Node, us(r.At), r.Rows, r.Cells)
	}
	for i, m := range d.ColAt {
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

// NewDasState draws custody, supernodes and pre-seeding for an n-node cell at seed.
func NewDasState(t TB, cfg *DasConfig, n int, seed uint64) *DasState {
	t.Helper()
	startMemoryWatch()
	d := &DasState{Cfg: cfg, N: n, seed: seed, Custody: make([][]int, n), Super: make([]bool, n), Preseed: make([]int8, n),
		fromLocal: make([]atomic.Int64, n), fromGossip: make([]atomic.Int64, n)}
	all := make([]int, workload.DasColumns)
	for c := range all {
		all[c] = c
	}
	nSuper := 0
	if cfg.SuperPct > 0 {
		// MeshLinkCounts' formula, so that with SEGMENT_DATACENTER_PCT at the same share the
		// supernodes are exactly the datacenter block.
		nSuper = max(1, cfg.SuperPct*(n-1)/100)
	}
	for i := range n {
		if i == 0 || i <= nSuper {
			d.Custody[i] = all
			d.Super[i] = i > 0
			continue
		}
		d.Custody[i] = DasCustody(t, workload.DasNodeID(seed, i), cfg.Cgc)
	}
	// The rows network (dump only): a row subnet per node but the source, and the reconstructors,
	// a seeded rank of the nodes that are neither the source nor supernodes, on a domain of its
	// own, each custodying 64 columns (EIP-8371's reconstructors; the toy's --reconstructors).
	d.RowSubnet = make([]int, n)
	d.Recon = make([]bool, n)
	for i := range n {
		d.RowSubnet[i] = -1
		if i > 0 && cfg.RowSubnets > 0 {
			d.RowSubnet[i] = workload.DasRowSubnet(workload.DasNodeID(seed, i), cfg.RowSubnets)
		}
	}
	if cfg.ReconPct > 0 {
		var pool []int
		for i := nSuper + 1; i < n; i++ {
			pool = append(pool, i)
		}
		s := network.GeoMix(seed ^ 0x5EC0_4EC0_4EC0_4EC0)
		sort.Slice(pool, func(a, b int) bool { return network.GeoMix(s^uint64(pool[a])) > network.GeoMix(s^uint64(pool[b])) }) // lint:ignore uintcast -- node indices.
		k := max(1, (cfg.ReconPct*(n-1)+50)/100)
		for _, i := range pool[:min(k, len(pool))] {
			d.Recon[i] = true
			d.Custody[i] = DasCustody(t, workload.DasNodeID(seed, i), 64)
		}
	}
	d.Custodians = make([][]int, workload.DasColumns)
	for i := 1; i < n; i++ {
		for _, c := range d.Custody[i] {
			d.Custodians[c] = append(d.Custodians[c], i)
		}
	}
	if cfg.Trace != "" {
		d.Trace = &dasTrace{}
	}
	if cfg.Verifies() {
		d.Verifiers = make([]*dasVerifier, n)
		for i := range d.Verifiers {
			d.Verifiers[i] = NewDasVerifier(cfg)
		}
	}
	// Pre-seeding by a seeded rank of the other nodes, on a domain of its own.
	if cfg.PreseedFull+cfg.PreseedMiss > 0 {
		order := make([]int, 0, n-1)
		for i := 1; i < n; i++ {
			order = append(order, i)
		}
		s := network.GeoMix(seed ^ 0xDA5DA5DA5DA5DA5D)
		sort.Slice(order, func(a, b int) bool { return network.GeoMix(s^uint64(order[a])) > network.GeoMix(s^uint64(order[b])) }) // lint:ignore uintcast -- node indices.
		full := (cfg.PreseedFull*(n-1) + 50) / 100
		miss := (cfg.PreseedMiss*(n-1) + 50) / 100
		for k, i := range order {
			switch {
			case k < full:
				d.Preseed[i] = 1
			case k < full+miss:
				d.Preseed[i] = 2
			}
		}
	}
	return d
}

// Shape adds the links subnet peer search would: in a seeded order each node other than the
// source adds custodian links for each of its columns until it has cfg.Floor of them or all there
// are, then the source until it has cfg.SourceFloor for every column (the toy's custody_topology).
func (d *DasState) Shape(edges []network.Edge) []network.Edge {
	conns := make([]map[int]bool, d.N)
	for i := range conns {
		conns[i] = map[int]bool{}
	}
	for _, e := range edges {
		conns[e.A][e.B], conns[e.B][e.A] = true, true
	}
	isCust := func(u, c int) bool { _, ok := slices.BinarySearch(d.Custody[u], c); return ok }
	rng := rand.New(rand.NewPCG(d.seed, 0xDA5F100D))
	link := func(a, b int, pass string) {
		conns[a][b], conns[b][a] = true, true
		edges = append(edges, network.NewEdge(a, b))
		d.Shaped = append(d.Shaped, XcShapeEdge{A: min(a, b), B: max(a, b), Pass: pass})
	}
	order := rng.Perm(d.N - 1)
	for _, o := range order {
		v := o + 1
		for _, c := range d.Custody[v] {
			have := 0
			var pool []int
			for _, u := range d.Custodians[c] {
				switch {
				case u == v:
				case conns[v][u]:
					have++
				default:
					pool = append(pool, u)
				}
			}
			need := min(d.Cfg.Floor, len(d.Custodians[c])-1) - have
			rng.Shuffle(len(pool), func(a, b int) { pool[a], pool[b] = pool[b], pool[a] })
			for k := 0; k < need && k < len(pool); k++ {
				link(v, pool[k], "custody_floor")
				d.AddedCustody++
			}
		}
	}
	for c := range workload.DasColumns {
		have := 0
		var pool []int
		for _, u := range d.Custodians[c] {
			if conns[0][u] {
				have++
			} else {
				pool = append(pool, u)
			}
		}
		need := min(d.Cfg.SourceFloor, len(d.Custodians[c])) - have
		rng.Shuffle(len(pool), func(a, b int) { pool[a], pool[b] = pool[b], pool[a] })
		for k := 0; k < need && k < len(pool); k++ {
			link(0, pool[k], "source_fanout")
			d.AddedSource++
		}
	}
	// The subnet floor (dump only, the toy's family_topology over the row subnets, as peer search
	// for subnet coverage does): each row member, in a seeded order, adds fellow members of its
	// subnet until it has cfg.Floor of them, or all there are; the source is in no subnet. Drawn
	// from a generator of its own, after the custody floor and the source's fanout, so that with
	// reconstructors at 0 those two passes draw what a cell without rows draws.
	if d.Cfg.RowSubnets > 0 {
		members := make([][]int, d.Cfg.RowSubnets)
		for v := 1; v < d.N; v++ {
			if s := d.RowSubnet[v]; s >= 0 {
				members[s] = append(members[s], v)
			}
		}
		srng := rand.New(rand.NewPCG(d.seed, 0xDA5_5B4E7))
		order := srng.Perm(d.N - 1)
		for _, o := range order {
			v := o + 1
			s := d.RowSubnet[v]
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
			need := min(d.Cfg.Floor, len(members[s])-1) - have
			srng.Shuffle(len(pool), func(a, b int) { pool[a], pool[b] = pool[b], pool[a] })
			for k := 0; k < need && k < len(pool); k++ {
				link(v, pool[k], "subnet_floor")
				d.AddedSubnet++
			}
		}
	}
	// The repair floor (dump only, the toy's custody_topology rule): each row member, in index
	// order, adds custodian links for every column it does not custody until it has the floor of
	// them, or all there are; drawn from a generator of its own after the other passes.
	if d.Cfg.RepairFloor > 0 {
		rrng := rand.New(rand.NewPCG(d.seed, 0xDA54EFA12))
		for v := 1; v < d.N; v++ {
			if d.RowSubnet[v] < 0 {
				continue
			}
			for c := range workload.DasColumns {
				if isCust(v, c) {
					continue
				}
				have := 0
				var pool []int
				for _, u := range d.Custodians[c] {
					switch {
					case u == v:
					case conns[v][u]:
						have++
					default:
						pool = append(pool, u)
					}
				}
				need := min(d.Cfg.RepairFloor, len(d.Custodians[c])) - have
				rrng.Shuffle(len(pool), func(a, b int) { pool[a], pool[b] = pool[b], pool[a] })
				for k := 0; k < need && k < len(pool); k++ {
					link(v, pool[k], "repair_floor")
					d.AddedRepair++
				}
			}
		}
	}
	for v := 1; v < d.N; v++ {
		for _, c := range d.Custody[v] {
			k := 0
			for u := range conns[v] {
				if u != 0 && isCust(u, c) {
					k++
				}
			}
			d.LinksPerNodeCol = append(d.LinksPerNodeCol, k)
		}
	}
	d.SourceLinks = make([]int, workload.DasColumns)
	for u := range conns[0] {
		for _, c := range d.Custody[u] {
			d.SourceLinks[c]++
		}
	}
	return edges
}

// Join joins and subscribes every node to its columns' topics, with the stub verifier on each, and
// waits for the meshes as the custody wait does: a loose floor, what formed is reported.
func (d *DasState) Join(t TB, nw *network.Network) {
	t.Helper()
	d.topics = make([]map[int]*pubsub.Topic, d.N)
	d.subs = make([]map[int]*pubsub.Subscription, d.N)
	d.PeerIdx = make(map[peer.ID]int, d.N)
	for i, h := range nw.Hosts {
		d.PeerIdx[h.ID()] = i
	}
	for i, ps := range nw.Pubsubs {
		d.topics[i], d.subs[i] = map[int]*pubsub.Topic{}, map[int]*pubsub.Subscription{}
		self := nw.Hosts[i].ID()
		for c := range workload.DasColumns {
			// A node verifies its custody's columns.
			if !slices.Contains(d.Custody[i], c) {
				continue
			}
			ts := workload.DasTopic(c)
			col := c
			opts := []pubsub.ValidatorOpt{}
			if gossipsub.ProcCost() == 0 && !d.Cfg.Verifies() {
				opts = append(opts, pubsub.WithValidatorInline(true))
			}
			// The source built every cell and receives none it needs; it verifies nothing, which is
			// also what lets the control cell (SEGMENT_DAS_CONTROL) leave it.
			if i > 0 {
				if err := ps.RegisterTopicValidator(ts, func(_ context.Context, _ peer.ID, m *pubsub.Message) pubsub.ValidationResult {
					var entry time.Time
					if d.Trace != nil {
						entry = time.Now()
					}
					if dc := gossipsub.ProcCost(); dc > 0 {
						time.Sleep(dc)
					}
					// A node's own publication (its mempool's or its reconstruction's cells) is
					// built, not received: no proof to check.
					if d.Verifiers != nil && m.ReceivedFrom != self {
						d.Verifiers[i].Verify(d.Cfg.MsgCells())
					}
					ok := false
					if d.Cfg.Sidecars {
						ok = workload.DasVerifySidecar(m.Data, col, d.Cfg.Rows, d.Cfg.CellBytes)
					} else {
						ok = workload.DasVerify(m.Data, col, d.Cfg.Rows, d.Cfg.CellBytes)
					}
					if !ok {
						d.rejects.Add(1)
						return pubsub.ValidationReject
					}
					d.accepts.Add(1)
					if d.Trace != nil {
						row := -1
						if !d.Cfg.Sidecars {
							k, _ := workload.PrefixFromGossip(m.Data)
							row = int(k.Index) // lint:ignore uintcast -- a row below 2^31.
						}
						from, known := d.PeerIdx[m.ReceivedFrom]
						if !known {
							from = -1
						}
						d.Trace.Add(i, from, col, row, entry, time.Now())
					}
					return pubsub.ValidationAccept
				}, opts...); err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
			}
			topic, err := ps.Join(ts)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			sub, err := topic.Subscribe(pubsub.WithBufferSize(network.SubscriptionBuffer))
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			d.topics[i][c], d.subs[i][c] = topic, sub
			d.Tracers[i].Join(ts)
		}
	}
	time.Sleep(network.MeshFormation)
	network.Settle(false)
}

func (d *DasState) Cancel() {
	for _, m := range d.subs {
		for _, s := range m {
			s.Cancel()
		}
	}
}

// Settle waits for the column meshes on a loose floor (half of Dlo per column, capped at the
// custodian links a node has) and summarises mesh slots per node-column.
func (d *DasState) Settle(t TB, tracers []*trace.RecordingTracer) string {
	t.Helper()
	lo := gossipsub.MeshParams().Dlo / 2
	deadline := time.Now().Add(network.MeshSettleTimeout)
	for {
		short := 0
		for i := 1; i < d.N; i++ {
			if tracers[i].MeshSlots() < lo*len(d.Custody[i]) {
				short++
			}
		}
		if short <= d.N/20 || time.Now().After(deadline) {
			break
		}
		time.Sleep(network.MeshPollInterval)
		network.Settle(false)
	}
	per := make([]int, 0, d.N-1)
	for i := 1; i < d.N; i++ {
		per = append(per, tracers[i].MeshSlots()*100/max(1, len(d.Custody[i])))
	}
	sort.Ints(per)
	return fmt.Sprintf("column meshes: slots per node-column min %.2f median %.2f max %.2f (source %d slots over %d columns)",
		float64(per[0])/100, float64(per[len(per)/2])/100, float64(per[len(per)-1])/100, tracers[0].MeshSlots(), workload.DasColumns)
}

// GraphLine describes the custody draw and the graph.
func (d *DasState) GraphLine() string {
	per := make([]int, workload.DasColumns)
	for c := range per {
		per[c] = len(d.Custodians[c])
	}
	sort.Ints(per)
	links := append([]int(nil), d.LinksPerNodeCol...)
	sort.Ints(links)
	zero := 0
	for _, k := range links {
		if k == 0 {
			zero++
		}
	}
	src := append([]int(nil), d.SourceLinks...)
	sort.Ints(src)
	nSuper, full, miss := 0, 0, 0
	for i := range d.N {
		if d.Super[i] {
			nSuper++
		}
		switch d.Preseed[i] {
		case 1:
			full++
		case 2:
			miss++
		}
	}
	line := fmt.Sprintf("%s: %d columns x %d rows, cell %d B + %d B stub proof; custody %d columns per node (das-core get_custody_groups), %d supernodes; "+
		"custodians per column min %d median %d max %d; custodian links per node-column min %d median %d max %d (%d with none), floor %d added %d links, source floor %d added %d (source's custodian links per column min %d median %d max %d; it is a member of every column's mesh, the toy's source of none); "+
		"pre-seeded %d with every blob, %d missing the last, at +%v; withheld %d columns",
		DasLabel, workload.DasColumns, d.Cfg.Rows, d.Cfg.CellBytes, workload.DasProofBytes, d.Cfg.Cgc, nSuper,
		per[0], per[len(per)/2], per[len(per)-1], links[0], links[len(links)/2], links[len(links)-1], zero,
		d.Cfg.Floor, d.AddedCustody, d.Cfg.SourceFloor, d.AddedSource, src[0], src[len(src)/2], src[len(src)-1], full, miss, d.Cfg.PreseedDelay, d.Cfg.Withhold)
	if d.Cfg.RowSubnets > 0 {
		members, recon := 0, 0
		for i := range d.N {
			if d.RowSubnet[i] >= 0 {
				members++
			}
			if d.Recon[i] {
				recon++
			}
		}
		line += fmt.Sprintf("; rows network (dump only): %d row subnets over %d members, %d reconstructors of 64 columns, subnet floor %d added %d links, repair floor %d added %d links", d.Cfg.RowSubnets, members, recon, d.Cfg.Floor, d.AddedSubnet, d.Cfg.RepairFloor, d.AddedRepair)
	}
	return line
}

// PredictedComplete is the withholding known answer: the nodes other than the source whose custody
// lies wholly in the published columns, which are the only ones that can complete without repair.
func (d *DasState) PredictedComplete() int {
	k := 0
	for i := 1; i < d.N; i++ {
		if d.Super[i] || len(d.Custody[i]) == 0 {
			continue // supernodes rebuild; a sampler custodies nothing
		}
		if d.Custody[i][len(d.Custody[i])-1] < workload.DasColumns-d.Cfg.Withhold {
			k++
		}
	}
	return k
}

// NewMessage starts block m.
func (d *DasState) NewMessage(b *DasBlock) {
	d.mu.Lock()
	d.block = b
	d.ColAt = make([]map[int]time.Duration, d.N)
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
	for _, tr := range d.Tracers {
		tr.Reset()
	}
	for _, v := range d.Verifiers {
		v.Reset()
	}
	if d.Trace != nil {
		d.Trace.mu.Lock()
		d.Trace.recs, d.Trace.Recon = nil, nil
		d.Trace.mu.Unlock()
	}
}

// Arm takes the message's publish instant, which every completion and delay is measured from, and
// the wait group its goroutines join. Called by MeshRun.Watch before any watcher starts.
func (d *DasState) Arm(wg *sync.WaitGroup, start time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.wg, d.start = wg, start
	if d.Trace != nil {
		d.Trace.mu.Lock()
		d.Trace.start = start
		d.Trace.mu.Unlock()
	}
}

// HeldRows is what node i's mempool gives it of column c: every row, every row but the last, or none.
func (d *DasState) HeldRows(i int) int {
	switch d.Preseed[i] {
	case 1:
		return d.Cfg.Rows
	case 2:
		return d.Cfg.Rows - 1
	}
	return 0
}

// Publish sends the block: the source's cells of every published column in one batch, column by
// column, and each pre-seeded node's cells of its own columns at the pre-seed delay.
func (d *DasState) Publish(ctx context.Context, nw *network.Network) error {
	d.mu.Lock()
	b := d.block
	d.mu.Unlock()
	for i := 1; i < d.N; i++ {
		rows := d.HeldRows(i)
		// A sidecar needs every blob: engine_getBlobsV2 returns all of them or none.
		if rows == 0 || (d.Cfg.Sidecars && rows < d.Cfg.Rows) {
			continue
		}
		d.wg.Add(1)
		go func(i, rows int) {
			defer d.wg.Done()
			time.Sleep(d.Cfg.PreseedDelay)
			var batch pubsub.MessageBatch
			k := 0
			for _, c := range d.Custody[i] {
				if d.Cfg.Sidecars {
					if err := d.topics[i][c].AddToBatch(ctx, &batch, b.Side[c]); err == nil {
						k += rows
					}
					continue
				}
				for r := range rows {
					if err := d.topics[i][c].AddToBatch(ctx, &batch, b.Wire[c][r]); err == nil {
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
	for c := range workload.DasColumns - d.Cfg.Withhold {
		if d.Cfg.Sidecars {
			if err := d.topics[0][c].AddToBatch(ctx, &batch, b.Side[c]); err != nil {
				return err
			}
			k++
			continue
		}
		for r := range d.Cfg.Rows {
			if err := d.topics[0][c].AddToBatch(ctx, &batch, b.Wire[c][r]); err != nil {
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

// WatchNode reads node idx's column subscriptions until every column of its custody is complete. A
// supernode holding half the columns schedules its reconstruction. (In Prysm a completed column was
// also filed with the stop-pull gate and announced whole under SEGMENT_STOP_PULL and
// SEGMENT_HAVE_COMPLETE; both need SEGMENT_STRUCTURED_IDS, which the whole arm's cells refuse.)
func (d *DasState) WatchNode(ctx context.Context, idx int, ps *pubsub.PubSub, self peer.ID) bool {
	d.mu.Lock()
	b, start := d.block, d.start
	d.ColAt[idx] = map[int]time.Duration{}
	d.mu.Unlock()
	rows := d.Cfg.Rows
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
	held := make(map[int][]bool, len(d.Custody[idx]))
	count := make(map[int]int, len(d.Custody[idx]))
	for _, c := range d.Custody[idx] {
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
			for c := range workload.DasColumns {
				if !held[c][r] {
					cells = append(cells, [2]int{c, r})
				}
			}
		}
		if d.Cfg.ReconByColumn {
			sort.Slice(cells, func(a, b int) bool {
				return cells[a][0] < cells[b][0] || (cells[a][0] == cells[b][0] && cells[a][1] < cells[b][1])
			})
		}
		if len(cells) > 0 {
			d.reconstruct(ctx, idx, ps, b, cells, len(rs), start)
		}
	}
	if d.Super[idx] {
		reconAt := start.Add(d.Cfg.ReconDelay)
		if d.Cfg.ReconJitter > 0 {
			reconAt = reconAt.Add(time.Duration(network.GeoMix(d.seed^uint64(idx)^uint64(b.Slot)) % uint64(d.Cfg.ReconJitter))) // lint:ignore uintcast -- a node index and a slot.
		}
		recon = time.After(max(0, time.Until(reconAt)))
	}
	for done < len(d.Custody[idx]) {
		var g got
		var c int
		var rs []int
		select {
		case g = <-ch:
		case <-recon:
			recon, reconArmed = nil, true
			var rs []int
			for r := range rows {
				if 2*rowCols[r] >= workload.DasColumns && rowCols[r] < workload.DasColumns {
					rs = append(rs, r)
				}
			}
			rebuildRows(rs)
			continue
		case <-ctx.Done():
			return false
		}
		// The rows this message brings: its cell's, or every row a sidecar's column still lacks.
		if d.Cfg.Sidecars {
			ci, ok := b.SideArm.Known[trace.DigestOf(g.msg.Data)]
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
			gi, ok := b.Arm.Known[trace.DigestOf(g.msg.Data)]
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
			if reconArmed && !rebuilt[r] && 2*rowCols[r] >= workload.DasColumns && rowCols[r] < workload.DasColumns {
				ready = append(ready, r)
			}
		}
		if g.msg.ReceivedFrom == self {
			d.fromLocal[idx].Add(int64(len(rs)))
		} else {
			d.fromGossip[idx].Add(int64(len(rs)))
		}
		if d.Super[idx] {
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
		d.ColAt[idx][c] = at
		d.mu.Unlock()
	}
	return true
}

// reconstruct publishes, from supernode idx, the cells of rows it rebuilt (column, row pairs it did
// not hold). Published in a goroutine of its own, since its own subscriptions deliver what it
// publishes and the watcher must drain them.
func (d *DasState) reconstruct(ctx context.Context, idx int, ps *pubsub.PubSub, b *DasBlock, missing [][2]int, rows int, start time.Time) {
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
	if d.Trace != nil {
		d.Trace.mu.Lock()
		d.Trace.Recon = append(d.Trace.Recon, DasTraceRecon{Node: idx, At: at, Rows: rows, Cells: len(missing)})
		d.Trace.mu.Unlock()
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
			if d.Cfg.Sidecars {
				if !sent[cr[0]] {
					sent[cr[0]] = true
					if err := d.topics[idx][cr[0]].AddToBatch(ctx, &batch, b.Side[cr[0]]); err == nil {
						k += d.Cfg.Rows
					}
				}
				continue
			}
			if err := d.topics[idx][cr[0]].AddToBatch(ctx, &batch, b.Wire[cr[0]][cr[1]]); err == nil {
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

// Line is one block's report.
func (d *DasState) Line(s DiffusionStats, nw *network.Network, upload func(*pubsub.PubSub) trace.UploadStat) []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	// Exact encoded bytes per column, as the arm carries it (cells or a sidecar); a node's custody
	// and the block are sums of them.
	label := DasLabel
	if d.Cfg.Sidecars {
		label = DasSidecarLabel
	}
	colBytes := make([]float64, workload.DasColumns)
	block := 0.0
	for c := range workload.DasColumns {
		if d.Cfg.Sidecars {
			colBytes[c] = float64(len(d.block.Side[c]))
		} else {
			for _, w := range d.block.Wire[c] {
				colBytes[c] += float64(len(w))
			}
		}
		block += colBytes[c]
	}
	// Per column, the last custodian's completion; columns some custodian never completed; columns
	// nobody custodies (possible at small n) apart.
	lastPerCol := make([]time.Duration, 0, workload.DasColumns)
	short, unassigned := 0, 0
	for c := range workload.DasColumns {
		if len(d.Custodians[c]) == 0 {
			unassigned++
			continue
		}
		var last time.Duration
		ok := true
		for _, i := range d.Custodians[c] {
			at, done := d.ColAt[i][c]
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
	for i := 1; i < d.N; i++ {
		own := 0.0
		for _, c := range d.Custody[i] {
			own += colBytes[c]
		}
		_, _, rx, _ := s.Tracers[i].Counts()
		cp := &regular
		if d.Super[i] {
			cp = &supers
		}
		rxAtComp := int64(s.RxAtComp[i])
		cp.rxAll = append(cp.rxAll, float64(int64(rx))/own)
		cp.ctrl = append(cp.ctrl, float64(s.Tracers[i].ControlSeen().BytesRecv)/own)
		cp.up = append(cp.up, float64(upload(nw.Pubsubs[i]).AllBytes)/own)
		if s.CompAt[i] > 0 {
			cp.toComp = append(cp.toComp, float64(rxAtComp)/own)
		}
		o, r := d.Tracers[i].Counts()
		outside += o
		received += r
		// The withholding known answer, per node: the columns it never completed are exactly its
		// withheld ones.
		if d.Cfg.Withhold > 0 && !d.Super[i] {
			withheldNodes++
			ok := true
			for _, c := range d.Custody[i] {
				_, done := d.ColAt[i][c]
				if done == (c >= workload.DasColumns-d.Cfg.Withhold) {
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
	src := upload(nw.Pubsubs[0])
	// The custodians' own completion times (supernodes apart): the timing the gate reads by role.
	var custComp []time.Duration
	for i := 1; i < d.N; i++ {
		if !d.Super[i] && len(d.Custody[i]) > 0 && i < len(s.CompAt) && s.CompAt[i] > 0 {
			custComp = append(custComp, s.CompAt[i])
		}
	}
	slices.Sort(custComp)
	out := []string{
		fmt.Sprintf("%s: columns complete at every custodian %d of %d (%d with no custodian left out), last custodian per column median %s max %s; source upload %.2f blocks written (%.2f of it data), a block %.3f MB on the wire; %s; custodians' completion p50 %s p99 %s over %d",
			label, len(lastPerCol), workload.DasColumns-unassigned, unassigned, q(lastPerCol, 0.5), q(lastPerCol, 1), float64(src.AllBytes)/block, float64(src.PushBytes+src.AnswerBytes)/block, block/1e6, cline("custodians", regular),
			q(custComp, 0.5), q(custComp, 0.99), len(custComp)),
		fmt.Sprintf("das checks: stub verifier %d accepted, %d rejected; %d messages on another column's topic; %d data messages received on topics outside the node's columns (of %d); %d columns short at some custodian",
			d.accepts.Load(), d.rejects.Load(), d.misroute.Load(), outside, received, short),
	}
	if d.Verifiers != nil {
		// Verification per node other than the source (supernodes included): CPU time spent,
		// calls and cells per call, and each message's wait from the validator to the verdict.
		var busy []float64
		calls, cells, largest := 0, 0, 0
		var waits []time.Duration
		for i := 1; i < d.N; i++ {
			v := d.Verifiers[i]
			v.mu.Lock()
			busy = append(busy, float64(v.Busy)/float64(time.Millisecond))
			calls += v.Calls
			cells += v.Cells
			largest = max(largest, v.Largest)
			waits = append(waits, v.Waits...)
			v.mu.Unlock()
		}
		slices.Sort(waits)
		out = append(out, fmt.Sprintf("das verification: %v + %v a cell per call, %d workers, batch %d cells (0: one message a call), batching wait %v; CPU per node ms median %s p99 %s max %s; %d calls, %.2f cells a call, largest %d; wait to verdict p50 %s p99 %s max %s over %d messages",
			d.Cfg.VerifyFixed, d.Cfg.VerifyPerCell, d.Cfg.VerifyWorkers, d.Cfg.VerifyBatch, d.Cfg.VerifyWait, qf(busy, 0.5), qf(busy, 0.99), qf(busy, 1),
			calls, float64(cells)/float64(max(1, calls)), largest, qd(waits, 0.5), qd(waits, 0.99), qd(waits, 1), len(waits)))
	}
	// Losses by class: RPCs dropped at a full outbound queue and messages a full subscription could
	// not take, as the node's tracer counted them.
	var drops, undeliv [3]int
	for i := range d.N {
		k := 2
		switch {
		case i == 0:
			k = 0
		case d.Super[i]:
			k = 1
		}
		dr, un := s.Tracers[i].Losses()
		drops[k] += dr
		undeliv[k] += un
	}
	var vqFull, vThrottled int64
	for _, tr := range d.Tracers {
		q, th := tr.ValidationDrops()
		vqFull += q
		vThrottled += th
	}
	out = append(out, fmt.Sprintf("das losses: dropped RPCs source %d supernodes %d others %d; undeliverable source %d supernodes %d others %d; dropped before validation: queue full %d, throttled %d",
		drops[0], drops[1], drops[2], undeliv[0], undeliv[1], undeliv[2], vqFull, vThrottled))
	if len(d.superRows) > 0 {
		var parts []string
		for i := 1; i < d.N && len(parts) < 8; i++ {
			rc, ok := d.superRows[i]
			if !ok {
				continue
			}
			lo, sum := workload.DasColumns, 0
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
	if d.Cfg.PreseedFull+d.Cfg.PreseedMiss > 0 {
		// Completion per pre-seed class: a node holding every blob completes at the delay by
		// construction, so the driver's percentiles over all nodes mix three populations.
		var by [3][]time.Duration
		var short [3]int
		for i := 1; i < d.N; i++ {
			if d.Super[i] {
				continue
			}
			if s.CompAt[i] > 0 {
				by[d.Preseed[i]] = append(by[d.Preseed[i]], s.CompAt[i])
			} else {
				short[d.Preseed[i]]++
			}
		}
		for k := range by {
			slices.Sort(by[k])
		}
		// The share of each node's cells that came from a peer rather than its own mempool, per class.
		var share [3][]float64
		for i := 1; i < d.N; i++ {
			if d.Super[i] {
				continue
			}
			l, g := d.fromLocal[i].Load(), d.fromGossip[i].Load()
			if l+g > 0 {
				share[d.Preseed[i]] = append(share[d.Preseed[i]], float64(g)/float64(l+g))
			}
		}
		out = append(out, fmt.Sprintf("das pre-seeding: %d cells submitted by pre-seeded nodes at +%v (before pubsub drops those already delivered); completion by class: every blob %d nodes p50 %s p99 %s (%d short), all but the last %d p50 %s p99 %s (%d short), none %d p50 %s p99 %s (%d short); cells first from a peer, median share by class: every blob %s, all but the last %s, none %s",
			d.preseedCells.Load(), d.Cfg.PreseedDelay,
			len(by[1]), q(by[1], 0.5), q(by[1], 0.99), short[1], len(by[2]), q(by[2], 0.5), q(by[2], 0.99), short[2], len(by[0]), q(by[0], 0.5), q(by[0], 0.99), short[0],
			qf(share[1], 0.5), qf(share[2], 0.5), qf(share[0], 0.5)))
	}
	out = append(out, memoryLine())
	if d.Cfg.Withhold > 0 {
		out = append(out, fmt.Sprintf("das withholding: the source published %d of %d columns; known answer without repair: %d nodes can complete, %d completed; %d of %d custodians short of exactly their withheld columns",
			workload.DasColumns-d.Cfg.Withhold, workload.DasColumns, d.PredictedComplete(), s.Completed, exact, withheldNodes))
	}
	if d.Cfg.SuperPct > 0 {
		out = append(out, fmt.Sprintf("das reconstruction: %d supernodes rebuilt %d rows, first scheduled at %v, last at %v, submitting %d cells",
			len(d.reconBy), d.reconRows.Load(), d.reconFirst.Round(time.Millisecond), d.reconLast.Round(time.Millisecond), d.reconCells.Load()))
	}
	if d.Trace != nil {
		d.Trace.mu.Lock()
		recs, recon := len(d.Trace.recs), len(d.Trace.Recon)
		d.Trace.mu.Unlock()
		if err := d.DumpTrace(s.Msg); err != nil {
			out = append(out, fmt.Sprintf("das trace: block %d not written: %v", s.Msg, err))
		} else {
			out = append(out, fmt.Sprintf("das trace: block %d, %d first copies and %d reconstructions written to %s.m%d.tsv.gz", s.Msg, recs, recon, d.Cfg.Trace, s.Msg))
		}
	}
	return out
}

// DasTracer counts, per node, the data messages received and those on a topic the node did not
// join: nothing may be pushed outside a node's interest (I3), which the topics make structural and
// this checks.
type DasTracer struct {
	trace.Noop        // the RawTracer events it doesn't read
	mu                sync.Mutex
	joined            map[string]bool
	mesh              map[string]map[peer.ID]int // per topic, the peers grafted (the dump's mesh records)
	outside, received int64
	// queueFull and throttled are the messages pubsub dropped before validation: its validation
	// queue full, or its concurrency limits reached (a priced check runs asynchronously).
	queueFull, throttled int64
}

func (d *DasTracer) RejectMessage(_ *pubsub.Message, reason string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	switch reason {
	case pubsub.RejectValidationQueueFull:
		d.queueFull++
	case pubsub.RejectValidationThrottled:
		d.throttled++
	}
}

func (d *DasTracer) ValidationDrops() (queueFull, throttled int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.queueFull, d.throttled
}

func (d *DasTracer) Join(topic string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.joined == nil {
		d.joined = map[string]bool{}
	}
	d.joined[topic] = true
}

func (d *DasTracer) Reset() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.outside, d.received, d.queueFull, d.throttled = 0, 0, 0, 0
}

func (d *DasTracer) Counts() (outside, received int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.outside, d.received
}

func (d *DasTracer) RecvRPC(rpc *pubsub.RPC) {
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
func (d *DasTracer) Graft(p peer.ID, topic string) {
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

func (d *DasTracer) Prune(p peer.ID, topic string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.mesh != nil && d.mesh[topic] != nil {
		d.mesh[topic][p]--
	}
}

// MeshOf is the topic's mesh peers as the tracer saw them.
func (d *DasTracer) MeshOf(topic string) []peer.ID {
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

// XcShape is the dump's shape record: the links shape() added, each with its pass and the
// latency model's one-way delay, and the floors.
func (d *DasState) XcShape(geo diag.CellGeo) XcShapeRecord {
	rec := XcShapeRecord{Kind: "shape", Edges: make([]XcShapeEdge, len(d.Shaped)), Floor: d.Cfg.Floor, SourceFloor: d.Cfg.SourceFloor, RepairFloor: d.Cfg.RepairFloor}
	for i, e := range d.Shaped {
		e.OWD = float64(geo.OneWay(e.A, e.B).Microseconds()) / 1000
		rec.Edges[i] = e
	}
	return rec
}

// XcDas is the dump's assignment record.
func (d *DasState) XcDas() XcDasRecord {
	rec := XcDasRecord{Kind: "das", Columns: workload.DasColumns, Rows: d.Cfg.Rows, CellBytes: d.Cfg.CellBytes, ProofBytes: workload.DasProofBytes, Cgc: d.Cfg.Cgc,
		Custody: make([][]int, d.N), Supernodes: []int{}, Reconstructors: []int{}, RowSubnet: make([]*int, d.N), Samplers: []int{}, RowSubnets: d.Cfg.RowSubnets}
	for i := range d.N {
		rec.Custody[i] = append([]int{}, d.Custody[i]...)
		if len(d.Custody[i]) == workload.DasColumns {
			rec.Supernodes = append(rec.Supernodes, i)
		}
		if d.Recon[i] {
			rec.Reconstructors = append(rec.Reconstructors, i)
		}
		if d.RowSubnet[i] >= 0 {
			s := d.RowSubnet[i]
			rec.RowSubnet[i] = &s
		}
	}
	if d.Cfg.Verifies() {
		rec.VerifyUS = &struct {
			Fixed   int64 `json:"fixed"`
			PerCell int64 `json:"per_cell"`
		}{d.Cfg.VerifyFixed.Microseconds(), d.Cfg.VerifyPerCell.Microseconds()}
	}
	return rec
}

// XcBlock is the dump's block record: node pub proposes block m, the source withholds the last
// columns, the pre-seeded nodes hold every blob or every blob but the last.
func (d *DasState) XcBlock(m, pub int) XcBlockRecord {
	rec := XcBlockRecord{Kind: "block", Msg: m, Proposer: pub, Withheld: []int{}}
	for c := workload.DasColumns - d.Cfg.Withhold; c < workload.DasColumns; c++ {
		rec.Withheld = append(rec.Withheld, c)
	}
	rec.Preseeded.Full, rec.Preseeded.Miss = []int{}, []int{}
	for i := range d.N {
		switch d.Preseed[i] {
		case 1:
			rec.Preseeded.Full = append(rec.Preseeded.Full, i)
		case 2:
			rec.Preseeded.Miss = append(rec.Preseeded.Miss, i)
		}
	}
	return rec
}

// XcTopicMeshes is one mesh record per column topic at block m's publish: every node's mesh
// peers in it, empty for a node not in the topic.
func (d *DasState) XcTopicMeshes(m, pub int) []XcTopicMeshRecord {
	out := make([]XcTopicMeshRecord, 0, workload.DasColumns)
	for c := range workload.DasColumns {
		rec := XcTopicMeshRecord{Kind: "mesh", Msg: m, Topic: fmt.Sprintf("col/%d", c), Pub: pub, Mesh: make([][]int, d.N)}
		for i, tr := range d.Tracers {
			ps := []int{}
			for _, p := range tr.MeshOf(workload.DasTopic(c)) {
				if j, ok := d.PeerIdx[p]; ok {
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

// IncompleteNode names node i's class (honest or faulty; supernode, row reconstructor, sampler or
// ordinary) and the custody columns it has not completed, for the completion gate's line: the
// payload cell's variant (MeshVariant) answers CompletionClasser with it in the DAS cell.
func (d *DasState) IncompleteNode(i int) string {
	// (The faulty, sampler, reconstructor and row-subnet classes were old SEACAST's and its rows'.)
	class := "honest"
	if d.Super[i] {
		class += " supernode"
	} else {
		class += " ordinary"
	}
	var short []string
	d.mu.Lock()
	for _, c := range d.Custody[i] {
		if _, ok := d.ColAt[i][c]; !ok {
			short = append(short, strconv.Itoa(c))
		}
	}
	d.mu.Unlock()
	if len(short) == 0 {
		// Complete in the store but not signalled (the gate's smoke): its custody, for the trace.
		var cs []string
		for _, c := range d.Custody[i] {
			cs = append(cs, strconv.Itoa(c))
		}
		return fmt.Sprintf("%s; custody complete, not signalled: %s", class, strings.Join(cs, ","))
	}
	return fmt.Sprintf("%s; custody columns not complete: %s of %d", class, strings.Join(short, ","), len(d.Custody[i]))
}
