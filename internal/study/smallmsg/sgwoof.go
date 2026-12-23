// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/wire"
	"github.com/cskiraly/wavetank-simulator/internal/arm/seacastgo"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/libp2p/go-libp2p/core/peer"
)

// SMSG_SG_WOOF=1 runs the aggregates on seacast-go configured as WOOF: seacast-rs's preset for a type disseminated as
// EIP-8529 recommends (TypeParams::woof at seacast-rs 93308e55c1), with pq-silver's claim and rule as the aggregates
// have them on seacast-go (sgagg.go): "SEACAST configured as WOOF (seacast-rs's preset, as Silver runs
// it)". It needs SMSG_SG_KINDS=aggregates alone,
// so every other kind keeps its own path, and the aggregates' shape 64+0 in SMSG_SEG_SHAPES (EIP-8529's
// TOTAL_PROOF_CHUNKS, no code). Each node's binding runs the aggregates alone without relations, so that every topic
// peer is joined and in the relation (seacast.Config.LoneType), with smallSGWoofConfig's node settings and the
// writer's SendOnce; the rest is the Waggle arm's. The arm checks its own rules as it runs (smallSGWoofDiag).
//
// SMSG_SG_WOOF_PUSH_PHASE_MS=<ms> and SMSG_SG_WOOF_REQUEST_DELAY_MS=<ms> add EIP-8529's timings (250 and 100 in the
// tests below): its PUSH_PHASE, within which a relay pushes each chunk it forwards to 2 peers (R_NODE 2), counted
// from its first chunk of the group, and REQUEST_DELAY, before which a node asks for no chunk of a group it learned of
// (seacast.Config.PushPhase and StartDelay). Each is a whole number of milliseconds >= 0, zero when unset, and needs
// SMSG_SG_WOOF=1 (smallSGWoofTimings). The arm's lines call it "network 2" with the timings and "network 3" without
// them, the names of the devnet comparison that first ran both.

// smallSGWoofChunks is EIP-8529's TOTAL_PROOF_CHUNKS, and smallSGWoofShape the aggregates' shape under SMSG_SG_WOOF:
// those chunks, no parity.
const smallSGWoofChunks = 64

var smallSGWoofShape = cell.GroupShape{K: smallSGWoofChunks}

// smallSGWoofRefused is the knobs a WOOF cell refuses: each is an opt-in that sets what the arm fixes (the writer's
// fan-in, the source's striping, and the seacast-go arm's pull rules), or, SEGMENT_SG_ROOM_RTT_MS, the writer room,
// which the arm keeps at the Waggle arm's (seacastGoWindowRTT). It holds every SEGMENT_SG_ knob the package reads
// (TestSmallSGWoofRefusesEverySGKnob). The variables that runs of the arm also set for the routers,
// SEGMENT_IWANT_DISCIPLINE_MS, SEGMENT_IHAVE_PARK_PROMISE_MS, SEGMENT_IHAVE_PARK_TTL_MS and
// SEGMENT_MAX_IHAVE_MESSAGES, are not refused: smallSGWoofConfig sets over what they give seacast-go's nodes.
var smallSGWoofRefused = []string{"SMSG_SG_FANIN", "SMSG_SG_STRIPE_MBPS", "SEGMENT_SG_OFFER_GROUPS", "SEGMENT_SG_SOURCE_R",
	"SEGMENT_SG_ONE_ASK", "SEGMENT_SG_ASK_CAP_H", "SEGMENT_SG_SRC_OFFERS_PUBLISH", "SEGMENT_SG_CANCEL_CLAIMED",
	"SEGMENT_SG_SOURCE_POOL_LINKS", "SEGMENT_SG_SOURCE_OWES_REFUSED", "SEGMENT_SG_REPAIR_PUSH", "SEGMENT_SG_NO_REPAIR_PUSH", "SEGMENT_SG_WINDOW_REF_MBPS",
	"SEGMENT_SG_ROOM_RTT_MS"}

// smallSGWoofTimeout and smallSGWoofPerByte are EIP-8529's REQUEST_TIMEOUT and REQUEST_TIMEOUT_PER_BYTE.
// smallSGWoofChunkCeiling is the chunk size pq-silver gives seacast-rs's TypeParams::woof for the aggregates: its
// plain chunking's longest chunk, MAX_STARK_PROOF_SIZE (2^20 B, consensus-specs pq) / 64 (pq-silver ccd79d8873,
// crates/gossip/src/handler/seacast/mod.rs:501 and woof.rs:70-73).
const (
	smallSGWoofTimeout      = 500 * time.Millisecond
	smallSGWoofPerByte      = 16 * time.Microsecond
	smallSGWoofChunkCeiling = (1 << 20) / smallSGWoofChunks
)

// smallSGWoofFromEnv reads SMSG_SG_WOOF into cfg.sgWoof once SMSG_SG_KINDS (names) is read, the timings into
// cfg.sgWoofPush and cfg.sgWoofDelay, SMSG_WOOF_ENGINE into cfg.sgSukun and SMSG_WOOF_STOPFETCH into cfg.sgSukunStop,
// and refuses a WOOF cell that smallSGWoofCheck, smallSGWoofTimings, smallSGSukunCheck or smallSGSukunStopCheck
// refuses.
func smallSGWoofFromEnv(t cell.TB, cfg *smallConfig, names string) {
	t.Helper()
	on, err := smallSGWoofCheck(scenario.Getenv, cfg.sgKinds, names)
	if err != nil {
		t.Fatal(err)
	}
	times, err := smallSGWoofTimings(scenario.Getenv, on)
	if err != nil {
		t.Fatal(err)
	}
	sukun, err := smallSGSukunCheck(scenario.Getenv, on)
	if err != nil {
		t.Fatal(err)
	}
	stop, err := smallSGSukunStopCheck(scenario.Getenv, sukun)
	if err != nil {
		t.Fatal(err)
	}
	cfg.sgWoof, cfg.sgWoofPush, cfg.sgWoofDelay, cfg.sgSukun, cfg.sgSukunStop = on, times.push, times.delay, sukun, stop
}

// smallSGWoofTimes is network 2's timings: EIP-8529's PUSH_PHASE (push) and REQUEST_DELAY (delay). Zero is network 3's.
type smallSGWoofTimes struct{ push, delay time.Duration }

// set says whether either timing is set.
func (w smallSGWoofTimes) set() bool { return w.push > 0 || w.delay > 0 }

// smallSGWoofTimings reads SMSG_SG_WOOF_PUSH_PHASE_MS and SMSG_SG_WOOF_REQUEST_DELAY_MS through getenv, with woof
// whether SMSG_SG_WOOF is on: each a whole number of milliseconds >= 0, zero unset. Either set without the WOOF arm is
// refused.
func smallSGWoofTimings(getenv func(string) string, woof bool) (smallSGWoofTimes, error) {
	var w smallSGWoofTimes
	for _, s := range []struct {
		name string
		to   *time.Duration
	}{{"SMSG_SG_WOOF_PUSH_PHASE_MS", &w.push}, {"SMSG_SG_WOOF_REQUEST_DELAY_MS", &w.delay}} {
		v := getenv(s.name)
		if v == "" {
			continue
		}
		if !woof {
			return smallSGWoofTimes{}, fmt.Errorf("%s is a setting of the WOOF arm, and needs SMSG_SG_WOOF=1", s.name)
		}
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return smallSGWoofTimes{}, fmt.Errorf("bad %s %q (want milliseconds, a whole number >= 0)", s.name, v)
		}
		*s.to = time.Duration(n) * time.Millisecond
	}
	return w, nil
}

// smallSGWoofCheck reads SMSG_SG_WOOF through getenv, with kinds the cell's seacast-go kinds (SMSG_SG_KINDS, names):
// whether it is on, or why the cell can't run with it: a value other than 1, a kind other than the aggregates, or a
// knob of smallSGWoofRefused.
func smallSGWoofCheck(getenv func(string) string, kinds map[string]bool, names string) (bool, error) {
	switch v := getenv("SMSG_SG_WOOF"); v {
	case "":
		return false, nil
	case "1":
	default:
		return false, fmt.Errorf("bad SMSG_SG_WOOF %q (want 1, or unset)", v)
	}
	if len(kinds) != 1 || !kinds["aggregates"] {
		return false, fmt.Errorf("SMSG_SG_WOOF runs the aggregates alone on seacast-go; SMSG_SG_KINDS is %q", names)
	}
	for _, k := range smallSGWoofRefused {
		if getenv(k) != "" {
			return false, fmt.Errorf("SMSG_SG_WOOF cannot run with %s: the WOOF arm fixes what it sets", k)
		}
	}
	return true, nil
}

// smallSGWoofWindow is the WOOF preset's ask window and promise for chunks of at most chunkBytes data bytes:
// REQUEST_TIMEOUT and REQUEST_TIMEOUT_PER_BYTE for each byte (seacast-rs's ask_window). The arm takes it at
// smallSGWoofChunkCeiling, as pq-silver does, not at the chunk sent, which EIP-8529's text reads as ("for every byte
// of the chunk"). It stays at the ceiling's 762.144 ms even for a workload whose chunks are larger.
func smallSGWoofWindow(chunkBytes int) time.Duration {
	return smallSGWoofTimeout + time.Duration(chunkBytes)*smallSGWoofPerByte
}

// smallSGWoofConfig sets nc and wc, the Waggle arm's node and writer settings, to the WOOF preset's, for a node whose
// one type is the aggregates, with ask window and promise window, and network 2's timings (times; zero, network 3's):
//   - no relations of its own: the binding takes every link as joined on the one type, so every topic peer is in the
//     relation and is told of each chunk a node takes (host_relations, AllJoined announce);
//   - the source pushes each chunk to 2 peers (PUSH_PEERS) and offers every other peer the rest at publish (Paced,
//     SourceOffersPublish), without striping; no other node pushes (PUSH_PHASE 0: the aggregates' R_NODE 0), or, with
//     a push phase, a relay pushes each chunk it forwards to 2 peers (R_NODE 2) until the phase has run since its first
//     chunk of the group, and offers it after (seacast.Config.PushPhase);
//   - with a request delay, a node asks for no chunk of a group before the delay has run since it learned of the group
//     (seacast.Config.StartDelay);
//   - a node asks a peer for one index of a group at a time and the next when a chunk comes (MAX_REQUESTS_PER_PEER 1
//     with refill: OneAskPerPeer, no AskCap), the rarest first (AskOrder: AskRarest); an ask's window and the
//     peer's promise are the request timeout (REQUEST_TIMEOUT), and a peer that misses it is not parked (ParkTTL 0);
//   - choose_push's ties go by a hash of the chunk and the peer (PushTieBreak: TieHash);
//   - gossip retransmission 1, no serve limit, and no IHAVE limits;
//   - the writer writes a chunk to a peer once, pushed or served (send_once: WriterConfig.SendOnce).
func smallSGWoofConfig(nc *seacast.Config, wc *seacast.WriterConfig, window time.Duration, times smallSGWoofTimes) {
	wc.SendOnce = true
	nc.Relations = false
	nc.RNodes = map[seacast.TypeID]int{smallSGTypeAggregate: 0}
	if times.push > 0 {
		nc.RNodes[smallSGTypeAggregate] = 2 // PUSH_PEERS, within the push phase
	}
	nc.PushPhase, nc.StartDelay = times.push, times.delay
	nc.SourceR = 2
	nc.Paced = true
	nc.SourceOffersPublish = true
	nc.Stripe = false
	nc.OneAskPerPeer = true
	nc.AskCap, nc.AskCapH = false, 0
	nc.AskOrder = seacast.AskRarest
	nc.PushTieBreak = seacast.TieHash
	nc.Window, nc.Promise = window, window
	nc.ParkTTL = 0
	nc.Retransmissions = 1
	nc.ServeLimit = 0
	nc.IHaveLimits = false
}

// smallSGWoofDiag is a WOOF cell's checks of its rules as it runs, over every node:
//   - the chunks a node wrote to a peer it had written them to before, whatever the link. EIP-8529's send_once is per
//     peer and seacast-go's record per link, so a relink may write one again: a known difference, which the relinks
//     count. A batch that failed reports none of its chunks, so a first copy can go unseen. A failed send breaks its
//     link, and the relinks count it once the link comes back, but not a failure at the cell's end (a failed enqueue
//     can also raise a link notice at once, before any reconnect);
//   - the asks (WANTs) a node read that named more than one index of a group, each a break of MAX_REQUESTS_PER_PEER 1
//     on its own. When a node made an ask is not seen (the binding reports no control message sent), so the rule's
//     timing, one ask open per peer and group, is left to seacast-go's tests (oneask_test.go);
//   - each publisher's pushes of its message's chunks, by index (its writes with the push mark), and the messages
//     published, so that a published group with no push still counts;
//   - the fates of those pushes at the writer's pop (kept, cancelled, sent once, projected: WriterConfig.Popped). With
//     seacast-go's Unpushed (a push refused at the driver's queue to the peer, or retired with its link), they account
//     for every planned push not written, but only when nothing is left at the slot's snapshot: no planned push still
//     queued (or discarded with an expired group), and none popped as kept and not reported written (Written fires
//     only once the whole batch is written, owed offers included). woofLine prints both;
//   - the chunk and ask indices of a cell group at or past the shape's 64, which smallSGShapes rules out.
//
// Each node's record of writes is under its own lock.
type smallSGWoofDiag struct {
	window time.Duration
	times  smallSGWoofTimes // network 2's timings, which the setup and slot lines name when set
	mu     []sync.Mutex
	// written is each node's chunks written, by message and peer, a bit for each index.
	written []map[smallSGWoofPair]uint64
	// pushes is each message's pushes by its publisher, by index; published says the message was published.
	pushes                []smallSGWoofPushes
	published             []atomic.Bool
	again, multi, outside atomic.Int64
	// pops is the publishers' pushes dropped at the pop, by fate (seacast.PopCancelled and the others).
	pops [smallSGWoofPopFates]atomic.Int64
}

// smallSGWoofPopFates bounds the pop fates the diag counts: seacast.PopKept to seacast.PopSentOnce.
const smallSGWoofPopFates = int(seacast.PopSentOnce) + 1

// smallSGWoofPushes is a message's pushes by its publisher, by index.
type smallSGWoofPushes [smallSGWoofChunks]atomic.Int32

// smallSGWoofPair is a message and a peer.
type smallSGWoofPair struct {
	k int
	p peer.ID
}

// newSmallSGWoofDiag is the checks of n nodes over msgs messages, with the arm's ask window at the chunk ceiling.
func newSmallSGWoofDiag(n, msgs int) *smallSGWoofDiag {
	d := &smallSGWoofDiag{window: smallSGWoofWindow(smallSGWoofChunkCeiling), mu: make([]sync.Mutex, n), written: make([]map[smallSGWoofPair]uint64, n),
		pushes: make([]smallSGWoofPushes, msgs), published: make([]atomic.Bool, msgs)}
	for i := range n {
		d.written[i] = map[smallSGWoofPair]uint64{}
	}
	return d
}

// read checks an ask a node read: one index, inside the shape. groupOf says whether its group is a cell message's.
func (d *smallSGWoofDiag) read(m wire.Message, groupOf map[seacast.GroupID]int) {
	w, ok := m.(wire.Want)
	if !ok {
		return
	}
	if _, ok := groupOf[w.Group]; !ok {
		return
	}
	idx := w.Bits.Indices()
	if len(idx) > 1 {
		d.multi.Add(1)
	}
	for _, x := range idx {
		if x >= smallSGWoofChunks {
			d.outside.Add(1)
		}
	}
}

// wrote records the chunks node i wrote to p (cs; k is a chunk's message, -1 for none, and pub a message's
// publisher): a chunk written to p before counts again, one outside the shape counts there, and a push by the
// message's publisher counts at its index.
func (d *smallSGWoofDiag) wrote(i int, p peer.ID, cs []driver.WrittenChunk, k func(seacast.GroupID) int, pub func(int) int) {
	d.mu[i].Lock()
	defer d.mu[i].Unlock()
	for _, c := range cs {
		m := k(c.Group)
		if m < 0 {
			continue
		}
		if c.Index >= smallSGWoofChunks {
			d.outside.Add(1)
			continue
		}
		pair := smallSGWoofPair{m, p}
		bit := uint64(1) << c.Index
		if d.written[i][pair]&bit != 0 {
			d.again.Add(1)
		}
		d.written[i][pair] |= bit
		if pub(m) == i && seacastgo.WriteKind(c.Marks) == seacastgo.WritePush {
			d.pushes[m][c.Index].Add(1)
		}
	}
}

// popHook is node i's WriterConfig.Popped: it counts the fate of each push of the node's own message's chunk (k is a
// chunk's message, -1 for none, and pub a message's publisher). It runs under the writer's lock, so it only counts.
func (d *smallSGWoofDiag) popHook(i int, k func(seacast.GroupID) int, pub func(int) int) func(seacast.End, seacast.EntryItem,
	seacast.PopFate, time.Duration) {
	return func(_ seacast.End, it seacast.EntryItem, fate seacast.PopFate, _ time.Duration) {
		c, ok := it.Msg.(seacast.Chunk)
		if !ok || seacastgo.WriteKind(it.Marks) != seacastgo.WritePush {
			return
		}
		if m := k(c.Group); m >= 0 && pub(m) == i && fate >= 0 && int(fate) < smallSGWoofPopFates {
			d.pops[fate].Add(1)
		}
	}
}

// smallSGWoofPushTally is the published messages' pushes by their publishers: the messages, their chunks, the pushes,
// and the chunks by their pushes, none, one, two and more than two; and the chunks pushed fewer than twice, the
// fewest and the most in a message, and by index over the messages.
type smallSGWoofPushTally struct {
	msgs, chunks, pushes int
	by                   [4]int
	shortMin, shortMax   int
	shortAt              [smallSGWoofChunks]int
}

// pushCounts is the published messages' push tally.
func (d *smallSGWoofDiag) pushCounts() smallSGWoofPushTally {
	var t smallSGWoofPushTally
	for k := range d.published {
		if !d.published[k].Load() {
			continue
		}
		short := 0
		for x := range d.pushes[k] {
			c := int(d.pushes[k][x].Load())
			t.chunks++
			t.pushes += c
			t.by[min(c, 3)]++
			if c < 2 {
				short++
				t.shortAt[x]++
			}
		}
		if t.msgs == 0 || short < t.shortMin {
			t.shortMin = short
		}
		t.shortMax = max(t.shortMax, short)
		t.msgs++
	}
	return t
}

// shortIndices is the indices pushed fewer than twice, each with the messages it was so in, the most first (then by
// index), at most eight, and how many more.
func (t smallSGWoofPushTally) shortIndices() string {
	var xs []int
	for x, n := range t.shortAt {
		if n > 0 {
			xs = append(xs, x)
		}
	}
	slices.SortStableFunc(xs, func(a, b int) int { return t.shortAt[b] - t.shortAt[a] })
	var parts []string
	for _, x := range xs[:min(len(xs), 8)] {
		parts = append(parts, fmt.Sprintf("%d in %d", x, t.shortAt[x]))
	}
	if len(parts) == 0 {
		return "none"
	}
	if len(xs) > 8 {
		parts = append(parts, fmt.Sprintf("%d more indices", len(xs)-8))
	}
	return strings.Join(parts, ", ")
}

// messageOf is group g's message, -1 for a group of none.
func (sg *smallSG) messageOf(g seacast.GroupID) int {
	if k, ok := sg.groupOf[g]; ok {
		return k
	}
	return -1
}

// woofSetup is the WOOF arm's settings for the cell's setup lines; "" without SMSG_SG_WOOF. Without the timings it is
// network 3's line, word for word (TestSmallSGWoofSetup). Under SMSG_WOOF_ENGINE it is the engine's settings.
func (sg *smallSG) woofSetup() string {
	if sg.sk != nil {
		return sg.sk.setupLine()
	}
	if sg.woof == nil {
		return ""
	}
	push, delay := "no other node pushing (R_NODE 0)", ""
	if p := sg.woof.times.push; p > 0 {
		push = fmt.Sprintf("each relay's push of a chunk it forwards to 2 peers (R_NODE 2) within %v of its first chunk of "+
			"the group, and offers after (PUSH_PHASE, SMSG_SG_WOOF_PUSH_PHASE_MS)", p)
	}
	if d := sg.woof.times.delay; d > 0 {
		delay = fmt.Sprintf(", no ask before %v from when the node learned of the group (REQUEST_DELAY, "+
			"SMSG_SG_WOOF_REQUEST_DELAY_MS)", d)
	}
	return fmt.Sprintf("seacast-go configured as WOOF (SMSG_SG_WOOF; seacast-rs's TypeParams::woof, EIP-8529): the aggregates alone "+
		"on the binding, no relations (every topic peer joined and told of each chunk), the source's push to 2 peers with "+
		"offers at publish, %s, one ask per peer and group with refill, rarest first%s, ask window = "+
		"promise %v (500 ms + 16 us x %d B: MAX_STARK_PROOF_SIZE / 64, the chunk ceiling pq-silver gives TypeParams::woof; the "+
		"cell's largest chunk carries %d B), no parking, gossip retransmission 1, no serve limit, no IHAVE limits, push ties by "+
		"a hash of chunk and peer, the writer's send_once; pq-silver's claim and rule as on the aggregates' arm; "+
		"SEGMENT_IWANT_DISCIPLINE_MS, SEGMENT_IHAVE_PARK_PROMISE_MS, SEGMENT_IHAVE_PARK_TTL_MS and SEGMENT_MAX_IHAVE_MESSAGES "+
		"don't act on seacast-go's nodes", push, delay, sg.woof.window, smallSGWoofChunkCeiling, sg.woofChunkBytes)
}

// woofCounts is the WOOF arm's counts since setup, over every node, for the slot's seacast-go line: its node counters,
// its own checks (smallSGWoofDiag), the publishers' pushes by chunk, with the chunks short of two by group and index,
// the pushes dropped at the pop or unpushed, and the drops over every write, and the relinks.
func (sg *smallSG) woofCounts(t cell.TB) string {
	t.Helper()
	relinks, most := sg.woofRelinks()
	return woofLine(sg.woof, func(name string) int64 { return sg.cp.Total(t, name) }, relinks, most)
}

// woofLine is woofCounts' line from the arm's checks d, the node counters by name (total), and the relinks. With
// network 2's timings (d.times) it ends with their counts: the forwards past a relay's push phase, which push nothing
// (PushPhaseOver), the offers kept unasked within the request delay (StartDeferred), and the delays ended with an ask of
// the group's ledger (StartEnded). With a push phase the relays push too, and seacast-go's Unpushed counts every node's
// pushes taken back, theirs included: the line says so, and doesn't count the sources' pushes left planned, which it
// would take from Unpushed.
func woofLine(d *smallSGWoofDiag, total func(string) int64, relinks, most int) string {
	pt := d.pushCounts()
	kept, cancelled := d.pops[seacast.PopKept].Load(), d.pops[seacast.PopCancelled].Load()
	sentOnce, projected := d.pops[seacast.PopSentOnce].Load(), d.pops[seacast.PopProjected].Load()
	plan, unpushed := total("SourcePlan"), total("Unpushed")
	unpushedText, leftText := fmt.Sprint(unpushed), fmt.Sprint(plan-kept-cancelled-sentOnce-projected-unpushed)
	if d.times.push > 0 {
		unpushedText += ", the relays' pushes included"
		leftText = "not counted with the relays pushing"
	}
	outside, timed := "", ""
	if n := d.outside.Load(); n > 0 {
		outside = fmt.Sprintf("; chunk or ask indices outside the shape %d", n)
	}
	if d.times.set() {
		timed = fmt.Sprintf("; network 2's timings: forwards past the push phase %d; offers deferred within the request "+
			"delay %d, delays ended %d", total("PushPhaseOver"), total("StartDeferred"), total("StartEnded"))
	}
	return fmt.Sprintf("WOOF counts: one-ask held %d, freed %d; retries %d, deferred %d; promises broken %d; last resorts %d; "+
		"send_once drops %d; chunks written again to a peer %d; asks naming more than one index %d%s; "+
		"the sources' pushes %d (the plan's %d; 2 x 64 x the published groups %d) over %d chunks of %d published groups, "+
		"the chunks pushed twice %d, once %d, "+
		"never %d, more than twice %d; the chunks pushed fewer than twice, a group's fewest %d and most %d, by index (index "+
		"in groups) %s; the sources' pushes at the writer's pop: kept %d, cancelled %d, sent once %d, projected %d; taken "+
		"back unwritten (refused at the driver's queue to the peer, or retired with its link: seacast-go's Unpushed) %s; "+
		"left at the snapshot (exact accounting needs both 0): planned and neither popped nor taken back (still queued, "+
		"or discarded with an expired group) %s, popped as kept and not reported written %d; drops over every write: the writer's "+
		"Cancel %d, send_once %d, expired %d; relinks at most %d (link notices past each peer's first; most at a node %d)%s",
		total("OneAskHeld"), total("OneAskFreed"), total("Retry"), total("RetryDeferred"), total("PromiseBroken"),
		total("LastResort"), total("SentOnce"), d.again.Load(), d.multi.Load(), outside, pt.pushes, plan,
		smallSGWoofChunks*2*pt.msgs, pt.chunks, pt.msgs, pt.by[2], pt.by[1], pt.by[0], pt.by[3], pt.shortMin, pt.shortMax,
		pt.shortIndices(), kept, cancelled, sentOnce, projected, unpushedText, leftText, kept-int64(pt.pushes), total("Cancelled"), total("SentOnce"), total("ExpiredDiscard"), relinks, most, timed)
}

// woofRelinks is the relinks over every node, as their aggregates' types count them (smallSGAggregate.relinks), and
// the most at one node.
func (sg *smallSG) woofRelinks() (sum, most int) {
	for _, a := range sg.aggs {
		r := a.relinks()
		sum, most = sum+r, max(most, r)
	}
	return sum, most
}
