// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package seacastgo

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/gossipsub"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/wire"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
	gw "github.com/sukunrt/go-waggle/waggle"
)

// The payload on seacast-go's path: each node runs seacast-go's node through its gossipsub binding, attached to the
// node's router with the router hooks, and the binding claims the payload's topic. The phase matcher excludes the
// topic, so the phase path never runs it, and the fork's own SEACAST is not installed (the fork: the research branch
// Wavetank grew in, CHANGELOG.md's v0.1.0). The type sits at the fork's v2 setting (seacastGoType below lists its
// values), and the node at the same settings where seacast-go has them, at the gossipsub path's of payload-repair's
// production node where it has no counterpart in the fork.

// seacastGoKnob is SEGMENT_SEACASTGO_PAYLOAD, read once: 1 puts the payload on seacast-go's path; unset, the payload
// runs as before. Any other value is an error.
var seacastGoKnob = sync.OnceValues(func() (bool, error) {
	switch v := scenario.Getenv("SEGMENT_SEACASTGO_PAYLOAD"); v {
	case "":
		return false, nil
	case "1":
		return true, nil
	default:
		return false, fmt.Errorf("bad SEGMENT_SEACASTGO_PAYLOAD %q (want 1 or unset)", v)
	}
})

// PayloadOn is the arm's knobs, the cell failing on a bad value: SEGMENT_SEACASTGO_PAYLOAD=1, or
// SEGMENT_SEACASTGO_WAGGLE=1, which runs the arm on the Waggle binding (waggle.go).
func PayloadOn(t TB) bool {
	t.Helper()
	on, err := seacastGoKnob()
	if err != nil {
		t.Fatal(err)
	}
	onW, err := seacastGoWaggleKnob()
	if err != nil {
		t.Fatal(err)
	}
	return on || onW
}

// errSeacastGoUnattached is a node whose driver is not the router's hooks: the payload's topic would be no one's.
var errSeacastGoUnattached = errors.New("SEGMENT_SEACASTGO_PAYLOAD: seacast-go's payload type is not attached to the router")

// seacastGoTestUnattached is SEGMENT_TEST_SEACASTGO_UNATTACHED=1, test only: every node's driver is made and left
// unattached, so that a cell shows the arm fails with errSeacastGoUnattached rather than running the payload on
// another path.
func seacastGoTestUnattached() bool {
	return scenario.Getenv("SEGMENT_TEST_SEACASTGO_UNATTACHED") == "1"
}

// seacastGoRefused is the knobs the arm cannot run with. The fork's SEACAST payload is the other path for the same
// topic. Some act on every RPC in a node's queue, the hooks' included: v0.5's E, the IDONTWANT prune, the control
// coalescing, the dispatch credits. The rest need the HAVE options, which the arm leaves out (structuredIDOpts),
// or replace the publish, which the arm does through the binding.
var seacastGoRefused = []string{
	"SEGMENT_SEACAST_PAYLOAD", "SEGMENT_V05", "SEGMENT_IDW_PRUNE", "SEGMENT_CONTROL_COALESCE",
	"SEGMENT_DISPATCH_CREDITS", "SEGMENT_DISPATCH_CREDITS_SOURCE", "SEGMENT_RARITY_DRAIN",
	"SEGMENT_ORIGIN_HAVE", "SEGMENT_SRC_HAVE", "SEGMENT_LINK_DISCLOSE", "SEGMENT_GROUP_PUSH", "SEGMENT_HAVE_PROJECT",
	"SEGMENT_HAVE_PAIR_ORDER", "SEGMENT_HAVE_PREDICT_MS", "SEGMENT_REBUILT", "SEGMENT_GOSSIP_PACE_HOSE",
	"SEGMENT_WARMUP", "SEGMENT_SRC_STEM", "SEGMENT_SRC_ROUTES", "SEGMENT_SRC_STAGGER", "SEGMENT_PUBLISH_REPLAY",
	"SEGMENT_SRC_ADMIT", "SEGMENT_PUBLISH_MODE", "SEGMENT_SRC_PER_PEER",
}

// CheckCell refuses a cell the arm cannot run: not the phase arm's base, the column proxy, a pair, a
// knob of seacastGoRefused, a fault injection (SEGMENT_FAIL_*, the queue size apart), or signed messages, which the
// binding does not carry.
func CheckCell(t TB, armName string, das, pair bool) {
	t.Helper()
	if armName != "phase" {
		t.Fatalf("SEGMENT_SEACASTGO_PAYLOAD runs on the phase arm's base only (SEGMENT_ARMS=phase), not the %s arm", armName)
	}
	if das {
		t.Fatal("SEGMENT_SEACASTGO_PAYLOAD: the payload-only cell (run/pay.sh), not beside the columns")
	}
	if pair {
		t.Fatal("SEGMENT_SEACASTGO_PAYLOAD cannot run with SEGMENT_PAIR")
	}
	for _, k := range seacastGoRefused {
		if scenario.Getenv(k) != "" {
			t.Fatalf("SEGMENT_SEACASTGO_PAYLOAD cannot run with %s", k)
		}
	}
	for _, kv := range scenario.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(k, "SEGMENT_FAIL_") && k != "SEGMENT_FAIL_QUEUE_SIZE" {
			t.Fatalf("SEGMENT_SEACASTGO_PAYLOAD cannot run with %s: no fault runs on seacast-go's node", k)
		}
	}
	if scenario.Getenv("SEGMENT_NO_SIGN") == "" {
		t.Fatal("SEGMENT_SEACASTGO_PAYLOAD needs SEGMENT_NO_SIGN: the binding's chunks carry no signature (StrictNoSign, no author)")
	}
}

// The binding's chunk form for the harness's segments: the descriptor's content encoding (production's
// SegmentDescriptor.Encoding) and the data of one chunk of the writers' window (production's CHUNK_BYTES), its
// window in bytes the uplink's RTT_REF + TARGET, and WINDOW_TIMEOUT; the fork's retry slack past the ask window
// (phaseforward.go's offer table); the pace's default ticks per heartbeat.
const (
	EncodingRaw         = 0
	EncodingSnappy      = 1
	ChunkBytes          = 12000
	seacastGoWindowRTT  = 112*time.Millisecond + 20*time.Millisecond
	RoomTimeout         = 500 * time.Millisecond
	seacastGoRetrySlack = 5 * time.Millisecond
)

// seacastGoBeat is the node's heartbeat on gossipsub, as payload-repair's gossipsub node runs it: Waggle's without the
// relations' upkeep, since the router keeps the mesh.
var seacastGoBeat = []seacast.HeartbeatPhase{seacast.BeatLimits, seacast.BeatAge, seacast.BeatSweep, seacast.BeatGossip}

// Path is the cell's state for the payload on seacast-go's path: each message's group with its chunks as
// the binding carries them, every node's driver, the rules it counted, the chunks it wrote, and its completions.
type Path struct {
	n    int
	HB   time.Duration
	Pace int // paced gossip's ticks per heartbeat (SEGMENT_GOSSIP_PACE); 0 for none
	// env is what the arm takes from the cell besides its knobs (Env).
	env Env
	// Stripe makes every node a striping source (the binding's Stripe) under SEGMENT_A_PHASE_SRC_CONNS, as the
	// fork's v2 path widens a publisher's push candidates to every connected topic peer under it.
	Stripe bool
	// StripeIgnored says SEGMENT_A_PHASE_SRC_CONNS was set on the Waggle arm, which has no stripe.
	StripeIgnored bool
	// Waggle runs the arm on the Waggle binding (SEGMENT_SEACASTGO_WAGGLE), whose state w is.
	Waggle bool
	w      *seacastGoWaggle
	// Encoding is the descriptor's content encoding: snappy under SEGMENT_COMPRESS_FIRST.
	Encoding byte
	// ctx ends the nodes' beats and the subscriptions' drains at the cell's end (stop). It is made on its first use,
	// inside the cell's bubble, as every channel a cell's goroutines wait on must be.
	ctxOnce sync.Once
	ctx     context.Context
	cancel  context.CancelFunc
	drivers []seacastGoDriver
	// offersOnly marks the nodes whose publish pushes nothing and offers every chunk (a source push degree of 0
	// with Config.SourceOffersPublish): their publish admits no peer, and publish doesn't count that a failure.
	offersOnly []bool
	paceOnce   []sync.Once
	Ctrs       []seacastGoCounters
	// routerPath counts the payload's messages a subscription delivered: the router's own path ran them, which a
	// claimed topic never does.
	routerPath atomic.Int64

	mu     sync.Mutex
	groups map[seacast.GroupID]*seacastGoGroup
	byMsg  map[int]seacast.GroupID
	// written is, per node and peer, the chunks written to the peer since the current message's publish.
	written []map[peer.ID]*seacastGoWritten
	// writtenTo is, per receiving peer, the chunks any node wrote to it since the current message's publish; again
	// counts the writes of a chunk the peer had been written before, and their data bytes. Every write is read on both
	// bindings (the hooks' receipts; Waggle's read count), so this is the chunks a node read again, on either.
	writtenTo         map[peer.ID]map[ChunkKey]bool
	again, againBytes int64
	// The current message's publisher and publish, from publish; srcWrites is the publisher's chunks written since,
	// by kind (WriteKind) and by whether the peer had been written the chunk before (1) or not (0), and
	// srcLast each kind's last write.
	pubNode   int
	pubAt     time.Time
	srcWrites [WriteKinds][2]int64
	srcLast   [WriteKinds]time.Time
}

// The kinds of a chunk written, by its marks: a push (the node's own or a forward), an answer to an ask, a rebuilt
// chunk pushed as repair, anything else.
const (
	WritePush = iota
	WriteAnswer
	WriteRepair
	WriteOther
	WriteKinds
)

// WriteKind is the kind of a chunk written with marks.
func WriteKind(marks seacast.ChunkMarks) int {
	switch {
	case marks&seacast.MarkRepair != 0:
		return WriteRepair
	case marks&seacast.MarkSolicited != 0:
		return WriteAnswer
	case marks&seacast.MarkPush != 0:
		return WritePush
	}
	return WriteOther
}

// seacastGoDriver is a node's driver on either binding.
type seacastGoDriver interface {
	Do(ctx context.Context, f func(n *seacast.Node[peer.ID], now time.Time)) error
	Publish(ctx context.Context, in seacast.PublishInput) (seacast.PublishResult, error)
}

// seacastGoWrite is one chunk a node wrote to a peer, as either binding tells of it: its item's marks and its data
// bytes.
type seacastGoWrite struct {
	key   ChunkKey
	marks seacast.ChunkMarks
	bytes int
}

// seacastGoCounters is one node's count of each rule its node and its writer applied (Config.Counted).
type seacastGoCounters [seacast.Counters]atomic.Int64

// seacastGoWritten is the chunks written to one peer and their data bytes, all and the rebuilt ones (MarkRepair).
type seacastGoWritten struct {
	chunks, bytes, repair, repairBytes int64
}

// seacastGoGroup is message m's group: its chunks by index, K, the chunks' data on gossipsub summed and the v2
// path's frames summed, and when each node's node completed it (EvCompleted), with a channel closed then. The
// channels are made on their first use, under the path's lock, inside the cell's bubble (doneLocked): the first
// message's group is noted before the bubble starts.
type seacastGoGroup struct {
	m         int
	chunks    []seacast.Chunk
	need      int
	wireBytes int
	v2Bytes   int
	completed []time.Time
	done      []chan struct{}
	pubAt     time.Time // the publish
	pubNode   int       // the publisher
}

// TB is what the arm asks of the test that runs its cell: to fail it now (Fatal, Fatalf) or at its end
// (Errorf), and to report a failure at the caller's line (Helper). *testing.T has these methods.
type TB interface {
	Helper()
	Fatal(args ...any)
	Fatalf(format string, args ...any)
	Errorf(format string, args ...any)
}

// Env is what the arm takes from the cell besides its knobs, each read when the arm needs it: the gossipsub
// parameters, the mesh's seed (on Waggle only), the payload's topic, node i's instruments (nil when none run), the
// late-repair log (whether it runs, and its record of a rebuilt chunk's writes and of a queued one's end), and the
// chunk that one of the arm's messages carries, its descriptor in the given content encoding.
type Env struct {
	Params      func() pubsub.GossipSubParams
	Seed        func() uint64
	Topic       func() string
	Instruments func(i int) *trace.Instruments
	RepairLate  func() bool
	RepairWrite func(to peer.ID, n int, at time.Time)
	RepairPop   func(fate seacast.PopFate, n int, waited time.Duration)
	Chunk       func(msg []byte, encoding byte) (seacast.Chunk, error)
}

// New is the arm's path for n nodes, with what env gives and the arm's knobs as they are now.
func New(t TB, n int, env Env) *Path {
	t.Helper()
	p := &Path{n: n, env: env, HB: env.Params().HeartbeatInterval, drivers: make([]seacastGoDriver, n),
		offersOnly: make([]bool, n), paceOnce: make([]sync.Once, n), Ctrs: make([]seacastGoCounters, n),
		groups: map[seacast.GroupID]*seacastGoGroup{}, byMsg: map[int]seacast.GroupID{}}
	if v := scenario.Getenv("SEGMENT_GOSSIP_PACE"); v != "" {
		k, err := strconv.Atoi(v)
		if err != nil || k < 1 {
			t.Fatalf("bad SEGMENT_GOSSIP_PACE %q (want ticks per heartbeat >= 1)", v)
		}
		p.Pace = k
	}
	if scenario.Getenv("SEGMENT_COMPRESS_FIRST") != "" {
		p.Encoding = EncodingSnappy
	}
	p.Stripe = scenario.Getenv("SEGMENT_A_PHASE_SRC_CONNS") != ""
	if on, err := seacastGoWaggleKnob(); err == nil && on {
		// The gossipsub binding's Stripe has no counterpart on Waggle: the source pushes to its out-pushees, as the
		// devnets' Waggle node does, and the cell's stripe line says SEGMENT_A_PHASE_SRC_CONNS went unused.
		p.Waggle, p.StripeIgnored, p.Stripe = true, p.Stripe, false
		p.w = &seacastGoWaggle{cfgs: make([]waggle.Config, n), ws: make([]*gw.Waggle, n), born: make([]time.Time, n), seed: env.Seed(),
			bindings: make([]*waggle.Binding, n), stops: make([]func(), n), seen: make([]map[ChunkKey]bool, n),
			reads: map[seacast.GroupID]*seacastGoReads{}}
		for i := range n {
			p.w.seen[i] = map[ChunkKey]bool{}
		}
	}
	return p
}

// context is the path's context, made on its first use.
func (p *Path) context() context.Context {
	p.ctxOnce.Do(func() { p.ctx, p.cancel = context.WithCancel(context.Background()) })
	return p.ctx
}

// Stop ends the nodes' beats and the subscriptions' drains, and on Waggle the bindings and go-waggle.
func (p *Path) Stop() {
	p.context()
	p.cancel()
	if p.Waggle {
		p.stopWaggle()
	}
}

// doneLocked is the channel closed when node i completes g, made on its first use; p.mu is held.
func (g *seacastGoGroup) doneLocked(i int) chan struct{} {
	if g.done[i] == nil {
		g.done[i] = make(chan struct{})
	}
	return g.done[i]
}

// Note records message m's group from its arm's messages msgs, chunk i at place i as the binding's publish takes
// them, and starts the writes' record afresh: the horizon reads the message's own. need is how many of the messages
// complete a node, and v2Bytes their frames summed on the fork's v2 path.
func (p *Path) Note(t TB, m, need, v2Bytes int, msgs [][]byte) {
	t.Helper()
	g := &seacastGoGroup{m: m, need: need, v2Bytes: v2Bytes,
		completed: make([]time.Time, p.n), done: make([]chan struct{}, p.n)}
	for i, b := range msgs {
		c, err := p.env.Chunk(b, p.Encoding)
		if err != nil {
			t.Fatalf("SEGMENT_SEACASTGO_PAYLOAD: message %d's chunk %d: %v", m, i, err)
		}
		if c.Index != uint32(i) { // lint:ignore uintcast -- an index below 256.
			t.Fatalf("SEGMENT_SEACASTGO_PAYLOAD: message %d's chunk at place %d has index %d", m, i, c.Index)
		}
		if len(g.chunks) > 0 && c.Group != g.chunks[0].Group {
			t.Fatalf("SEGMENT_SEACASTGO_PAYLOAD: message %d's chunks name two groups", m)
		}
		enc, err := wire.Encode(c)
		if err != nil {
			t.Fatalf("SEGMENT_SEACASTGO_PAYLOAD: message %d's chunk %d does not encode: %v", m, i, err)
		}
		g.wireBytes += len(enc) - 1 // the binding's message data: the encoding less its kind byte
		g.chunks = append(g.chunks, c)
	}
	if len(g.chunks) == 0 {
		t.Fatalf("SEGMENT_SEACASTGO_PAYLOAD: message %d has no chunks (the segmented arm)", m)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.groups[g.chunks[0].Group] = g
	p.byMsg[m] = g.chunks[0].Group
	p.written = make([]map[peer.ID]*seacastGoWritten, p.n)
	for i := range p.written {
		p.written[i] = map[peer.ID]*seacastGoWritten{}
	}
	p.writtenTo, p.again, p.againBytes = map[peer.ID]map[ChunkKey]bool{}, 0, 0
	p.pubAt, p.srcWrites, p.srcLast = time.Time{}, [WriteKinds][2]int64{}, [WriteKinds]time.Time{}
}

// group is g's record, nil before its message is noted.
func (p *Path) group(g seacast.GroupID) *seacastGoGroup {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.groups[g]
}

// WindowChunks is seacast-lite.md §7.1's W for an uplink of bps, in chunks of ChunkBytes: what the uplink
// sends in RTT_REF + TARGET, as payload-repair's Window (69 at 50 Mbps).
func WindowChunks(bps int) int {
	return int(math.Ceil(float64(bps) / 8 * seacastGoRoomRTT().Seconds() / ChunkBytes))
}

// seacastGoRoomRTT is the round trip the writer room is sized for: seacastGoWindowRTT, or SEGMENT_SG_ROOM_RTT_MS=<ms>
// when set, to measure how much data a smaller room keeps in the writer's queue, where the cancel still reaches it.
func seacastGoRoomRTT() time.Duration {
	if ms, err := strconv.Atoi(scenario.Getenv("SEGMENT_SG_ROOM_RTT_MS")); err == nil && ms > 0 {
		return time.Duration(ms) * time.Millisecond
	}
	return seacastGoWindowRTT
}

// RoomLine says the hose is off and what holds the hooks' data back instead: each node's writer room, as the
// hose's static line gives its windows (node 0, then the relays' range).
func RoomLine(uplinks []int) string {
	if len(uplinks) == 0 {
		return "hose off (SEGMENT_SEACASTGO_PAYLOAD): no nodes"
	}
	lo, hi := math.MaxInt, 0
	for _, u := range uplinks[1:] {
		lo, hi = min(lo, WindowChunks(u)), max(hi, WindowChunks(u))
	}
	if lo > hi {
		lo = 0
	}
	return fmt.Sprintf("hose off (SEGMENT_SEACASTGO_PAYLOAD): seacast-go's writer room instead, round trip %v over %d-byte chunks: node 0 %d chunks, relays %d..%d, timeout %v",
		seacastGoRoomRTT(), ChunkBytes, WindowChunks(uplinks[0]), lo, hi, RoomTimeout)
}

// NodeConfig is node i's settings at push degree r: the fork's v2 values where seacast-go has the setting, and
// payload-repair's gossipsub node's for the rest (WaggleNodeConfig with JoinPush). The router keeps the mesh, which
// is the node's relations (the binding sets Relations off, JoinedByLink and KeepAsked on). Unlike the fork, a node
// doesn't push the chunks a decode rebuilds unless SEGMENT_SG_REPAIR_PUSH=1 (seacastGoPullKnobs).
func (p *Path) NodeConfig(i, r, bps int) seacast.Config {
	pp := p.env.Params()
	maxIHave := 4096 // phasePubsubOptsMatch's raise, which the fork's v2 cells run with
	if v, err := strconv.Atoi(scenario.Getenv("SEGMENT_MAX_IHAVE_MESSAGES")); err == nil && v >= 1 {
		maxIHave = v
	}
	window := scenario.Millis("SEGMENT_IWANT_DISCIPLINE_MS", 200*time.Millisecond)
	holdTTL := pp.HistoryLength + 1
	if p.HB > 0 {
		holdTTL = max(int(pubsub.TimeCacheDuration/p.HB)+1, holdTTL)
	}
	ctrs := &p.Ctrs[i]
	cfg := seacast.Config{
		Duty:                    seacast.DutyForward,
		RNode:                   r,
		SourceR:                 r,
		JoinPush:                true,
		Paced:                   true,
		AskOnOffer:              true,
		Retry:                   true,
		LastResort:              true,
		IHaveLimits:             true,
		MaxIHaveMessages:        maxIHave,
		MaxIHaveLength:          pp.MaxIHaveLength,
		Retransmissions:         pp.GossipRetransmission,
		Gossip:                  true,
		DLazy:                   pp.Dlazy,
		GossipFactor:            pp.GossipFactor,
		GossipWindows:           pp.HistoryGossip,
		PacedGossip:             p.Pace > 0,
		GossipOneEntry:          true,
		PaceSkipHeld:            true,
		PendingPerPeer:          seacastPendingPerPeer,
		LiveWindow:              seacastLiveWindow,
		HaveTTL:                 pp.IDontWantMessageTTL,
		HoldTTL:                 holdTTL,
		PushTTL:                 pp.HistoryLength,
		HostHeartbeat:           true,
		SenderInForward:         true,
		OwnFirst:                true,
		AckByHolding:            true,
		OutstandingBeforeParked: true,
		DiscardHoldings:         true,
		OfferGroupsPerPeer:      64,
		OfferTTL:                30 * time.Second,
		Window:                  window,
		RetrySlack:              seacastGoRetrySlack,
		Promise:                 scenario.Millis("SEGMENT_IHAVE_PARK_PROMISE_MS", window*3/4),
		ParkTTL:                 scenario.Millis("SEGMENT_IHAVE_PARK_TTL_MS", 30*time.Second),
		Heartbeat:               p.HB,
		DropTombstones:          true,
		Counted:                 func(c seacast.Counter) { ctrs[c].Add(1) },
	}
	seacastGoPullKnobs(&cfg, bps)
	return cfg
}

// seacastGoPullKnobs applies optional pull rules, each off unless its variable is set:
// SEGMENT_SG_ONE_ASK=1 keeps one ask of a group open at each peer (Config.OneAskPerPeer);
// SEGMENT_SG_ASK_CAP_H=<h> caps a group's new asks at K + h (Config.AskCap); SEGMENT_SG_SRC_OFFERS_PUBLISH=1 has the
// source offer its unpushed chunks at publish (Config.SourceOffersPublish). A node announces the chunks a decode
// rebuilds and serves them when asked, but doesn't push them (PushRebuilt off, payload-repair's announce-only repair);
// SEGMENT_SG_REPAIR_PUSH=1 pushes them to its peers short of the threshold (Config.PushRebuilt, seacast.md §4.6), and
// SEGMENT_SG_NO_REPAIR_PUSH=1, which earlier cells set when the push was the default, keeps it off over that;
// SEGMENT_SG_WINDOW_REF_MBPS=<ref> stretches the ask window of a node whose uplink bps is below ref Mbps by ref / its
// uplink, the promise left as set (spec §4.13's scaled window); SEGMENT_SG_CANCEL_CLAIMED=1 has the writer cancel every
// chunk queued to a peer whose holding claims the whole group (Config.CancelClaimed); SEGMENT_SG_SOURCE_R=<r> is the
// source's own push degree (Config.SourceR), so a source can push each chunk to r peers while the other nodes push at
// SEGMENT_A_PHASE_R, which may be 0 (announce and pull). A source at r 0 admits its publish to no peer; with
// SEGMENT_SG_SRC_OFFERS_PUBLISH=1 it offers every chunk instead, and publish accepts that (Path.offersOnly).
// SEGMENT_SG_SOURCE_POOL_LINKS=1 has a source with its own relations (the Waggle arm) offer to every link, a source's
// choice (Config.SourcePoolLinks), where by default it offers to its out-pushees (seacast.md §4.7's source_pool).
// SEGMENT_SG_SOURCE_OWES_REFUSED=1 has a source owe each chosen push its queue refuses as an offer to that peer,
// inside its pool or not (Config.SourceOwesRefused), where by default a striping source forgets one outside the pool.
// SEGMENT_SG_OFFER_GROUPS=<n> is the most groups whose offers a node keeps per peer (Config.OfferGroupsPerPeer): unset,
// nodeConfig's 64; 0, no bound. seacast-go counts only the groups not yet bound to an installed block, those whose
// gate is shut, as the spec's MAX_PENDING_GROUPS does (seacast-lite.md §8.2), and keeps every offer of a group whose
// gate is open. Every type of Wavetank's arms is authenticable at once, so the bound never refuses an offer here.
func seacastGoPullKnobs(cfg *seacast.Config, bps int) {
	if n, err := strconv.Atoi(scenario.Getenv("SEGMENT_SG_OFFER_GROUPS")); err == nil && n >= 0 {
		cfg.OfferGroupsPerPeer = n
	}
	if r, err := strconv.Atoi(scenario.Getenv("SEGMENT_SG_SOURCE_R")); err == nil && r > 0 {
		cfg.SourceR = r
	}
	cfg.OneAskPerPeer = scenario.Getenv("SEGMENT_SG_ONE_ASK") == "1"
	if h, err := strconv.Atoi(scenario.Getenv("SEGMENT_SG_ASK_CAP_H")); err == nil && h >= 0 {
		cfg.AskCap, cfg.AskCapH = true, h
	}
	cfg.SourceOffersPublish = scenario.Getenv("SEGMENT_SG_SRC_OFFERS_PUBLISH") == "1"
	cfg.CancelClaimed = scenario.Getenv("SEGMENT_SG_CANCEL_CLAIMED") == "1"
	cfg.SourcePoolLinks = scenario.Getenv("SEGMENT_SG_SOURCE_POOL_LINKS") == "1"
	cfg.SourceOwesRefused = scenario.Getenv("SEGMENT_SG_SOURCE_OWES_REFUSED") == "1"
	cfg.PushRebuilt = scenario.Getenv("SEGMENT_SG_REPAIR_PUSH") == "1" && scenario.Getenv("SEGMENT_SG_NO_REPAIR_PUSH") != "1"
	if ref, err := strconv.Atoi(scenario.Getenv("SEGMENT_SG_WINDOW_REF_MBPS")); err == nil && ref > 0 && bps > 0 {
		if refBps := ref * simlibp2p.OneMbps; bps < refBps {
			cfg.Window = time.Duration(int64(cfg.Window) * int64(refBps) / int64(bps))
		}
	}
}

// PullLine says which of seacastGoPullKnobs' rules ran and what they counted over the run.
func (p *Path) PullLine(t TB) string {
	t.Helper()
	var cfg seacast.Config
	seacastGoPullKnobs(&cfg, 0)
	cfg.Window = scenario.Millis("SEGMENT_IWANT_DISCIPLINE_MS", 200*time.Millisecond) // as nodeConfig, before any stretch
	cfg.Promise = scenario.Millis("SEGMENT_IHAVE_PARK_PROMISE_MS", cfg.Window*3/4)
	groups := "" // said only when set, so that a run without it keeps its line
	if scenario.Getenv("SEGMENT_SG_OFFER_GROUPS") != "" {
		groups = fmt.Sprintf("offer groups per peer %d (SEGMENT_SG_OFFER_GROUPS, 0 no bound); ", cfg.OfferGroupsPerPeer)
	}
	if cfg.SourceOwesRefused {
		groups += "source owes refused pushes true (SEGMENT_SG_SOURCE_OWES_REFUSED); "
	}
	return groups + fmt.Sprintf("seacast-go pull rules: one ask per peer %v, ask cap %v (h %d), source offers at publish %v, "+
		"push rebuilt %v, window reference %q Mbps, cancel claimed %v, source r %d, ask window %v, promise %v, source pool links %v; one-ask held %d, freed %d; "+
		"ask cap held %d, refilled %d; retries %d, promises broken %d, last resorts %d",
		cfg.OneAskPerPeer, cfg.AskCap, cfg.AskCapH, cfg.SourceOffersPublish, cfg.PushRebuilt, scenario.Getenv("SEGMENT_SG_WINDOW_REF_MBPS"),
		cfg.CancelClaimed, cfg.SourceR, cfg.Window, cfg.Promise, cfg.SourcePoolLinks, p.Total(t, "OneAskHeld"), p.Total(t, "OneAskFreed"), p.Total(t, "AskCapHeld"), p.Total(t, "AskCapRefill"),
		p.Total(t, "Retry"), p.Total(t, "PromiseBroken"), p.Total(t, "LastResort"))
}

// seacastPendingPerPeer and seacastLiveWindow are the bounds the node's config takes: the values SEACAST's own path
// took in the simulator's earlier pubsub fork (64 pending asks per peer, a live window of 2 groups), so that the move
// compares like with like.
const (
	seacastPendingPerPeer = 64
	seacastLiveWindow     = 2
)

// Opts makes node i's driver at push degree r, with uplink bps, and attaches it to the router as its hooks.
func (p *Path) Opts(i, r, bps int) []pubsub.Option {
	T := &seacastGoType{p: p}
	ctrs := &p.Ctrs[i]
	var popped func(seacast.End, seacast.EntryItem, seacast.PopFate, time.Duration)
	if p.env.RepairLate() {
		popped = func(_ seacast.End, it seacast.EntryItem, fate seacast.PopFate, waited time.Duration) {
			if it.Marks&seacast.MarkRepair != 0 {
				p.env.RepairPop(fate, 1, waited)
			}
		}
	}
	cfg := p.NodeConfig(i, r, bps)
	p.offersOnly[i] = cfg.SourceOffersPublish && cfg.SourceR == 0 && cfg.RNode == 0 // Publish's r: SourceR, else RNode
	// The writer as payload-repair's gossipsub node sets it, the projection at the fork's v2 fan-in: the fork reads the
	// type's ProjectFanIn of zero as one (seacast_project.go).
	wc := seacast.WriterConfig{Cancel: true, Pick: seacast.PickRarest, Project: true, FanIn: 1, Need: T.Threshold,
		Counted: func(c seacast.Counter) { ctrs[c].Add(1) }, Popped: popped}
	if p.Waggle {
		// SEGMENT_SEACASTGO_WAGGLE: the router runs no hooks; setup starts the binding on the host. The router is made
		// now, and its heartbeat's grid starts here (waggleFirstBeat).
		p.w.born[i] = time.Now()
		p.waggleOpts(i, cfg, wc, bps)
		return nil
	}
	d := gossipsub.New(gossipsub.Config{
		Node:        cfg,
		Writer:      wc,
		Registry:    seacastGoRegistry{T},
		Topics:      map[seacast.TypeID]string{seacast.TypePayload: p.env.Topic()},
		KeyType:     seacast.TypePayload,
		RoomBytes:   WindowChunks(bps) * ChunkBytes,
		RoomTimeout: RoomTimeout,
		Events:      func(e seacast.NodeEvent) { p.event(i, e) },
		Written: func(to peer.ID, cs []gossipsub.WrittenChunk) {
			ws := make([]seacastGoWrite, len(cs))
			for k, c := range cs {
				ws[k] = seacastGoWrite{key: ChunkKey{c.Group, c.Index}, marks: c.Marks, bytes: c.Bytes}
			}
			p.wrote(i, to, ws)
		},
		Decode: true,
		Stripe: p.Stripe,
	})
	p.drivers[i] = d
	if seacastGoTestUnattached() {
		return nil
	}
	h := &seacastGoHooks{Driver: d, p: p, i: i, in: p.env.Instruments(i)}
	if h.in != nil {
		h.in.HookedBy(d.Claims)
	}
	return []pubsub.Option{pubsub.WithRouterHooks(h)}
}

// event records a node's completion of a group (check_completion's EvCompleted), on its router's loop.
func (p *Path) event(i int, e seacast.NodeEvent) {
	if e.Kind != seacast.EventGroup || e.Event != seacast.EvCompleted {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	g := p.groups[e.Group]
	if g == nil || !g.completed[i].IsZero() {
		return
	}
	g.completed[i] = time.Now()
	close(g.doneLocked(i))
}

// wrote records the chunks a write of node i to peer to carried, on node i's router's loop, or on Waggle on its link's
// writer.
func (p *Path) wrote(i int, to peer.ID, cs []seacastGoWrite) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.written == nil {
		return
	}
	w := p.written[i][to]
	if w == nil {
		w = &seacastGoWritten{}
		p.written[i][to] = w
	}
	seen := p.writtenTo[to]
	if seen == nil {
		seen = map[ChunkKey]bool{}
		p.writtenTo[to] = seen
	}
	src, now := i == p.pubNode && !p.pubAt.IsZero(), time.Now()
	rebuilt := 0
	for _, c := range cs {
		w.chunks++
		w.bytes += int64(c.bytes)
		again := seen[c.key]
		if again {
			p.again++
			p.againBytes += int64(c.bytes)
		}
		seen[c.key] = true
		if src {
			k, a := WriteKind(c.marks), 0
			if again {
				a = 1
			}
			p.srcWrites[k][a]++
			p.srcLast[k] = now
		}
		if c.marks&seacast.MarkRepair != 0 {
			w.repair++
			w.repairBytes += int64(c.bytes)
			rebuilt++
		}
	}
	if rebuilt > 0 && p.env.RepairLate() {
		p.env.RepairWrite(to, rebuilt, time.Now())
	}
}

// RepairTo is the rebuilt chunks node i wrote to each peer since the message's publish, and their data bytes: the
// horizon's repair line reads them beside the fork's (OutboundStat.RepairFrames, RepairBytes).
func (p *Path) RepairTo(i int) map[peer.ID][2]int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.written == nil {
		return nil
	}
	out := make(map[peer.ID][2]int64, len(p.written[i]))
	for to, w := range p.written[i] {
		if w.repair > 0 {
			out[to] = [2]int64{w.repair, w.repairBytes}
		}
	}
	return out
}

// beat runs node i's heartbeat on its router's: called from the router's heartbeat, on its loop, where Do must not be
// called, so the node's beat goes through Do from a goroutine of its own. From the first beat, paced gossip ticks
// every heartbeat over the pace, as the router's own does.
func (p *Path) beat(i int, d *gossipsub.Driver) {
	go func() {
		_ = d.Do(p.context(), func(n *seacast.Node[peer.ID], now time.Time) {
			for _, phase := range seacastGoBeat {
				n.Heartbeat(now, phase)
			}
		})
	}()
	if p.Pace > 0 {
		p.paceOnce[i].Do(func() { go p.paceLoop(d) })
	}
}

// paceLoop is the paced gossip's tick (BeatPace) until the cell ends or the router stops.
func (p *Path) paceLoop(d *gossipsub.Driver) {
	ctx := p.context()
	tick := time.NewTicker(p.HB / time.Duration(p.Pace))
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		err := d.Do(ctx, func(n *seacast.Node[peer.ID], now time.Time) { n.Heartbeat(now, seacast.BeatPace) })
		if err != nil {
			return
		}
	}
}

// Setup checks that every node's driver is its router's hooks, and drains every node's subscription to the topic,
// counting what it delivers: a claimed topic's messages go to the hooks, never to a subscription. The subscriptions
// stay, so that the binding takes each peer's subscription as its JOIN.
func (p *Path) Setup(t TB, nw *network.Network, subs []*pubsub.Subscription) {
	t.Helper()
	ctx := p.context()
	if p.Waggle {
		// SEGMENT_SEACASTGO_WAGGLE: the bindings start here, on the hosts, with their links up both ways.
		p.setupWaggle(t, nw)
	}
	for i, d := range p.drivers {
		if d == nil {
			t.Fatalf("%v (node %d has no driver)", errSeacastGoUnattached, i)
		}
		err := d.Do(ctx, func(*seacast.Node[peer.ID], time.Time) {})
		if errors.Is(err, gossipsub.ErrNotAttached) {
			t.Fatalf("%v (node %d)", errSeacastGoUnattached, i)
		}
		if err != nil {
			t.Fatalf("SEGMENT_SEACASTGO_PAYLOAD: node %d's driver: %v", i, err)
		}
	}
	for _, sub := range subs {
		go func() {
			for {
				if _, err := sub.Next(ctx); err != nil {
					return
				}
				p.routerPath.Add(1)
			}
		}()
	}
}

// Watch signals each node but the publisher once its node completes message m's group, at the completion's time.
func (p *Path) Watch(ctx context.Context, wg *sync.WaitGroup, m, pub int, start time.Time, signal func(int, time.Duration)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	g := p.groups[p.byMsg[m]]
	if g == nil {
		return // publish fails the cell
	}
	for i := range p.n {
		if i == pub {
			continue
		}
		done := g.doneLocked(i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case <-done:
				p.mu.Lock()
				at := g.completed[i]
				p.mu.Unlock()
				signal(i, at.Sub(start))
			case <-ctx.Done():
			}
		}()
	}
}

// Publish advances every node's slot to message m, as the driver advances the fork's routers (SeacastAdvanceSlot),
// and publishes the message's group at node pub through its driver.
func (p *Path) Publish(ctx context.Context, m, pub int) error {
	for i, d := range p.drivers {
		err := d.Do(ctx, func(n *seacast.Node[peer.ID], now time.Time) { n.AdvanceSlot(now, uint64(m)) }) // lint:ignore uintcast -- a small positive message number.
		if errors.Is(err, gossipsub.ErrNotAttached) {
			return fmt.Errorf("%w (node %d)", errSeacastGoUnattached, i)
		}
		if err != nil {
			return fmt.Errorf("SEGMENT_SEACASTGO_PAYLOAD: node %d's slot: %w", i, err)
		}
	}
	p.mu.Lock()
	g := p.groups[p.byMsg[m]]
	p.mu.Unlock()
	if g == nil {
		return fmt.Errorf("SEGMENT_SEACASTGO_PAYLOAD: message %d was never noted", m)
	}
	p.mu.Lock()
	p.pubNode, p.pubAt = pub, time.Now()
	g.pubNode, g.pubAt = pub, p.pubAt
	p.mu.Unlock()
	res, err := p.drivers[pub].Publish(ctx, seacast.PublishInput{Shards: g.chunks})
	if errors.Is(err, gossipsub.ErrNotAttached) {
		return fmt.Errorf("%w (the publisher, node %d)", errSeacastGoUnattached, pub)
	}
	if err != nil {
		return fmt.Errorf("SEGMENT_SEACASTGO_PAYLOAD: message %d's publish: %w", m, err)
	}
	if res.Refused {
		return fmt.Errorf("SEGMENT_SEACASTGO_PAYLOAD: message %d's publish refused (not one group's chunks by index)", m)
	}
	if res.PeersAdmitted == 0 && !p.offersOnly[pub] {
		return fmt.Errorf("SEGMENT_SEACASTGO_PAYLOAD: message %d's publish admitted to no peer", m)
	}
	return nil
}

// TakeHorizon reads, on Waggle, the links up and every node's relation at the horizon (takeWaggle): inside the cell,
// with every router up.
func (p *Path) TakeHorizon() {
	if p.Waggle {
		p.takeWaggle()
	}
}

// CounterIndex is each counter's index by its name.
var CounterIndex = sync.OnceValue(func() map[string]int {
	m := make(map[string]int, seacast.Counters)
	for c := range seacast.Counters {
		m[seacast.CounterName(seacast.Counter(c))] = c
	}
	return m
})

// Total is the counter named name summed over every node.
func (p *Path) Total(t TB, name string) int64 {
	t.Helper()
	c, ok := CounterIndex()[name]
	if !ok {
		t.Fatalf("seacast-go counts no %q", name)
	}
	var sum int64
	for i := range p.Ctrs {
		sum += p.Ctrs[i][c].Load()
	}
	return sum
}

// Lines are the path's counters over the run, the check that the payload ran on the path, and message m's chunks on
// the wire. The check: chunks accepted on the path, and no payload message delivered by the router's own path (the
// refused JOINs of the fork's v2 line, a topic some other path still claims); a decode at K rebuilds the N - K
// chunks not received meanwhile, so far fewer means something marked them held before the decode installed.
func (p *Path) Lines(t TB, m int) []string {
	t.Helper()
	accepted, refused := p.Total(t, "Accept"), p.routerPath.Load()
	if accepted == 0 || refused != 0 {
		t.Errorf("SEGMENT_SEACASTGO_PAYLOAD: accepted on the path %d (want some), refused JOINs %d (want 0): the payload did not run on seacast-go's path",
			accepted, refused)
	}
	p.mu.Lock()
	g := p.groups[p.byMsg[m]]
	completed := 0
	for _, grp := range p.groups {
		for _, at := range grp.completed {
			if !at.IsZero() {
				completed++
			}
		}
	}
	again, againBytes := p.again, p.againBytes
	srcW, srcLast, pubNode, pubAt := p.srcWrites, p.srcLast, p.pubNode, p.pubAt
	var chunks, bytes, repair, repairBytes int64
	for _, per := range p.written {
		for _, w := range per {
			chunks += w.chunks
			bytes += w.bytes
			repair += w.repair
			repairBytes += w.repairBytes
		}
	}
	p.mu.Unlock()
	n, k := 128, 64
	if g != nil {
		n, k = len(g.chunks), g.need
	}
	decodes, rebuilt := p.Total(t, "Decoded"), p.Total(t, "CellRebuilt")
	if decodes > 0 && 2*rebuilt < decodes*int64(n-k) {
		t.Errorf("SEGMENT_SEACASTGO_PAYLOAD: %d cells rebuilt over %d decodes (want at least half of %d each): the decodes were pre-empted",
			rebuilt, decodes, n-k)
	}
	// The hooks' receipts (one for every RPC the hooks queue with one, at its write or as its queue closes) are the
	// hook fork's contract, which its own tests check (TestHooksSend, TestRpcQueueCloseTellsReceipts); the harness
	// does not count them.
	out := []string{fmt.Sprintf("payload on seacast-go's path (SEGMENT_SEACASTGO_PAYLOAD=1): accepted %d, rejected %d, ignored %d, "+
		"refused JOINs %d (payload messages the router's own path delivered); JOINs by subscription %d, relations opened %d, "+
		"join pushes %d; forwards %d, offers %d, served %d (from store %d), holdings %d, duplicates acked %d, cancelled %d; "+
		"groups completed %d, decodes done %d failed %d, cells rebuilt %d, repair pushes %d",
		accepted, p.Total(t, "Rejected"), p.Total(t, "Ignored"), refused, p.Total(t, "Subscribed"), p.Total(t, "RelationOpened"),
		p.Total(t, "JoinPush"), p.Total(t, "Forward"), p.Total(t, "Offer"), p.Total(t, "Serve"), p.Total(t, "ServeStore"),
		p.Total(t, "Holding"), p.Total(t, "DupAcked"), p.Total(t, "Cancelled"), completed, decodes, p.Total(t, "DecodeFailed"),
		rebuilt, p.Total(t, "RepairPush"))}
	out = append(out, p.PullLine(t))
	if p.Waggle {
		out = append(out, p.waggleLines(t)...)
	}
	if g != nil {
		per := func(total, count int64) float64 {
			if count == 0 {
				return 0
			}
			return float64(total) / float64(count)
		}
		out = append(out, fmt.Sprintf("payload wire on seacast-go's path: chunks=%d need=%d data total=%d (%.1f a chunk), the v2 path's frames total=%d (%.1f a frame); "+
			"written since the publish %d chunks, %d data bytes (%.1f a chunk), of them rebuilt %d chunks, %d bytes",
			n, k, g.wireBytes, per(int64(g.wireBytes), int64(n)), g.v2Bytes, per(int64(g.v2Bytes), int64(n)),
			chunks, bytes, per(bytes, chunks), repair, repairBytes))
		out = append(out, fmt.Sprintf("seacast-go copies since the publish: written %d chunks, of them to a node written that chunk before %d (%d data bytes)",
			chunks, again, againBytes))
		after := func(at time.Time) string {
			if at.IsZero() || pubAt.IsZero() {
				return "-"
			}
			return at.Sub(pubAt).Round(time.Millisecond).String()
		}
		out = append(out, fmt.Sprintf("seacast-go source writes since the publish (node %d): pushes %d (to a node written it before %d), "+
			"answers %d (%d), repair %d (%d), other %d (%d); the last push %s, answer %s, repair %s after the publish",
			pubNode, srcW[WritePush][0]+srcW[WritePush][1], srcW[WritePush][1],
			srcW[WriteAnswer][0]+srcW[WriteAnswer][1], srcW[WriteAnswer][1],
			srcW[WriteRepair][0]+srcW[WriteRepair][1], srcW[WriteRepair][1],
			srcW[WriteOther][0]+srcW[WriteOther][1], srcW[WriteOther][1],
			after(srcLast[WritePush]), after(srcLast[WriteAnswer]), after(srcLast[WriteRepair])))
		if p.Waggle {
			out = append(out, p.waggleTimeline(m, g))
		}
	}
	return out
}

// seacastGoHooks is node i's driver as its router's hooks, the node's heartbeat on the router's.
type seacastGoHooks struct {
	*gossipsub.Driver
	p  *Path
	i  int
	in *trace.Instruments // the node's instruments, whose hooks these replace; nil without them
}

// Heartbeat runs the node's heartbeat at the router's, at the node's own phase (gossipsub.PaceOpts' initial delay).
func (h *seacastGoHooks) Heartbeat() {
	if h.in != nil {
		h.in.Beat()
	}
	h.Driver.Heartbeat()
	h.p.beat(h.i, h.Driver)
}

// Offers and Asks tell the node's instruments the IHAVEs and IWANTs that the driver handed back to the router.
func (h *seacastGoHooks) Offers(from peer.ID, ihave []*pubsubpb.ControlIHave) []*pubsubpb.ControlIHave {
	rest := h.Driver.Offers(from, ihave)
	if h.in != nil {
		h.in.OffersLeft(from, rest)
	}
	return rest
}

func (h *seacastGoHooks) Asks(from peer.ID, iwant []*pubsubpb.ControlIWant) []*pubsubpb.ControlIWant {
	rest := h.Driver.Asks(from, iwant)
	if h.in != nil {
		h.in.AsksLeft(from, rest)
	}
	return rest
}

// seacastGoRegistry is the node's one type, the payload's.
type seacastGoRegistry struct{ t *seacastGoType }

func (r seacastGoRegistry) Type(id seacast.TypeID) (seacast.ObjectType, bool) {
	if id != seacast.TypePayload {
		return nil, false
	}
	return r.t, true
}

// seacastGoType is the payload at the fork's v2 setting: N and K the arm's (128 and 64), level 1 accepting, its gate
// always open, its slot the message's number, and its decode an oracle that rebuilds the missing chunks from the
// published ones, at K and not later.
type seacastGoType struct{ p *Path }

var (
	_ seacast.ObjectType   = (*seacastGoType)(nil)
	_ seacast.Decoder      = (*seacastGoType)(nil)
	_ seacast.DecodePolicy = (*seacastGoType)(nil)
	_ seacast.Slotted      = (*seacastGoType)(nil)
)

// IndexCount is the group's N, Threshold its K; before the group is known, the arm's.
func (s *seacastGoType) IndexCount(g seacast.GroupID) int {
	if grp := s.p.group(g); grp != nil {
		return len(grp.chunks)
	}
	return 128
}

func (s *seacastGoType) Threshold(g seacast.GroupID) int {
	if grp := s.p.group(g); grp != nil {
		return grp.need
	}
	return 64
}

func (*seacastGoType) Verify(seacast.Chunk) seacast.Verdict { return seacast.VerdictAccept }

func (*seacastGoType) Authenticable(seacast.GroupID) bool { return true }

// SlotOf is the group's message number, the slot every node advances to at the message's publish.
func (s *seacastGoType) SlotOf(g seacast.GroupID) (uint64, bool) {
	grp := s.p.group(g)
	if grp == nil {
		return 0, false
	}
	return uint64(grp.m), true // lint:ignore uintcast -- a small positive message number.
}

// Decode rebuilds the group's chunks the node does not hold, as published: the oracle's decode needs K of them held,
// and its object is the message's number.
func (s *seacastGoType) Decode(g seacast.GroupID, held []seacast.IndexedChunk) func() seacast.DecodeResult {
	grp := s.p.group(g)
	have := make(map[uint32]bool, len(held))
	for _, c := range held {
		have[c.Index] = true
	}
	return func() seacast.DecodeResult {
		if grp == nil || len(have) < grp.need {
			return seacast.DecodeResult{Status: seacast.DecodeFailed}
		}
		var cells []seacast.IndexedChunk
		for i, c := range grp.chunks {
			if !have[uint32(i)] { // lint:ignore uintcast -- an index below 256.
				cells = append(cells, seacast.IndexedChunk{Index: uint32(i), Chunk: c}) // lint:ignore uintcast -- an index below 256.
			}
		}
		return seacast.DecodeResult{Status: seacast.DecodeDone, Cells: cells, Payload: grp.m}
	}
}

func (*seacastGoType) DecodeAtK(seacast.GroupID) bool { return true }

func (*seacastGoType) DecodeLater(seacast.GroupID) (time.Duration, bool) { return 0, false }
