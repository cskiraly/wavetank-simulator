// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

// Many small messages from many sources at once: attestation-sized messages (a few KB each),
// hundreds to thousands a slot, each from a publisher drawn over the network, all inside a short
// spread, on one topic whose members are every node. It is the workload of post-quantum
// attestations on one subnet, and the cell measures how each arm carries it: the time from each
// message's release to its arrival at a set of aggregators and at every node, the share there by
// the slot's cutoff, the bytes per node (data and control apart, by node class), the copies, the
// losses, the verification CPU, and the limits that refused something.
//
// The arms are the payload cell's own (cell.ConfigFromEnv, one arm a cell): "whole" is stock gossipsub
// carrying each message whole, "phase" is SEACAST with each message a group of chunks cut as the
// payload cell cuts its message (SEGMENT_FIXED_COUNT or SEGMENT_SIZE_BYTES, SEGMENT_PARITY,
// SEGMENT_RS_CODE, SEGMENT_COMPRESS_FIRST): one uncoded chunk for an attestation
// (SEGMENT_FIXED_COUNT=1), K and parity for an aggregate. Every message of a cell has the same
// frame count and completion count, the arm's (the router options that take a group's frame count
// read it there). A message arrives at a node when the node holds enough of its frames to rebuild
// it, the payload cell's completion rule. Every router knob is read from the environment exactly as the
// payload cell reads it, so an arm here runs the router options of the same arm there; only the driver
// differs. TestQ6RealisticMesh publishes one message at a time and waits for it; this driver
// releases a slot's messages on their own schedule and reads every arrival.
//
//	SMSG_COUNT=A             messages a slot (required: unset skips the test)
//	SMSG_BYTES=s             each message's payload in bytes, random so compression cannot shrink it
//	                         (2600)
//	SMSG_SLOTS=S             slots a cell (2); each is reported, and the reading takes the last
//	SMSG_SETUP_ONLY=1        stop once the subnets have settled, before the first slot: a measurement
//	                         of setup's memory and time only, with no slot read
//	SMSG_START_GRID=1        slot 1 starts at a whole number of heartbeat intervals on the virtual
//	                         clock, so the heartbeats fall at the same places in the slot in every arm
//	                         of a seed (cutoff.go)
//	SMSG_SUB_BATCHES=B       the subnets' subscriptions in B batches of about equal (node, topic) pairs,
//	                         topic by topic in the usual order, with SMSG_SUB_GAP_MS of virtual time
//	                         (1000) and a synctest.Wait after each batch but the last (1: all at once,
//	                         as before). Each subscription is announced to every peer in an RPC of its
//	                         own, so all at once they are millions of small writes in flight together:
//	                         setup's memory high. The meshes then form as before, with
//	                         network.MeshFormation after the last batch
//	SMSG_SLOT_MS             slot length (12000)
//	SMSG_SPREAD_MS           each message is released at a uniform moment in [0, spread) after its
//	                         slot's start, the attestation time (500)
//	SMSG_DEADLINE_MS         the cutoff, from the slot's start: the shares are read there (3000)
//	SMSG_AGGREGATORS=g|tier:<name>  the counting set: g nodes drawn by the seed (16), or every node
//	                         of one SEGMENT_TIERS tier
//	SMSG_VERIFY_US=c         verification CPU per message: every node runs a topic validator that
//	                         waits for one of its workers and holds it c of virtual time; a node's
//	                         own message is accepted at once, as Prysm's attestation validator does
//	                         (0: no validator, as the payload cell)
//	SMSG_VERIFY_WORKERS=w    a node's verification workers (4)
//	SMSG_VALIDATE_QUEUE=q    pubsub's validation queue (1000, Prysm's --pubsub-queue-size default; the
//	                         other cells' is 600). Its front end takes no virtual time, so in a cell
//	                         what bounds the pending validations is pubsub's per-topic throttle, 1,024
//	SMSG_PUBLISHERS=uniform|rotate|<node>|tier:<name>|mix:<tier>=<w>,...  each message's publisher:
//	                         drawn uniformly over the nodes; message k of T at node k·n/T (the
//	                         payload cell's SEGMENT_PUBLISHER=rotate); one fixed node for every
//	                         message; drawn uniformly over one SEGMENT_TIERS tier; or a tier drawn by
//	                         weight, then a node of it (orbit.go)
//	SMSG_PAYLOAD=random|q6   each message's payload: random bytes, or the payload cell's message k+1 of
//	                         the same length (mainnetLikePayload, seed 11 then 1000+m), so that a
//	                         cell of one message a slot replays a SEGMENT_MESSAGES cell (a known answer);
//	                         the phase arm's groups then carry the payload cell's slots as well
//	SMSG_SUBNETS=S           vote subnets, one topic each (1): every slot carries SMSG_COUNT messages
//	                         in each, interleaved (message j of a slot is in subnet j mod S); subnet 0
//	                         is the segment topic, subnet s > 0 its indexed topic. Every node joins
//	                         every subnet's topic and subscribes to those it is a member of; a
//	                         publisher outside a message's subnet publishes through gossipsub's fanout
//	SMSG_MEMBERS=<tier>:<rule>,...  the members of each subnet by SEGMENT_TIERS tier (unset: every
//	                         node in every subnet): all (every node of the tier in every subnet),
//	                         both<k> (the tier's first k nodes in every subnet), each<k> (k nodes of
//	                         the tier in each subnet, disjoint: subnet s takes nodes s*k to s*k+k-1
//	                         of the tier), <k> (each node of the tier in k distinct subnets, drawn
//	                         uniformly by the seed, as a node's column custody is), p<permille>
//	                         (each node of the tier in each subnet on its own, with probability
//	                         permille/1000, drawn by the seed: long-lived subnets). A tier not
//	                         named is in no subnet. Pairs are counted over
//	                         each message's subnet's members
//	SMSG_RELEASE_MS=r        the votes' release from the slot's start, before each one's spread draw
//	                         (0): a vote goes out at r plus its draw, and SMSG_DEADLINE_MS stays
//	                         its cutoff from the slot's start
//	SMSG_BG=<kind>;...       background kinds beside the votes (unset: none), each a name and
//	                         key=value fields: topics=T (1, one global topic; more, T subnets),
//	                         count=C (messages a topic a slot), bytes=B, at=<ms> and cutoff=<ms>
//	                         (from the slot's start), pubs=uniform|tier:<name>|proposer:<tier>|
//	                         mix:<tier>=<w>,... (each message's publisher drawn over the nodes or
//	                         the tier; or one node of the tier a slot, the same for every kind that
//	                         names it; or a tier drawn by weight, then a node of it),
//	                         members=all or SMSG_MEMBERS's rules over the kind's topics (all),
//	                         slots=<n>[,<n>...] (the slots, from 1, in which the kind is sent; every slot unset:
//	                         in the others its messages are skipped as a covered aggregate is, so a cell can carry
//	                         missed slots and the block that follows them), slotbytes=<n>:<bytes>
//	                         (slot n's messages of the kind have this size), after=block (with
//	                         SMSG_VOTE_RULES: not before its publisher has the slot's block).
//	                         A kind's message is whole (one frame, the whole arm's encoding) on
//	                         topics of its own, joined by every node and subscribed to by its
//	                         members, unless SMSG_SG_KINDS names the kind: then seacast-go cuts it
//	                         to its SMSG_SEG_SHAPES shape. It has no validator but ignore=subset's.
//	                         Its pairs are counted over its topic's members, by its own cutoff, on
//	                         lines of its own; every other delivery line reads the votes alone (the
//	                         byte lines count every kind)
//	SMSG_PHASE_ALL=0         the phase arm forwards no topic by its phase (a control): every
//	                         topic's ids are pushed and asked as stock gossipsub's, the votes' too.
//	                         On Wavetank the phase arm runs only as the base of a seacast-go cell,
//	                         with every kind on seacast-go (SMSG_SG_KINDS naming the votes and every
//	                         kind of SMSG_BG), so it needs this; it refuses any other phase cell
//	SMSG_SEG_SHAPES=<kind>:<K>+<P>,..
//	                         a group shape of its own for each named kind of SMSG_SG_KINDS (not
//	                         votes): K data chunks of ceil(wire bytes / K) and P Reed-Solomon parity
//	                         ones (P 0 uncoded), whatever the arm's cut, so that one cell carries a
//	                         1 MiB payload at 64+64 beside 266,240 B aggregates at 17+17 (the plan's
//	                         "group shape per kind"). A kind it names arrives at a node holding K
//	                         frames; every background kind of SMSG_SG_KINDS needs one (smallSGShapes).
//	                         At 1+0 the payload, the block, the aggregates and the columns send
//	                         whole messages, one chunk each in the simulation's own encoding (sgunit.go)
//
// The old fork's per-kind mechanisms stay in the simulator's Prysm checkout, and a cell that sets one
// of their knobs is refused (smallOldForkKnobs): old SEACAST on background kinds (SMSG_SEG_KINDS, with
// SMSG_SEG_R and SMSG_SEG_ASK), the subset rule at decode and the hold (SMSG_SEG_IGNORE), group
// headers (SMSG_SEG_HEADER), the deadline drop (SMSG_EXPIRE, which beside SMSG_SG_KINDS drops
// seacast-go's kinds instead: sgunit.go), the hose's sharing rules (SEGMENT_HOSE_SHARE) and tier 0+
// (SMSG_T0_KINDS, SMSG_T0_R, SMSG_T0_ASK).
//
// The publisher of a message publishes into its mesh when it is a member of the message's subnet,
// as gossipsub does with flood publish off, and through gossipsub's fanout when it is not. The cell's
// network, links, latencies and seeds are the payload cell's
// (SEGMENT_MESH_SIZES with one size, SEGMENT_UP_MBPS, SEGMENT_DATACENTER_PCT, SEGMENT_SEED, ...),
// or SEGMENT_TIERS's tiers (internal/cell's tiers.go), each then reported on its own as the home and
// datacenter classes are without them.
// Node 0 is an ordinary node here: on a network with a 1 Gbps node 0 it is a fast relay like the
// other fast nodes (the payload cell keeps it at R as the source).

import (
	"context"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/clp2pinterface"
	"github.com/cskiraly/wavetank-simulator/internal/consensus"
	"github.com/cskiraly/wavetank-simulator/internal/diag"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/report"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
	"github.com/golang/snappy"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
	"github.com/marcopolo/simnet"
)

// smallConfig is a small-messages cell's workload.
type smallConfig struct {
	pubTier, aggTier                                         string // SMSG_PUBLISHERS=tier:, SMSG_AGGREGATORS=tier:
	members                                                  string // SMSG_MEMBERS
	count, bytes, slots, aggregators, workers, validateQueue int
	subnets                                                  int            // SMSG_SUBNETS
	fixedPublisher                                           int            // -1: uniform, -2: rotate, -3: a tier, -4: pubMix
	pubMix                                                   []smallMixPart // SMSG_PUBLISHERS=mix:
	q6Payloads                                               bool
	spread, slot, deadline, verify, release                  time.Duration
	bg                                                       []smallKindSpec // SMSG_BG
	setupOnly                                                bool            // SMSG_SETUP_ONLY
	subBatches                                               int             // SMSG_SUB_BATCHES
	subGap                                                   time.Duration   // SMSG_SUB_GAP_MS
	sgKinds                                                  map[string]bool // SMSG_SG_KINDS: background kinds on seacast-go's Waggle binding (sg.go)
	sgFanIn, sgSendQ                                         int             // SMSG_SG_FANIN, SMSG_SG_SENDQ: their writer's fan-in (1) and go-waggle's queue (0: the binding's)
	sgStripe                                                 int             // SMSG_SG_STRIPE_MBPS: the uplink at which a source stripes, in bits per second (-1: none does)
	sgPace                                                   int             // SMSG_SG_GOSSIP_PACE: their nodes' ticks a heartbeat in place of SEGMENT_GOSSIP_PACE's (0: that one's)
	sgWoof                                                   bool            // SMSG_SG_WOOF: the aggregates on seacast-go configured as WOOF (smallSGWoof)
	sgWoofPush, sgWoofDelay                                  time.Duration   // SMSG_SG_WOOF_PUSH_PHASE_MS, SMSG_SG_WOOF_REQUEST_DELAY_MS: network 2's timings (0: network 3's)
	sgSeacast                                                *smallSGSeacast // SMSG_SG_R: the SEACAST row's push degrees beside the whole arm (sgseacast.go)
	sgAggRuleOff                                             bool            // SMSG_SG_AGG_RULE=off: pq-silver's rule on seacast-go's aggregates ranks and claims but holds nothing (smallSGAggRule.noHold)
	sgSukun                                                  bool            // SMSG_WOOF_ENGINE=sukunrt: the WOOF arm's aggregates on sukunrt's go-waggle woof package (sgsukun.go)
	sgSukunStop                                              bool            // SMSG_WOOF_STOPFETCH=1: that package's StopFetching on a covered aggregate (sgsukunstop.go)
	order                                                    map[string]bool // SMSG_ORDER: the background kinds whose arrivals each node records (order.go)
	orderDump                                                string          // SMSG_ORDER_DUMP: the file those arrivals are appended to each slot, "" none
	// segShapes is SMSG_SEG_SHAPES: a kind's own group shape, nil unset.
	segShapes map[string]cell.GroupShape
}

// smallKindSpec is one background kind of SMSG_BG.
type smallKindSpec struct {
	name                 string
	topics, count, bytes int
	at, cutoff           time.Duration // from the slot's start
	pubs                 string        // uniform, tier:<name>, proposer:<tier> or mix:<tier>=<w>,...
	pubTier              string        // the tier that tier: or proposer: names, if any
	proposer             bool          // one node of pubTier a slot, shared by every kind that names it
	members              string        // SMSG_MEMBERS's rules; "" is every node in every topic
	stagger              smallStagger  // stagger=, skip=, ignore= (stagger.go); positions 0: none
	// slots=<n>[,<n>...]: the slots (from 1) whose messages of this kind are sent; nil is every slot. The others are
	// recorded as skipped, as a covered aggregate is: no pairs, no publisher. Missed slots, for pq-orbit's recovery
	// block.
	slots     map[int]bool
	slotBytes map[int]int    // slotbytes=<n>:<bytes>: a slot's own message size
	pubMix    []smallMixPart // pubs=mix:
	after     bool           // after=block: not before its publisher has the slot's block (smallVoteGate)
}

// smallBGFromEnv reads SMSG_BG: kinds separated by ';', each a name then key=value fields.
func smallBGFromEnv(t cell.TB, slot time.Duration) []smallKindSpec {
	t.Helper()
	var out []smallKindSpec
	seen := map[string]bool{}
	for _, part := range strings.Split(scenario.Getenv("SMSG_BG"), ";") {
		f := strings.Fields(part)
		if len(f) == 0 {
			continue
		}
		name := f[0]
		ok := name != "votes" && !seen[name] && name[0] >= 'a' && name[0] <= 'z'
		for _, r := range name {
			ok = ok && (r >= 'a' && r <= 'z' || r >= '0' && r <= '9')
		}
		if !ok {
			t.Fatalf("bad SMSG_BG kind name %q: want [a-z][a-z0-9]*, each once, not votes", name)
		}
		seen[name] = true
		kv := map[string]string{}
		for _, x := range f[1:] {
			k, v, ok := strings.Cut(x, "=")
			if _, dup := kv[k]; !ok || dup || v == "" {
				t.Fatalf("bad SMSG_BG field %q of kind %s: want key=value, each key once", x, name)
			}
			kv[k] = v
		}
		num := func(key string, lo int) int {
			v, ok := kv[key]
			if !ok {
				t.Fatalf("SMSG_BG kind %s: %s= is required", name, key)
			}
			delete(kv, key)
			k, err := strconv.Atoi(v)
			if err != nil || k < lo {
				t.Fatalf("SMSG_BG kind %s: bad %s=%q (want a whole number >= %d)", name, key, v, lo)
			}
			return k
		}
		k := smallKindSpec{name: name, topics: num("topics", 1), count: num("count", 1), bytes: num("bytes", 1),
			at: time.Duration(num("at", 0)) * time.Millisecond, cutoff: time.Duration(num("cutoff", 1)) * time.Millisecond}
		k.pubs = kv["pubs"]
		delete(kv, "pubs")
		switch {
		case k.pubs == "uniform":
		case strings.HasPrefix(k.pubs, "tier:") && len(k.pubs) > len("tier:"):
			k.pubTier = k.pubs[len("tier:"):]
		case strings.HasPrefix(k.pubs, "proposer:") && len(k.pubs) > len("proposer:"):
			k.pubTier, k.proposer = k.pubs[len("proposer:"):], true
		case strings.HasPrefix(k.pubs, "mix:"):
			mix, err := parseSmallMix(k.pubs[len("mix:"):])
			if err != nil {
				t.Fatalf("SMSG_BG kind %s: %v", name, err)
			}
			k.pubMix = mix
		default:
			t.Fatalf("SMSG_BG kind %s: bad pubs=%q (want uniform, tier:<name>, proposer:<tier> or mix:<tier>=<w>,...)", name, k.pubs)
		}
		if m, ok := kv["members"]; ok && m != "all" {
			k.members = m
		}
		delete(kv, "members")
		var err error
		if k.slots, k.slotBytes, err = smallSlotsFromFields(kv); err != nil {
			t.Fatalf("SMSG_BG kind %s: %v", name, err)
		}
		if v, ok := kv["after"]; ok {
			if v != "block" || name == "block" || scenario.Getenv("SMSG_VOTE_RULES") == "" {
				t.Fatalf("SMSG_BG kind %s: after=%s (want after=block, for another kind than the block, with SMSG_VOTE_RULES)", name, v)
			}
			k.after = true
			delete(kv, "after")
		}
		k.stagger = smallStaggerFromFields(t, name, kv)
		for key := range kv {
			t.Fatalf("SMSG_BG kind %s: unknown field %s", name, key)
		}
		if k.cutoff <= k.at || k.cutoff > slot {
			t.Fatalf("SMSG_BG kind %s: at %v and cutoff %v: the cutoff must come after the release, within a slot of %v", name, k.at, k.cutoff, slot)
		}
		k.stagger.check(t, k)
		out = append(out, k)
	}
	return out
}

func smallConfigFromEnv(t cell.TB) smallConfig {
	t.Helper()
	num := func(name string, def, lo int) int {
		v := scenario.Getenv(name)
		if v == "" {
			return def
		}
		k, err := strconv.Atoi(v)
		if err != nil || k < lo {
			t.Fatalf("bad %s %q (want a whole number >= %d)", name, v, lo)
		}
		return k
	}
	ms := func(name string, def, lo int) time.Duration {
		return time.Duration(num(name, def, lo)) * time.Millisecond
	}
	// CutPrefix gives the whole value back when the prefix is absent: aggTier is a tier's name only if
	// aggByTier.
	aggTier, aggByTier := strings.CutPrefix(scenario.Getenv("SMSG_AGGREGATORS"), "tier:")
	aggregators := 0 // the tier's size, set once the tiers are read
	if !aggByTier {
		aggTier = ""
		aggregators = num("SMSG_AGGREGATORS", 16, 1)
	} else if aggTier == "" {
		t.Fatal("SMSG_AGGREGATORS=tier: names no tier")
	}
	c := smallConfig{
		aggTier:        aggTier,
		count:          num("SMSG_COUNT", 0, 1),
		subnets:        num("SMSG_SUBNETS", 1, 1),
		members:        scenario.Getenv("SMSG_MEMBERS"),
		bytes:          num("SMSG_BYTES", 2600, 1),
		slots:          num("SMSG_SLOTS", 2, 1),
		aggregators:    aggregators,
		workers:        num("SMSG_VERIFY_WORKERS", 4, 1),
		validateQueue:  num("SMSG_VALIDATE_QUEUE", 1000, 1),
		slot:           ms("SMSG_SLOT_MS", 12000, 1),
		spread:         ms("SMSG_SPREAD_MS", 500, 0),
		deadline:       ms("SMSG_DEADLINE_MS", 3000, 1),
		verify:         time.Duration(num("SMSG_VERIFY_US", 0, 0)) * time.Microsecond,
		release:        ms("SMSG_RELEASE_MS", 0, 0),
		fixedPublisher: -1,
		subBatches:     num("SMSG_SUB_BATCHES", 1, 1),
		subGap:         ms("SMSG_SUB_GAP_MS", 1000, 1),
	}
	switch v := scenario.Getenv("SMSG_SETUP_ONLY"); v {
	case "":
	case "1":
		c.setupOnly = true
	default:
		t.Fatalf("bad SMSG_SETUP_ONLY %q (want 1 or unset)", v)
	}
	c.bg = smallBGFromEnv(t, c.slot)
	smallBGSlotsCheck(t, c.bg, c.slots)
	switch v := scenario.Getenv("SMSG_PUBLISHERS"); v {
	case "", "uniform":
	case "rotate":
		c.fixedPublisher = -2
	default:
		if name, ok := strings.CutPrefix(v, "tier:"); ok && name != "" {
			c.fixedPublisher, c.pubTier = -3, name
			break
		}
		if spec, ok := strings.CutPrefix(v, "mix:"); ok {
			mix, err := parseSmallMix(spec)
			if err != nil {
				t.Fatalf("SMSG_PUBLISHERS: %v", err)
			}
			c.fixedPublisher, c.pubMix = -4, mix
			break
		}
		k, err := strconv.Atoi(v)
		if err != nil || k < 0 {
			t.Fatalf("bad SMSG_PUBLISHERS %q (want uniform, rotate, a node index, tier:<name> or mix:<tier>=<w>,...)", v)
		}
		c.fixedPublisher = k
	}
	switch v := scenario.Getenv("SMSG_PAYLOAD"); v {
	case "", "random":
	case "q6":
		c.q6Payloads = true
	default:
		t.Fatalf("bad SMSG_PAYLOAD %q (want random or q6)", v)
	}
	if c.release+c.spread >= c.deadline || c.deadline > c.slot {
		t.Fatalf("SMSG_RELEASE_MS %v plus SMSG_SPREAD_MS %v must be below SMSG_DEADLINE_MS %v, and the deadline within a slot of %v", c.release, c.spread, c.deadline, c.slot)
	}
	return c
}

// Run runs the small-messages cell: slots of small messages (aggregates, votes, columns) on one network, in
// bubbles of b (one, or one per partition with SMSG_PARTS).
func Run(t cell.TB, b cell.Bubble) {
	cell.StartMemProf(t) // SEGMENT_MEMPROF (cell's memprof.go): outside the bubble, before it starts
	cell.MemKnobs(t)     // SEGMENT_INTERN, SEGMENT_STREAMED_READ (cell's memprof.go)
	cfg := smallConfigFromEnv(t)
	sizes := strings.Split(scenario.Getenv("SEGMENT_MESH_SIZES"), ",")
	n, err := strconv.Atoi(strings.TrimSpace(sizes[0]))
	if len(sizes) != 1 || err != nil || n < 2 {
		t.Fatalf("SEGMENT_MESH_SIZES must be one network size, got %q", scenario.Getenv("SEGMENT_MESH_SIZES"))
	}
	tiers := cell.TiersFromEnv(t, n)
	named := []string{cfg.pubTier, cfg.aggTier}
	for _, m := range cfg.pubMix {
		named = append(named, m.tier)
	}
	for _, k := range cfg.bg {
		named = append(named, k.pubTier)
		for _, m := range k.pubMix {
			named = append(named, m.tier)
		}
	}
	for _, name := range named {
		if name == "" {
			continue
		}
		if _, _, ok := cell.TierRange(tiers, name); !ok {
			t.Fatalf("tier %q of SMSG_PUBLISHERS, SMSG_AGGREGATORS or SMSG_BG's pubs is not in SEGMENT_TIERS %q", name, scenario.Getenv("SEGMENT_TIERS"))
		}
	}
	if cfg.aggTier != "" {
		lo, hi, _ := cell.TierRange(tiers, cfg.aggTier)
		cfg.aggregators = hi - lo
	}
	if cfg.aggregators > n || cfg.fixedPublisher >= n {
		t.Fatalf("SMSG_AGGREGATORS %d or SMSG_PUBLISHERS %d does not fit %d nodes", cfg.aggregators, cfg.fixedPublisher, n)
	}
	if tiers != nil {
		t.Logf("%s", cell.TiersLine(tiers))
	}
	rate := cell.EnvMbps("SEGMENT_UP_MBPS", network.DefaultRate)
	// A shape with parity (SMSG_SEG_SHAPES) is a coded group of the small cell's own, which SEGMENT_RS_CODE codes
	// beside an arm without SEGMENT_PARITY; smallSegShapesFromEnv checks the shapes below.
	qc := cell.ConfigFromEnvShaped(t, segShapesCoded(scenario.Getenv("SMSG_SEG_SHAPES")))
	if len(qc.Arms) != 1 || (qc.Arms[0] != "whole" && qc.Arms[0] != "phase") {
		t.Fatalf("SEGMENT_ARMS must be one arm, whole or phase, got %v", qc.Arms)
	}
	v := qc.Variant(t, qc.Arms[0], rate, network.DefaultLatency, n)
	v.FastNode0 = true
	// SEACAST on the vote topics only: phase forwarding and its per-message pull rules
	// act on the vote topics, which share workload.Topic()'s prefix, and a background kind's topic is
	// stock gossipsub's. The node-level mechanisms (the hose, paced gossip, the heartbeat limits and
	// the HAVE dispatch's order) stay node-wide.
	switch scenario.Getenv("SMSG_PHASE_ALL") {
	case "":
		vote := workload.Topic()
		v.PhaseMatch = func(topic string) bool { return strings.HasPrefix(topic, vote) }
	case "1":
	case "0":
		if qc.Arms[0] != "phase" {
			t.Fatal("SMSG_PHASE_ALL=0 is the phase arm's knob")
		}
		v.PhaseMatch = func(string) bool { return false }
	default:
		t.Fatalf("bad SMSG_PHASE_ALL %q (want 1, 0 or unset)", scenario.Getenv("SMSG_PHASE_ALL"))
	}
	// The old fork's per-kind mechanisms (smallOldForkKnobs) stay in the simulator's Prysm checkout.
	for _, k := range smallOldForkKnobs {
		if k == "SMSG_EXPIRE" && scenario.Getenv("SMSG_SG_KINDS") != "" {
			continue // the drop of seacast-go's kinds (sgunit.go), which smallSGKindsFromEnv reads
		}
		if scenario.Getenv(k) != "" {
			t.Fatalf("%s is not in Wavetank: it sets a mechanism of the old pubsub fork, which stays in the simulator's Prysm checkout", k)
		}
	}
	// SMSG_SG_KINDS=<kind>[,<kind>...]: those background kinds on seacast-go's Waggle binding, each a type of its own
	// (sg.go); the votes and the other kinds keep their paths.
	smallSGKindsFromEnv(t, &cfg, qc.Arms[0])
	// The phase arm stays only as the base of the seacast-go cells: with every kind on seacast-go, no message rides
	// its phase forwarding, which stays in the simulator's Prysm checkout with old SEACAST.
	if qc.Arms[0] == "phase" {
		every := scenario.Getenv("SMSG_PHASE_ALL") == "0" && cfg.sgKinds["votes"]
		for _, b := range cfg.bg {
			every = every && cfg.sgKinds[b.name]
		}
		if !every {
			t.Fatal("Wavetank runs the phase arm only with every kind on seacast-go: SMSG_PHASE_ALL=0 and SMSG_SG_KINDS " +
				"naming the votes and every kind of SMSG_BG")
		}
	}
	// SMSG_ORDER=<kind>[,<kind>...]: each node's arrivals of those kinds' frames or chunks, and their line each slot
	// (order.go).
	cfg.order, cfg.orderDump = smallOrderFromEnv(t, cfg)
	if spec := scenario.Getenv("SMSG_SEG_SHAPES"); spec != "" {
		cfg.segShapes = smallSegShapesFromEnv(t, cfg, spec)
	}
	smallSGShapes(t, cfg)
	smallRefuse(t, v)
	p := cell.DiffusionParams{N: n, Rate: rate, Latency: network.DefaultLatency, Deadline: cfg.deadline, Seed: cell.MeshGraphSeed(t)}
	w := buildSmallWorkload(t, cfg, v, qc.Segment, qc.SegmentOne, qc.SegmentShaped, tiers, n, p.Seed)
	links, _ := cell.MeshLinks(t, n, p.Rate)
	t.Logf("%s", smallPairLine(t, &w, n, smallPairNet(t, cfg, n, p.Latency, links)))
	runSmall(t, b, cfg, v, p, w)
}

// smallOldForkKnobs are this driver's knobs of the old pubsub fork's per-kind mechanisms, which stay
// in the simulator's Prysm checkout: tier 0+ on chosen kinds (the whole arm's phase forwarding),
// old SEACAST on background kinds and its per-kind push degree and ask wait, the subset rule at
// decode and the hold, group headers, the deadline drop (ExpireMessages) and the hose's sharing
// rules. TestSmallMessages refuses a cell that sets one, but SMSG_EXPIRE beside SMSG_SG_KINDS, which
// drops seacast-go's kinds (sgunit.go).
var smallOldForkKnobs = []string{
	"SMSG_T0_KINDS", "SMSG_T0_R", "SMSG_T0_ASK", "SMSG_SEG_KINDS", "SMSG_SEG_R", "SMSG_SEG_ASK", "SMSG_SEG_IGNORE",
	"SMSG_SEG_HEADER", "SMSG_EXPIRE", "SEGMENT_HOSE_SHARE",
}

// smallSegShapesFromEnv reads SMSG_SEG_SHAPES=<kind>:<K>+<P>,...: each kind one of SMSG_SG_KINDS's,
// named once, K at least 1, P at least 0.
func smallSegShapesFromEnv(t cell.TB, cfg smallConfig, spec string) map[string]cell.GroupShape {
	t.Helper()
	if len(cfg.sgKinds) == 0 {
		t.Fatal("SMSG_SEG_SHAPES needs SMSG_SG_KINDS")
	}
	out := map[string]cell.GroupShape{}
	for _, item := range strings.Split(spec, ",") {
		name, shape, ok := strings.Cut(item, ":")
		ks, ps, ok2 := strings.Cut(shape, "+")
		k, errK := strconv.Atoi(ks)
		p, errP := strconv.Atoi(ps)
		if !ok || !ok2 || errK != nil || errP != nil || k < 1 || p < 0 {
			t.Fatalf("bad SMSG_SEG_SHAPES item %q (want <kind>:<K>+<P>, K at least 1, P at least 0)", item)
		}
		if !cfg.sgKinds[name] {
			t.Fatalf("SMSG_SEG_SHAPES: %s is not a kind of SMSG_SG_KINDS", name)
		}
		if _, dup := out[name]; dup {
			t.Fatalf("SMSG_SEG_SHAPES names %s twice", name)
		}
		out[name] = cell.GroupShape{K: k, Parity: p}
	}
	return out
}

// segShapesCoded is whether an SMSG_SEG_SHAPES value (<kind>:<K>+<P>,..) gives a kind parity, P above 0, for
// cell.ConfigFromEnvShaped. An item it can't read counts as uncoded; smallSegShapesFromEnv refuses it, and any
// item that names no kind of the cell, after the cell is read.
func segShapesCoded(spec string) bool {
	for item := range strings.SplitSeq(spec, ",") {
		_, kp, ok := strings.Cut(item, ":")
		if !ok {
			continue
		}
		_, p, ok := strings.Cut(kp, "+")
		if n, err := strconv.Atoi(p); ok && err == nil && n > 0 {
			return true
		}
	}
	return false
}

// smallKindMatch reads knob's list of SMSG_BG kinds (SMSG_SG_KINDS, SMSG_ORDER) and matches
// their topics: a kind's topic holds "/smsg_<name>_" (kindTopic).
func smallKindMatch(t cell.TB, cfg smallConfig, names, knob string) func(string) bool {
	t.Helper()
	var marks []string
	for _, name := range strings.Split(names, ",") {
		found := false
		for _, k := range cfg.bg {
			found = found || k.name == name
		}
		if !found || slices.Contains(marks, "/smsg_"+name+"_") {
			t.Fatalf("%s names %q: want SMSG_BG's kinds, each once", knob, name)
		}
		marks = append(marks, "/smsg_"+name+"_")
	}
	return func(topic string) bool {
		for _, m := range marks {
			if strings.Contains(topic, m) {
				return true
			}
		}
		return false
	}
}

// smallRefuse stops a cell that sets a knob this driver does not run: each is about one message
// from one source (often node 0), or an instrument this driver does not report.
func smallRefuse(t cell.TB, v *cell.MeshVariant) {
	t.Helper()
	for _, k := range []string{"SEGMENT_MESSAGES", "SEGMENT_PUBLISHER", "SEGMENT_WARMUP", "SEGMENT_WARMUP_BYTES", "SEGMENT_WARMUP_ONLY",
		"SEGMENT_PAIR", "SEGMENT_SRC_STEM", "SEGMENT_SRC_ROUTES", "SEGMENT_SRC_STAGGER", "SEGMENT_PUBLISH_REPLAY",
		"SEGMENT_SRC_ADMIT", "SEGMENT_SRC_PER_PEER", "SEGMENT_PUBLISH_MODE", "SEGMENT_HOSE_SOURCE_ONLY", "SEGMENT_DISPATCH_CREDITS_SOURCE",
		"SEGMENT_PROC_US", "SEGMENT_BG_INTERVAL_MS", "SEGMENT_DIFFUSION", "SEGMENT_REBUILT", "SEGMENT_ASK_TRACE", "SEGMENT_SPY_TRACE",
		"SEGMENT_XC_DUMP", "SEGMENT_TOPO_DUMP"} {
		if scenario.Getenv(k) != "" {
			t.Fatalf("%s is not run by TestSmallMessages", k)
		}
	}
	for _, kv := range scenario.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		// Fault injection and the authority gate act on one message; the outbound queue's depth
		// (SEGMENT_FAIL_QUEUE_SIZE) is a setting of every node and is allowed.
		if (strings.HasPrefix(k, "SEGMENT_FAIL_") && k != "SEGMENT_FAIL_QUEUE_SIZE") || strings.HasPrefix(k, "SEGMENT_GATE") {
			t.Fatalf("%s is not run by TestSmallMessages", k)
		}
	}
	if v.StopPull {
		// The gate has one completion flag per node: the first group a node completed would stop
		// its pulls of every later one, so a coded group's arm runs here without it.
		t.Fatal("SEGMENT_STOP_PULL is not run by TestSmallMessages: its gate is one flag per node")
	}
	// The tail hedge and the HAVE prediction (SEGMENT_TAIL_HEDGE_K, SEGMENT_HAVE_PREDICT_MS and
	// SEGMENT_HAVE_PREDICT_PEER) are the old fork's: the whole arm refuses them (cell.RefuseOldForkKnobs),
	// and on the phase arm, with every kind on seacast-go, they act on nothing.
}

// smallWorkload is every message of the cell, built before the bubble. Messages are slot-major; in
// each slot the votes come first (SMSG_COUNT in each subnet), then each background kind's in
// SMSG_BG's order.
type smallWorkload struct {
	msgs       [][][]byte             // each message's frames: one for a whole message, the group's for a vote in the phase arm
	pub        []int                  // each message's publisher
	offset     []time.Duration        // each message's release from its slot's start
	index      map[trace.Digest]int32 // a frame's number over the cell's frames, message-major
	ownFrame   map[*byte]int32        // a frame's first byte as the driver holds it: its message. Only the publisher sends these very bytes (a relay sends what it read), so a send of them is the publisher's own
	frameMsg   []int32                // a frame's message
	frameIdx   []int32                // a frame's index in its message
	need       []int                  // each message's frames that complete it: one, or a vote's group's K
	aggs       []int
	isAgg      []bool
	class      []string // each node's class in the report: its tier, else home or dc
	classes    []string // the classes in the report's order
	frames     int      // the cell's frames, every kind's
	voteWire   int      // summed over the votes' frames
	voteFrames int      // the votes' frames
	perSlot    int      // messages a slot, every kind's
	votes      int      // votes a slot: SMSG_COUNT in each of SMSG_SUBNETS subnets
	kind       []int    // each message's kind: 0 the votes, c+1 SMSG_BG's kind c
	size       []int    // a background message's payload in bytes (smallKindSpec.bytesIn), 0 for a vote
	kinds      []smallKind
	subnet     []int          // each message's topic within its kind (a vote's subnet)
	member     [][]bool       // [subnet][node]: SMSG_MEMBERS, the votes' kinds[0].member
	allMember  bool           // every node in every vote subnet: the single-topic driver's case, nothing to change
	ownTopics  bool           // every vote subnet on a topic of its own (topic): any cell but one subnet of every node
	topicKind  map[string]int // each topic's kind, for the bytes by kind (runSmall, before the tracers)
	voteRules  string         // SMSG_VOTE_RULES, for the pairing digests
}

// smallKind is one kind of message: the votes (kind 0) or a background kind of SMSG_BG.
type smallKind struct {
	spec   smallKindSpec   // the votes': name "votes", SMSG_SUBNETS topics, SMSG_COUNT, SMSG_BYTES, the release, SMSG_DEADLINE_MS, SMSG_MEMBERS
	member [][]bool        // [topic][node]
	all    bool            // every node in every topic
	first  int             // its first message's place in a slot
	sg     bool            // a background kind of SMSG_SG_KINDS: each message a group on seacast-go's Waggle binding (sg.go), cut to its shape
	sukun  bool            // a kind of SMSG_SG_KINDS carried on sukunrt's woof package instead (SMSG_WOOF_ENGINE, sgsukun.go)
	shape  cell.GroupShape // its own group shape under SMSG_SEG_SHAPES, which every kind of SMSG_SG_KINDS has (smallSGShapes)
	wire   int             // a background kind sent whole: its messages' wire bytes, summed; a shaped kind's frames' bytes
	msgs   int             // and their number; a shaped kind's frames' number
}

// cutPrefix says whether a background kind's cut puts the structured prefix on its frames: a kind of SMSG_SG_KINDS
// always, since seacast-go reads a chunk's group from it, even beside the whole arm, which keeps Prysm's message ids;
// any other kind with structured ids only. Only the kinds of SMSG_SG_KINDS are cut (buildSmallWorkload).
func (k smallKind) cutPrefix() bool { return k.sg || cell.StructuredIDs() }

// bubbleClock is instant tm on a synctest bubble's clock, which starts at midnight UTC on 2000-01-01 in every bubble,
// so that two cells' instants compare.
func bubbleClock(tm time.Time) time.Duration {
	return tm.Sub(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC))
}

// isVote says whether message k is a vote.
func (w *smallWorkload) isVote(k int) bool { return w.kind[k] == 0 }

// multi says whether the cell has more than the single-topic driver's one topic of every node.
func (w *smallWorkload) multi() bool { return !w.allMember || len(w.member) > 1 || len(w.kinds) > 1 }

// smallMembersLine counts each subnet's members by class, and the nodes in every subnet and in none
// (known answer K1: the counts follow SMSG_MEMBERS).
func smallMembersLine(w smallWorkload) string {
	n := len(w.class)
	parts := []string{}
	for s := range w.member {
		by := map[string]int{}
		total := 0
		for i := range n {
			if w.member[s][i] {
				by[w.class[i]]++
				total++
			}
		}
		c := []string{}
		for _, name := range w.classes {
			c = append(c, fmt.Sprintf("%s %d", name, by[name]))
		}
		parts = append(parts, fmt.Sprintf("subnet %d %d (%s)", s, total, strings.Join(c, ", ")))
	}
	every, none, ranges := smallMembership(w, w.member)
	return fmt.Sprintf("%s; in every subnet %d, in none %d; subnets a node is in, by tier: %s",
		strings.Join(parts, "; "), every, none, ranges)
}

// smallMembership counts the nodes in every topic of member and in none, and each class's fewest and
// most topics a node is in.
func smallMembership(w smallWorkload, member [][]bool) (every, none int, ranges string) {
	lo, hi := map[string]int{}, map[string]int{}
	for i := range w.class {
		in := 0
		for s := range member {
			if member[s][i] {
				in++
			}
		}
		if in == len(member) {
			every++
		}
		if in == 0 {
			none++
		}
		c := w.class[i]
		if v, ok := lo[c]; !ok || in < v {
			lo[c] = in
		}
		if in > hi[c] {
			hi[c] = in
		}
	}
	parts := []string{}
	for _, name := range w.classes {
		parts = append(parts, fmt.Sprintf("%s %d-%d", name, lo[name], hi[name]))
	}
	return every, none, strings.Join(parts, ", ")
}

// smallKindLine describes background kind c and counts its members (known answer K1, and smallKindReport's): the
// (node, topic) memberships by class summed over its topics, a topic's fewest and most members, the
// nodes in every topic and in none, and each class's fewest and most topics a node is in. A kind of
// many topics gets sums, not a part per topic.
func smallKindLine(w smallWorkload, c int) string {
	k := w.kinds[c]
	by := map[string]int{}
	lo, hi := -1, 0
	for s := range k.member {
		in := 0
		for i, m := range k.member[s] {
			if m {
				by[w.class[i]]++
				in++
			}
		}
		if lo < 0 || in < lo {
			lo = in
		}
		hi = max(hi, in)
	}
	parts := []string{}
	total := 0
	for _, name := range w.classes {
		parts = append(parts, fmt.Sprintf("%s %d", name, by[name]))
		total += by[name]
	}
	every, none, ranges := smallMembership(w, k.member)
	members := k.spec.members
	if members == "" {
		members = "all"
	}
	line := fmt.Sprintf("kind %s: %d topics, %d messages a topic a slot of %d B, released %v after the slot's start, cutoff %v after it, publishers %s; members %q: (node, topic) memberships %d (%s), a topic's members %d-%d; in every topic %d, in none %d; topics a node is in, by tier: %s",
		k.spec.name, k.spec.topics, k.spec.count, k.spec.bytes, k.spec.at, k.spec.cutoff, k.spec.pubs, members, total, strings.Join(parts, ", "), lo, hi, every, none, ranges)
	if k.spec.slots != nil {
		line += "; sent in slots " + smallSlotsList(k.spec.slots) + " only"
	}
	return line
}

// smallSlotsList is a slots= set as its slot numbers in order, comma-separated.
func smallSlotsList(m map[int]bool) string {
	var ns []string
	for _, n := range slices.Sorted(maps.Keys(m)) {
		ns = append(ns, strconv.Itoa(n))
	}
	return strings.Join(ns, ",")
}

// topic is subnet s's topic. One subnet of every node keeps the segment topic, which the setup
// subscribed every node to, so that cell runs as the single-topic driver did. Any other cell puts
// every subnet, subnet 0 included, on a topic of its own that only its members subscribe to: a node
// that cancels a subscription after the setup's mesh formed stays in the meshes of the members it
// sent no PRUNE to, and they push to it.
func (w *smallWorkload) topic(s int) string {
	if !w.ownTopics {
		return workload.Topic()
	}
	return workload.TopicIndexed(s)
}

// kindTopic is topic s of kind c: a vote subnet's (topic), or a background kind's own,
// /eth2/<digest>/smsg_<name>_<s>/ssz_snappy. The digest is needed: Prysm's message id is the
// constant "invalid" for a topic without one, which would make every message of the kind one. The
// name keeps the topic outside the vote topics' prefix, which the structured ids read.
func (w *smallWorkload) kindTopic(c, s int) string {
	if c == 0 {
		return w.topic(s)
	}
	return fmt.Sprintf(clp2pinterface.GossipProtocolAndDigest+"smsg_%s_%d", consensus.ComputeForkDigest(consensus.MainnetGenesisValidatorsRoot, consensus.FuluForkEpoch), w.kinds[c].spec.name, s) +
		clp2pinterface.EncodingSuffix
}

// smallDrain reads a node's subscription sub until ctx ends (arrivals are recorded by the node's own
// tracer at delivery) and counts the deliveries outside the workload. (In Prysm, under
// SEGMENT_HAVE_COMPLETE, a vote subscription's drain also said the node held every frame of a
// group it completed: the old fork's HaveAll.)
func smallDrain(ctx context.Context, w smallWorkload, sub *pubsub.Subscription, foreign *atomic.Int64) {
	// Read and check only. A background kind has many topics a node, and a record of every frame for
	// each would cost a cell gigabytes.
	for {
		msg, err := sub.Next(ctx)
		if err != nil {
			return
		}
		if _, ok := w.index[trace.DigestOf(msg.Data)]; !ok {
			foreign.Add(1)
		}
	}
}

// smallSubnetMeshLine summarises, once the subnets are settled, each node's mesh by how many subnets
// it is in (the tracer's mesh count is over every topic), and the (member, subnet) pairs with fewer
// than 8 connected peers in the subnet (another simulator's runner tops such pairs up to 8; this one
// counts them). It reads the membership back from pubsub (known answer K1): each node's subscribed
// topics (GetTopics) and, for each node and subnet, the connected peers pubsub knows as subscribed
// (ListPeers). It returns how many of either differ from SMSG_MEMBERS. The background kinds get the
// same counts over their topics, one part each after the votes' (K1 for them too); the mesh sizes
// are over every topic, the kinds' included.
// smallNodeView is node i's subscribed topics (GetTopics) and, for each topic of the workload, the
// connected peers its pubsub knows as subscribed (ListPeers). Both are read through the node's
// event loop, so in a partitioned network (SMSG_PARTS) only by the node's own partition.
type smallNodeView struct {
	topics map[string]bool
	listed map[string][]peer.ID
	// For K1's cause: the peers the node's pubsub has a writer to (ListPeers("")),
	// the peers its host is connected to, and those of them whose gossipsub protocols its peerstore
	// doesn't know, which Identify fills in. Pubsub opens a writer only to an identified peer, and a
	// peer without the node's writer never hears its subscriptions, so either gap hides both ends of
	// an edge from each other's ListPeers.
	writers      map[peer.ID]bool
	conns        []peer.ID
	unidentified map[peer.ID]bool
}

// smallViewOf is node i's view, taken in the node's own bubble.
func smallViewOf(nw *network.Network, w smallWorkload, i int) smallNodeView {
	v := smallNodeView{topics: map[string]bool{}, listed: map[string][]peer.ID{}, writers: map[peer.ID]bool{},
		unidentified: map[peer.ID]bool{}}
	for _, tp := range nw.Pubsubs[i].GetTopics() {
		v.topics[tp] = true
	}
	for c, k := range w.kinds {
		for s := range k.member {
			topic := w.kindTopic(c, s)
			v.listed[topic] = nw.Pubsubs[i].ListPeers(topic)
		}
	}
	for _, pid := range nw.Pubsubs[i].ListPeers("") {
		v.writers[pid] = true
	}
	h := nw.Hosts[i]
	v.conns = h.Network().Peers()
	for _, pid := range v.conns {
		if ps, err := h.Peerstore().SupportsProtocols(pid, pubsub.GossipSubDefaultProtocols...); err != nil || len(ps) == 0 {
			v.unidentified[pid] = true
		}
	}
	return v
}

// smallPeerStateLine counts, over every node, the (node, peer) pairs connected at the check, those
// whose peer the node hasn't identified (the peer's gossipsub protocols unknown), and those with no
// pubsub writer to the peer. The first few of each are named, as node-peer.
func smallPeerStateLine(nw *network.Network, views []smallNodeView) string {
	idx := make(map[peer.ID]int, nw.Len())
	for j, h := range nw.Hosts {
		idx[h.ID()] = j
	}
	conns, unid, noWriter := 0, 0, 0
	var unidPairs, noWriterPairs []string
	for i, v := range views {
		for _, pid := range v.conns {
			conns++
			j, ok := idx[pid]
			if !ok {
				j = -1
			}
			if v.unidentified[pid] {
				unid++
				if len(unidPairs) < 6 {
					unidPairs = append(unidPairs, fmt.Sprintf("%d-%d", i, j))
				}
			}
			if !v.writers[pid] {
				noWriter++
				if len(noWriterPairs) < 6 {
					noWriterPairs = append(noWriterPairs, fmt.Sprintf("%d-%d", i, j))
				}
			}
		}
	}
	return fmt.Sprintf("(node, peer) pairs connected %d; whose peer the node hasn't identified (its gossipsub protocols unknown) %d [%s]; with no pubsub writer to the peer %d [%s]",
		conns, unid, strings.Join(unidPairs, " "), noWriter, strings.Join(noWriterPairs, " "))
}

// smallEdgeState is what each end of edge (i, j) has of the other at the check: identified or not,
// a pubsub writer or not, and how many connections.
func smallEdgeState(nw *network.Network, views []smallNodeView, i, j int) string {
	end := func(a, b int) string {
		pid := nw.Hosts[b].ID()
		return fmt.Sprintf("node %d about node %d: identified %v, writer %v, connections %d", a, b,
			!views[a].unidentified[pid] && slices.Contains(views[a].conns, pid), views[a].writers[pid],
			len(nw.Hosts[a].Network().ConnsToPeer(pid)))
	}
	return end(i, j) + "; " + end(j, i)
}

func smallSubnetMeshLine(nw *network.Network, w smallWorkload, tracers []*trace.RecordingTracer, views []smallNodeView) (string, int, [][2]int) {
	n := len(tracers)
	idx := make(map[peer.ID]int, n)
	for j, h := range nw.Hosts {
		idx[h.ID()] = j
	}
	byIn := map[int][]int{}
	type count struct{ pairs, short, minPeers, subscribed, wrongSub, wrongPeers, staleMesh int }
	per := make([]count, len(w.kinds))
	for c := range per {
		per[c].minPeers = -1
	}
	subscribed := make([]int, len(w.member))
	var diffs []string // the first (node, topic) pairs whose listed peers differ from the connected members
	var edges [][2]int // the first edges, lower end first, in those pairs
	seenEdge := map[[2]int]bool{}
	for i := range n {
		mine := views[i].topics
		in := 0
		for c, k := range w.kinds {
			cn := &per[c]
			for s := range k.member {
				topic := w.kindTopic(c, s)
				if mine[topic] {
					cn.subscribed++
					if c == 0 {
						subscribed[s]++
					}
				}
				if mine[topic] != k.member[s][i] {
					cn.wrongSub++
				}
				peers := 0
				conn := map[int]bool{}
				for _, pid := range nw.Hosts[i].Network().Peers() {
					if j, ok := idx[pid]; ok && k.member[s][j] {
						peers++
						conn[j] = true
					}
				}
				listed := views[i].listed[topic]
				// By the peers themselves, not only their count (a missing peer and an extra one would
				// leave the count equal).
				diff := smallDiffPeers(conn, listed, idx)
				if len(listed) != peers || len(diff) > 0 {
					cn.wrongPeers++
					if len(diffs) < 6 {
						diffs = append(diffs, smallPeerDiff(i, topic, conn, listed, idx))
					}
					for _, j := range diff {
						e := [2]int{min(i, j), max(i, j)}
						if !seenEdge[e] && len(edges) < 4 {
							seenEdge[e] = true
							edges = append(edges, e)
						}
					}
				}
				// A mesh entry whose peer is not subscribed to the topic: the node pushes to a peer that
				// is not a member, and the peer holds a mesh place. Pubsub drops an unsubscribed peer
				// from its topic map but not from the router's mesh, which only a PRUNE clears (as on
				// subnet 0, where the non-members cancelled after the setup's mesh had formed).
				sub := make(map[peer.ID]bool, len(listed))
				for _, pid := range listed {
					sub[pid] = true
				}
				for _, pid := range tracers[i].MeshPeerIDsInTopic(topic) {
					if !sub[pid] {
						cn.staleMesh++
					}
				}
				if !k.member[s][i] {
					continue
				}
				if c == 0 {
					in++
				}
				cn.pairs++
				if peers < 8 {
					cn.short++
				}
				if cn.minPeers < 0 || peers < cn.minPeers {
					cn.minPeers = peers
				}
			}
		}
		byIn[in] = append(byIn[in], len(tracers[i].MeshPeerIDs()))
	}
	parts := []string{}
	for in := 0; in <= len(w.member); in++ {
		if m := byIn[in]; len(m) > 0 {
			parts = append(parts, fmt.Sprintf("in %d subnets %d nodes, mesh %s", in, len(m), network.SummariseMesh(m)))
		}
	}
	subs := []string{}
	for s, c := range subscribed {
		subs = append(subs, fmt.Sprintf("subnet %d %d", s, c))
	}
	v := per[0]
	wrong := v.wrongSub + v.wrongPeers + v.staleMesh
	line := fmt.Sprintf("%s; (member, subnet) pairs %d, with fewer than 8 connected subnet peers %d, fewest %d; pubsub's own view: subscribed %s, (node, subnet) pairs whose subscription differs from SMSG_MEMBERS %d, whose subscribed peers (ListPeers) differ from the connected members %d; mesh entries on a subnet's topic whose peer is not subscribed to it %d",
		strings.Join(parts, "; "), v.pairs, v.short, v.minPeers, strings.Join(subs, ", "), v.wrongSub, v.wrongPeers, v.staleMesh)
	for c := 1; c < len(w.kinds); c++ {
		k := per[c]
		wrong += k.wrongSub + k.wrongPeers + k.staleMesh
		line += fmt.Sprintf("; kind %s: (member, topic) pairs %d, with fewer than 8 connected topic peers %d, fewest %d; pubsub's own view: (node, topic) pairs subscribed %d, whose subscription differs from its members %d, whose subscribed peers differ from the connected members %d; mesh entries whose peer is not subscribed %d",
			w.kinds[c].spec.name, k.pairs, k.short, k.minPeers, k.subscribed, k.wrongSub, k.wrongPeers, k.staleMesh)
	}
	if len(diffs) > 0 {
		line += "; the first pairs whose listed peers differ: " + strings.Join(diffs, "; ")
	}
	return line, wrong, edges
}

// smallDiffPeers is the nodes in exactly one of conn (node i's connected members) and listed (its
// pubsub's peers on the topic), in order.
func smallDiffPeers(conn map[int]bool, listed []peer.ID, idx map[peer.ID]int) []int {
	in := map[int]bool{}
	var out []int
	for _, pid := range listed {
		if j, ok := idx[pid]; ok {
			in[j] = true
			if !conn[j] {
				out = append(out, j)
			}
		}
	}
	for j := range conn {
		if !in[j] {
			out = append(out, j)
		}
	}
	sort.Ints(out)
	return out
}

// smallPeerDiff names how node i's listed peers on topic differ from its connected members (conn):
// the members it is connected to that its pubsub does not list, and the listed peers it is not
// connected to (by node index, or by peer ID for a peer outside the network).
func smallPeerDiff(i int, topic string, conn map[int]bool, listed []peer.ID, idx map[peer.ID]int) string {
	var notListed, notConn []string
	seen := map[int]bool{}
	for _, pid := range listed {
		j, ok := idx[pid]
		if !ok {
			notConn = append(notConn, pid.String())
			continue
		}
		seen[j] = true
		if !conn[j] {
			notConn = append(notConn, strconv.Itoa(j))
		}
	}
	for j := range conn {
		if !seen[j] {
			notListed = append(notListed, strconv.Itoa(j))
		}
	}
	sort.Strings(notListed)
	return fmt.Sprintf("node %d topic %s: connected members not listed [%s], listed peers not connected [%s]",
		i, topic, strings.Join(notListed, " "), strings.Join(notConn, " "))
}

// isMember says whether node i is in message k's topic: a pair (k, i) exists only then.
func (w *smallWorkload) isMember(i, k int) bool { return w.kinds[w.kind[k]].member[w.subnet[k]][i] }

// smallMembers reads a members spec (SMSG_MEMBERS's rules; what names it in errors) over topics
// topics into [topic][node] (every node in every topic when the spec is empty), and whether that is
// every node in every topic. The <k> rule draws from the stream given, one of its own, so the
// publishers, times and aggregators drawn from the seed stay as they were.
func smallMembers(t cell.TB, what, spec string, topics int, tiers []cell.LinkTier, n int, seed, stream uint64) ([][]bool, bool) {
	t.Helper()
	m := make([][]bool, topics)
	for s := range m {
		m[s] = make([]bool, n)
	}
	if spec == "" {
		for s := range m {
			for i := range n {
				m[s][i] = true
			}
		}
		return m, true
	}
	if tiers == nil {
		t.Fatalf("%s needs SEGMENT_TIERS", what)
	}
	drawRNG := rand.New(rand.NewPCG(seed, stream))
	seen := map[string]bool{}
	for _, part := range strings.Split(spec, ",") {
		name, rule, ok := strings.Cut(part, ":")
		lo, hi, known := cell.TierRange(tiers, name)
		if !ok || !known || seen[name] {
			t.Fatalf("bad %s part %q: want <tier>:<rule> for a SEGMENT_TIERS tier, each tier once", what, part)
		}
		seen[name] = true
		var k int
		var err error
		switch {
		case rule == "all":
			k = hi - lo
			rule = "both"
		case strings.HasPrefix(rule, "both"):
			k, err = strconv.Atoi(rule[len("both"):])
			rule = "both"
		case strings.HasPrefix(rule, "each"):
			k, err = strconv.Atoi(rule[len("each"):])
			rule = "each"
		case rule != "" && rule[0] >= '0' && rule[0] <= '9':
			k, err = strconv.Atoi(rule)
			rule = "draw"
		case strings.HasPrefix(rule, "p"):
			k, err = strconv.Atoi(rule[len("p"):])
			rule = "permille"
		default:
			err = fmt.Errorf("unknown rule")
		}
		if err != nil || k < 0 || (rule == "permille" && k > 1000) {
			t.Fatalf("bad %s rule %q for tier %s: want all, both<k>, each<k>, <k> or p<permille>", what, part, name)
		}
		if rule == "permille" {
			// each node of the tier in each topic on its own, with probability k/1000: a node's
			// long-lived subnets when the topics are a slot's active subnets of many
			for i := lo; i < hi; i++ {
				for s := range topics {
					m[s][i] = drawRNG.IntN(1000) < k
				}
			}
			continue
		}
		if (rule == "both" && k > hi-lo) || (rule == "each" && k*topics > hi-lo) {
			t.Fatalf("%s %q: tier %s has %d nodes", what, part, name, hi-lo)
		}
		if rule == "draw" {
			if k > topics {
				t.Fatalf("%s %q: there are %d topics", what, part, topics)
			}
			for i := lo; i < hi; i++ {
				for _, s := range drawRNG.Perm(topics)[:k] {
					m[s][i] = true
				}
			}
			continue
		}
		for s := range m {
			first := lo
			if rule == "each" {
				first = lo + s*k
			}
			for i := first; i < first+k; i++ {
				m[s][i] = true
			}
		}
	}
	return m, false
}

// buildSmallWorkload makes every message's frames. A vote is the whole arm's one frame, or
// segment's group (the payload cell's cut, cell's Config.segment), and every vote must have the variant's arm's
// frame count and completion count: the router options that take a group's frame count read them
// from the arm. A background kind's message is whole in every arm, one frame completing it, but for
// a kind of SMSG_SG_KINDS, whose messages are groups cut to its shape; with the votes among
// SMSG_SG_KINDS, each vote is one uncoded chunk (segmentOne).
func buildSmallWorkload(t cell.TB, cfg smallConfig, v *cell.MeshVariant, segment func(cell.TB, []byte, consensus.Slot) (cell.WireArm, int),
	segmentOne func(cell.TB, []byte, consensus.Slot, bool) cell.WireArm, segmentShaped func(cell.TB, []byte, consensus.Slot, cell.GroupShape, bool) cell.WireArm,
	tiers []cell.LinkTier, n int, seed uint64) smallWorkload {
	t.Helper()
	votes := cfg.count * cfg.subnets
	perSlot := votes
	for _, b := range cfg.bg {
		perSlot += b.topics * b.count
	}
	total := perSlot * cfg.slots
	w := smallWorkload{
		msgs:     make([][][]byte, total),
		pub:      make([]int, total),
		offset:   make([]time.Duration, total),
		index:    make(map[trace.Digest]int32, total*len(v.Arm.Msgs)),
		ownFrame: make(map[*byte]int32, total*len(v.Arm.Msgs)),
		isAgg:    make([]bool, n),
		class:    make([]string, n),
		need:     make([]int, total),
		perSlot:  perSlot,
		votes:    votes,
		kind:     make([]int, total),
		size:     make([]int, total),
		subnet:   make([]int, total),

		voteRules: scenario.Getenv("SMSG_VOTE_RULES"),
	}
	vk := smallKind{spec: smallKindSpec{name: "votes", topics: cfg.subnets, count: cfg.count, bytes: cfg.bytes, at: cfg.release,
		cutoff: cfg.deadline, members: cfg.members}, sg: cfg.sgKinds["votes"]}
	if vk.sg {
		vk.shape = cell.GroupShape{K: 1} // one uncoded chunk (the cut below); SMSG_SEG_SHAPES names only SMSG_BG's kinds
	}
	vk.member, vk.all = smallMembers(t, "SMSG_MEMBERS", cfg.members, cfg.subnets, tiers, n, seed, 0x5a11_0004)
	w.kinds = append(w.kinds, vk)
	w.member, w.allMember = vk.member, vk.all
	w.ownTopics = !w.allMember || cfg.subnets > 1
	first := votes
	for c, b := range cfg.bg {
		k := smallKind{spec: b, first: first, sg: cfg.sgKinds[b.name], sukun: cfg.sgSukun && cfg.sgKinds[b.name],
			shape: cfg.segShapes[b.name]}
		k.member, k.all = smallMembers(t, "SMSG_BG kind "+b.name+"'s members", b.members, b.topics, tiers, n, seed, 0x5a11_0200+uint64(c)) // lint:ignore uintcast -- c is a small kind index.
		w.kinds = append(w.kinds, k)
		first += b.topics * b.count
	}
	// Three streams for the votes, so that a change in one draw leaves the others as they were; the
	// background kinds draw from streams of their own, so the votes' draws are the same with or
	// without them.
	pubRNG := rand.New(rand.NewPCG(seed, 0x5a11_0001))
	timeRNG := rand.New(rand.NewPCG(seed, 0x5a11_0002))
	aggRNG := rand.New(rand.NewPCG(seed, 0x5a11_0003))
	if cfg.aggTier != "" {
		lo, hi, _ := cell.TierRange(tiers, cfg.aggTier)
		for i := lo; i < hi; i++ {
			w.aggs = append(w.aggs, i)
		}
	} else {
		w.aggs = aggRNG.Perm(n)[:cfg.aggregators]
	}
	sort.Ints(w.aggs)
	for _, a := range w.aggs {
		w.isAgg[a] = true
	}
	pubLo, pubHi, _ := cell.TierRange(tiers, cfg.pubTier)
	if tiers != nil {
		of := cell.TierOf(tiers)
		for i := range n {
			w.class[i] = tiers[of[i]].Name
		}
		for _, tr := range tiers {
			w.classes = append(w.classes, tr.Name)
		}
	} else {
		for i := range n {
			w.class[i] = "home"
			if i < len(v.Uplinks) && v.Uplinks[i] >= 500*simlibp2p.OneMbps {
				w.class[i] = "dc"
			}
		}
		w.classes = []string{"home", "dc"}
	}
	// The proposers: one node of the tier a slot for every kind with pubs=proposer:<tier>, drawn slot
	// by slot over the tiers in name order.
	proposer := map[string][]int{}
	for _, b := range cfg.bg {
		if b.proposer {
			proposer[b.pubTier] = nil
		}
	}
	propTiers := make([]string, 0, len(proposer))
	for name := range proposer {
		propTiers = append(propTiers, name)
	}
	sort.Strings(propTiers)
	streams := smallProposerStreams(t, propTiers, seed, rand.New(rand.NewPCG(seed, 0x5a11_0005)))
	for range cfg.slots {
		for _, name := range propTiers {
			lo, hi, _ := cell.TierRange(tiers, name)
			proposer[name] = append(proposer[name], lo+streams[name].IntN(hi-lo))
		}
	}
	bgPubRNG := make([]*rand.Rand, len(cfg.bg))
	for c := range bgPubRNG {
		bgPubRNG[c] = rand.New(rand.NewPCG(seed, 0x5a11_0100+uint64(c))) // lint:ignore uintcast -- c is a small kind index.
	}
	add := func(k int, frames [][]byte) {
		w.msgs[k] = frames
		for j, f := range frames {
			d := trace.DigestOf(f)
			if _, dup := w.index[d]; dup {
				t.Fatalf("message %d: a digest twice", k)
			}
			w.index[d] = int32(w.frames)              // lint:ignore uintcast -- below the cell's frame count.
			w.frameMsg = append(w.frameMsg, int32(k)) // lint:ignore uintcast -- k is below the cell's message count.
			w.frameIdx = append(w.frameIdx, int32(j)) // lint:ignore uintcast -- j is below a message's frame count.
			if len(f) > 0 {
				w.ownFrame[&f[0]] = int32(k) // lint:ignore uintcast -- k is below the cell's message count.
			}
			w.frames++
		}
	}
	compress := scenario.Getenv("SEGMENT_COMPRESS_FIRST") != ""
	need := v.Arm.CompleteAt()
	allVotes := votes * cfg.slots
	stagPubs := make([][]int, len(w.kinds)) // a staggered kind's current committee's aggregators
	stagOutside := 0                        // aggregators outside their committee's vote subnet
	for k := range total {
		s, j := k/perSlot, k%perSlot
		if j >= votes {
			// A background kind's message: the kind c whose messages hold place j, its m-th.
			c := len(w.kinds) - 1
			for w.kinds[c].first > j {
				c--
			}
			b := w.kinds[c].spec
			m := j - w.kinds[c].first
			w.kind[k], w.subnet[k], w.need[k] = c, m%b.topics, 1
			// Seeds apart from the votes' (below 2^39) and from one another.
			ps := seed<<40 ^ (1<<39 | uint64(c)<<32 | uint64(s)<<16 | uint64(m)) // lint:ignore uintcast -- small kind, slot and message indices.
			w.size[k] = b.bytesIn(s)
			if w.kinds[c].sg {
				// A kind of SMSG_SG_KINDS: each message a group cut to the kind's shape, at the vote's slot
				// numbering, whose frames go to seacast-go (sg.go).
				wp := network.HighEntropyPayload(w.size[k], ps)
				if compress {
					wp = snappy.Encode(nil, wp)
				}
				// smallSGShapes gives every kind of SMSG_SG_KINDS a shape.
				sh := w.kinds[c].shape
				if sh.K == 0 {
					t.Fatalf("kind %s of SMSG_SG_KINDS has no shape (smallSGShapes)", b.name)
				}
				// SMSG_SEG_SHAPES: the kind's own shape, whatever the arm's (cell.ShapedArm checks it).
				arm := segmentShaped(t, wp, consensus.Slot(10000+s), sh, w.kinds[c].cutPrefix()) // lint:ignore uintcast -- s is a small slot number.
				w.need[k] = sh.K
				for _, f := range arm.Msgs {
					w.kinds[c].wire += len(f)
					w.kinds[c].msgs++
				}
				add(k, arm.Msgs)
			} else {
				whole := cell.WholeArm(t, network.HighEntropyPayload(w.size[k], ps)).Msgs
				add(k, whole)
				w.kinds[c].wire += len(whole[0])
				w.kinds[c].msgs++
			}
			w.offset[k] = b.at
			switch {
			case b.stagger.positions > 0:
				// A committee's aggregators: distinct nodes of the kind's publishers, drawn at its
				// position 0 (stagger.go); position p released p steps later.
				pos := m % b.stagger.positions
				if pos == 0 {
					lo, hi := 0, n
					if b.pubTier != "" {
						lo, hi, _ = cell.TierRange(tiers, b.pubTier)
					}
					if hi-lo < b.stagger.positions {
						t.Fatalf("SMSG_BG kind %s: %d aggregators a committee from %d nodes", b.name, b.stagger.positions, hi-lo)
					}
					stagPubs[c] = bgPubRNG[c-1].Perm(hi - lo)[:b.stagger.positions]
					for p := range stagPubs[c] {
						stagPubs[c][p] += lo
					}
				}
				w.pub[k] = stagPubs[c][pos]
				_, w.offset[k] = b.stagger.times(b.at, pos)
				if !w.kinds[0].member[m/b.stagger.positions%cfg.subnets][w.pub[k]] {
					stagOutside++
				}
			case b.proposer:
				w.pub[k] = proposer[b.pubTier][s]
			case b.pubTier != "":
				lo, hi, _ := cell.TierRange(tiers, b.pubTier)
				w.pub[k] = lo + bgPubRNG[c-1].IntN(hi-lo)
			case b.pubMix != nil:
				w.pub[k] = drawSmallMix(b.pubMix, tiers, bgPubRNG[c-1])
			default:
				w.pub[k] = bgPubRNG[c-1].IntN(n)
			}
			continue
		}
		// A vote: its number over the cell's votes, x, is k when there is no background.
		x := s*votes + j
		w.subnet[k], w.need[k] = j%cfg.subnets, need
		payload := network.HighEntropyPayload(cfg.bytes, seed<<40^uint64(x)) // lint:ignore uintcast -- x is a small message index.
		if cfg.q6Payloads {
			// cell.ConfigFromEnv's build: message m = x+1 has seed 11 if m is 1, else 1000+m.
			ps := uint64(11)
			if x > 0 {
				ps = uint64(1000 + x + 1) // lint:ignore uintcast -- x is a small message index.
			}
			payload = network.MainnetLikePayload(cfg.bytes, ps)
		}
		var arm cell.WireArm
		switch {
		case cfg.sgKinds["votes"]:
			// One uncoded chunk on seacast-go (SMSG_SG_KINDS with votes), cut as the sc arms cut a vote, at
			// the vote's slot numbering, its frame carrying the structured prefix, as the background kinds'
			// above.
			wp := payload
			if compress {
				wp = snappy.Encode(nil, payload)
			}
			arm = segmentOne(t, wp, consensus.Slot(10000+s), true) // lint:ignore uintcast -- s is a small slot number.
			if len(arm.Msgs) != 1 || arm.CompleteAt() != 1 {
				t.Fatalf("message %d: a vote cut into %d frames completing at %d, want one", k, len(arm.Msgs), arm.CompleteAt())
			}
			w.need[k] = 1
		case v.ArmName == "whole":
			arm = cell.WholeArm(t, payload)
			w.need[k] = 1
		default:
			wp := payload
			if compress {
				wp = snappy.Encode(nil, payload)
			}
			slot := consensus.Slot(10000 + s) // lint:ignore uintcast -- s is a small slot number.
			if cfg.q6Payloads {
				// The payload cell's slots too (cell.ConfigFromEnv's build): the slot is in every message id,
				// and ids seed the router's hash-based draws, so a replay needs the same ones.
				slot = consensus.Slot(2048)
				if x > 0 {
					slot = consensus.Slot(4096 + x + 1) // lint:ignore uintcast -- x is a small message index.
				}
			}
			arm, _ = segment(t, wp, slot)
		}
		if !cfg.sgKinds["votes"] && (len(arm.Msgs) != len(v.Arm.Msgs) || arm.CompleteAt() != need) {
			t.Fatalf("message %d: %d frames completing at %d, the arm's %d at %d: set SEGMENT_FIXED_COUNT (and SEGMENT_PAYLOAD_BYTES to SMSG_BYTES)",
				k, len(arm.Msgs), arm.CompleteAt(), len(v.Arm.Msgs), need)
		}
		add(k, arm.Msgs)
		for _, f := range arm.Msgs {
			w.voteWire += len(f)
			w.voteFrames++
		}
		switch {
		case cfg.fixedPublisher >= 0:
			w.pub[k] = cfg.fixedPublisher
		case cfg.fixedPublisher == -2:
			w.pub[k] = x * n / allVotes
		case cfg.fixedPublisher == -3:
			w.pub[k] = pubLo + pubRNG.IntN(pubHi-pubLo)
		case cfg.fixedPublisher == -4:
			w.pub[k] = drawSmallMix(cfg.pubMix, tiers, pubRNG)
		default:
			w.pub[k] = pubRNG.IntN(n)
		}
		w.offset[k] = cfg.release
		if cfg.spread > 0 {
			w.offset[k] += time.Duration(timeRNG.Int64N(int64(cfg.spread)))
		}
	}
	if stagOutside > 0 {
		t.Logf("      aggregators outside their committee's vote subnet: %d (they collect only the votes they publish)", stagOutside)
	}
	return w
}

// smallCPU is a node's verification CPU: at most workers validations at once, each holding a
// worker for cost of virtual time. The node's own messages pass at once, as Prysm accepts its own
// attestation (beacon-chain/sync/validate_beacon_attestation.go). Its channel is made inside the
// cell's bubble, where newSmallCPUs runs: a goroutine waiting on a channel made outside the bubble
// is not durably blocked, and virtual time stops advancing. busy and calls are charged when a
// validation ends, so at a slot's boundary at most one service time per worker is counted in the
// slot after the one it began in.
type smallCPU struct {
	self  peer.ID
	cost  time.Duration
	sem   chan struct{}
	mu    sync.Mutex
	busy  time.Duration
	calls int
	waits []time.Duration
}

// newSmallCPU is one node's CPU. Make it in the node's bubble: its validators wait on its channel.
func newSmallCPU(cfg smallConfig) *smallCPU {
	return &smallCPU{cost: cfg.verify, sem: make(chan struct{}, cfg.workers)}
}

func (c *smallCPU) validate(ctx context.Context, from peer.ID, _ *pubsub.Message) pubsub.ValidationResult {
	if from == c.self && c.self != "" {
		return pubsub.ValidationAccept
	}
	t0 := time.Now()
	select {
	case c.sem <- struct{}{}:
	case <-ctx.Done():
		return pubsub.ValidationIgnore
	}
	wait := time.Since(t0)
	time.Sleep(c.cost)
	<-c.sem
	c.mu.Lock()
	c.busy += c.cost
	c.calls++
	c.waits = append(c.waits, wait)
	c.mu.Unlock()
	return pubsub.ValidationAccept
}

// reset starts the node's counts afresh for the next slot and returns what they were.
func (c *smallCPU) reset() (busy time.Duration, calls int, waits []time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	busy, calls, waits = c.busy, c.calls, c.waits
	c.busy, c.calls, c.waits = 0, 0, nil
	return busy, calls, waits
}

// smallTracer is a node's own tracer: each workload message's arrival, the moment pubsub delivers
// the message's need-th distinct frame (before the subscription's buffer, which can drop; for one
// frame a message, its first delivery), and the rejections by reason, which the byte counters
// cannot show (a throttled or queue-full validation).
type smallTracer struct {
	trace.Noop                // the RawTracer events it doesn't read
	w          *smallWorkload // read only
	arr        []atomic.Int64 // this node's row of arrivals, virtual UnixNano, 0 = none
	mu         sync.Mutex
	got        []bool  // the frames delivered, by frame number (under mu)
	held       []int32 // each message's distinct frames delivered (under mu)
	reason     map[string]int
	self       int                    // this node
	rec        *smallRecords          // the publishers' sends (SendRPC)
	mesh       *trace.RecordingTracer // this node's mesh per topic, read at its own pushes
	// rxKind and txKind are this node's data bytes by kind since the slot's start (take): every
	// rpc.Publish received, duplicates included, and every one handed to its writers (a relay's
	// forwards and answers too, and a frame the writer later cancels), by its topic's kind.
	rxKind, txKind []atomic.Int64
	// tl is SMSG_TIMELINE_MS's counters (timeline.go), shared by every node; nil without it.
	tl *smallTimeline
	// sgRouted counts the frames of SMSG_SG_KINDS's messages pubsub delivered, which their kinds' topics never carry:
	// such a delivery is no arrival (sg.go). Nil without the knob.
	sgRouted *atomic.Int64
	// order is SMSG_ORDER's record, shared by every node; nil without it.
	order *smallOrder
	// gate is SMSG_VOTE_RULES (orbit.go), shared by every node; nil without it.
	gate *smallVoteGate
}

func newSmallTracer(w *smallWorkload, arr []atomic.Int64) *smallTracer {
	return &smallTracer{w: w, arr: arr, got: make([]bool, w.frames), held: make([]int32, len(w.msgs)), reason: make(map[string]int),
		rxKind: make([]atomic.Int64, len(w.kinds)), txKind: make([]atomic.Int64, len(w.kinds))}
}

// countKind adds each rpc.Publish's data to its topic's kind. A topic outside the workload adds
// nothing, so the kinds' sum falls short of the recording tracer's (the report counts such nodes).
func (r *smallTracer) countKind(rpc *pubsub.RPC, to []atomic.Int64) {
	for _, m := range rpc.Publish {
		if c, ok := r.w.topicKind[m.GetTopic()]; ok {
			to[c].Add(int64(len(m.Data)))
		}
	}
}

// RecvRPC counts the data received by kind (piece 3's bytes by kind).
func (r *smallTracer) RecvRPC(rpc *pubsub.RPC) {
	if rpc != nil {
		r.countKind(rpc, r.rxKind)
		if r.tl != nil {
			r.tl.count(r.self, r.w.topicKind, rpc, false)
		}
	}
}

func (r *smallTracer) DeliverMessage(msg *pubsub.Message) {
	f, ok := r.w.index[trace.DigestOf(msg.Data)]
	if !ok {
		return
	}
	k := r.w.frameMsg[f]
	if r.sgRouted != nil && r.w.kinds[r.w.kind[k]].sg {
		r.sgRouted.Add(1)
		return
	}
	if r.order != nil && r.order.on[r.w.kind[k]] {
		r.order.add(r.self, k, r.w.frameIdx[f], msg.ReceivedFrom, orderNoMark)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.got[f] {
		return
	}
	r.got[f] = true
	r.held[k]++
	if int(r.held[k]) == r.w.need[k] && r.arr[k].Load() == 0 {
		r.arr[k].Store(time.Now().UnixNano())
		r.gate.has(r.self, k)
	}
}

func (r *smallTracer) RejectMessage(_ *pubsub.Message, reason string) {
	r.mu.Lock()
	r.reason[reason]++
	r.mu.Unlock()
}

func (r *smallTracer) take() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.reason
	r.reason = make(map[string]int)
	return out
}

// resetKinds starts the bytes by kind over, at a slot's start.
func (r *smallTracer) resetKinds() {
	for c := range r.rxKind {
		r.rxKind[c].Store(0)
		r.txKind[c].Store(0)
	}
}

// DuplicateMessage records a copy of a frame the node holds under SMSG_ORDER, for a kind it names; otherwise nothing.
func (r *smallTracer) DuplicateMessage(msg *pubsub.Message) {
	if r.order == nil {
		return
	}
	f, ok := r.w.index[trace.DigestOf(msg.Data)]
	if !ok {
		return
	}
	if k := r.w.frameMsg[f]; r.order.on[r.w.kind[k]] && !r.w.kinds[r.w.kind[k]].sg {
		r.order.add(r.self, k, r.w.frameIdx[f], msg.ReceivedFrom, orderNoMark)
	}
}

// SendRPC counts the publisher's sends of its own frames: at the release, the push to its mesh (or to
// its fanout, outside the subnet); later, its answers.
func (r *smallTracer) SendRPC(rpc *pubsub.RPC, _ peer.ID) {
	if rpc == nil {
		return
	}
	r.countKind(rpc, r.txKind)
	if r.tl != nil {
		r.tl.count(r.self, r.w.topicKind, rpc, true)
	}
	if r.rec == nil {
		return
	}
	for _, m := range rpc.Publish {
		if len(m.Data) == 0 {
			continue
		}
		k, ok := r.w.ownFrame[&m.Data[0]]
		if !ok || r.w.pub[k] != r.self {
			continue
		}
		if time.Now().UnixNano() == r.rec.pub[k].Load() {
			r.rec.push[k].Add(1)
			if r.mesh != nil && r.rec.meshAt[k].Load() == 0 {
				r.rec.meshAt[k].Store(int32(len(r.mesh.MeshPeerIDsInTopic(m.GetTopic())) + 1)) // lint:ignore uintcast -- a mesh's size.
			}
		} else {
			r.rec.later[k].Add(1)
		}
	}
}

// smallRecords is every (node, message) arrival and every message's release, in virtual UnixNano;
// zero is "not yet". A node's row is written by its tracer only.
type smallRecords struct {
	arr [][]atomic.Int64
	pub []atomic.Int64
	// Each message's frames sent by its publisher, at the release (the push: gossipsub's mesh, or its
	// fanout when the publisher is outside the subnet) and later (answers to IWANT).
	push, later []atomic.Int32
	// meshAt is each message's publisher's mesh on the message's topic at its first push at the
	// release, plus one (0: no push), as the publisher's recording tracer holds it. The tracer and
	// the push run on the router's goroutine, so no graft or prune falls between them. A known
	// answer: a whole message's publisher pushes to its whole mesh.
	meshAt []atomic.Int32
	// aggSet is each staggered aggregate's vote set, kept at its release; skipped says the aggregator
	// sent nothing (skip=covered). subset is each node's subset rule (ignore=subset), nil without it.
	aggSet  []atomic.Pointer[[]uint64]
	skipped []atomic.Bool
	subset  []*smallSubsetRule
}

// smallSlotStart is what a slot's report compares against: the counters at the slot's start.
type smallSlotStart struct {
	at   time.Time
	link []uint64
	mesh []int
	wire wireSnap
	// ignored is what the nodes had ignored at gossipsub's limits a peer and heartbeat.
	ignored pubsub.ControlLimitStat
}

func runSmall(t cell.TB, b cell.Bubble, cfg smallConfig, v *cell.MeshVariant, p cell.DiffusionParams, w smallWorkload) {
	t.Helper()
	wall := time.Now()
	cell.ApplyInitialCWND(t)
	n := p.N
	total := len(w.msgs)
	allVotes := w.votes * cfg.slots
	t.Logf("small messages: arm %s, %d nodes, %d slots of %d messages of %d B (wire %.0f B mean), spread %v, cutoff %v after the slot's start, %d aggregators %v, verify %v x %d workers, validation queue %d, publishers %s, heartbeat phase %q (applied after the arm's options), seed %d",
		v.ArmName, n, cfg.slots, cfg.count, cfg.bytes, float64(w.voteWire)/float64(allVotes), cfg.spread, cfg.deadline, cfg.aggregators, smallAggsName(cfg, w),
		cfg.verify, cfg.workers, cfg.validateQueue, smallPublishersName(cfg), smallHeartbeatPhase(), p.Seed)
	if per := len(w.msgs[0]); per > 1 {
		t.Logf("      frames: %d a message (%.0f B wire mean), a message arrives at a node holding %d of them", per, float64(w.voteWire)/float64(w.voteFrames), w.need[0])
	}
	if cfg.release > 0 {
		t.Logf("      votes released %v after the slot's start, each at its spread draw after that", cfg.release)
	}
	if !w.allMember || cfg.subnets > 1 {
		t.Logf("      subnets: %d, each with %d messages a slot (message j of a slot in subnet j mod %d); members %q: %s",
			cfg.subnets, cfg.count, cfg.subnets, cfg.members, smallMembersLine(w))
	}
	for c := 1; c < len(w.kinds); c++ {
		t.Logf("      background %s", smallKindLine(w, c))
		if st := w.kinds[c].spec.stagger; st.positions > 0 {
			t.Logf("        kind %s, staggered: %s", w.kinds[c].spec.name, st.String())
		}
	}
	if v.ArmName == "phase" && len(w.kinds) > 1 {
		scope := "the vote topics only; a background kind's ids are pushed and asked as stock gossipsub's"
		if v.PhaseMatch == nil {
			scope = "every topic, the background kinds' too (SMSG_PHASE_ALL)"
		}
		if scenario.Getenv("SMSG_PHASE_ALL") == "0" {
			scope = "no topic (SMSG_PHASE_ALL=0): every topic's ids, the votes' too, are pushed and asked as stock gossipsub's"
		}
		t.Logf("      phase forwarding and its pull rules: %s", scope)
	}
	if v.Fast != nil {
		fast := 0
		for i := range n {
			if v.PushDegree(i) == v.FastR {
				fast++
			}
		}
		t.Logf("      relays at the fast push degree %d: %d nodes, node 0 among them if its uplink is (this driver's rule; the line above is the Q6 cell's)", v.FastR, fast)
	}
	rec := smallRecords{arr: make([][]atomic.Int64, n), pub: make([]atomic.Int64, total),
		push: make([]atomic.Int32, total), later: make([]atomic.Int32, total), meshAt: make([]atomic.Int32, total),
		aggSet: make([]atomic.Pointer[[]uint64], total), skipped: make([]atomic.Bool, total)}
	for _, kd := range w.kinds {
		if kd.spec.stagger.subset && rec.subset == nil {
			// Outside the bubbles, shared by every partition's: they hold no channel or timer.
			rec.subset = newSmallSubsetRules(&w, &rec, n)
		}
	}
	for i := range n {
		rec.arr[i] = make([]atomic.Int64, total)
	}

	// The nodes' tracers hold no channel or timer, so they are made here, outside the bubbles, and
	// shared by every partition's steps over the whole network.
	tracers := make([]*trace.RecordingTracer, n)
	own := make([]*smallTracer, n)
	w.topicKind = make(map[string]int)
	for c, k := range w.kinds {
		for s := range k.spec.topics {
			w.topicKind[w.kindTopic(c, s)] = c
		}
	}
	pp, wishes := smallPushPull(t, v, w.kinds, w.topicKind, w.class, w.classes) // SMSG_PP_KINDS, nil without it
	if pp != nil {
		v.Plus.Pull = pp
	}
	order := newSmallOrder(&w, cfg.order, n) // SMSG_ORDER's record, nil without it
	for i := range tracers {
		tracers[i] = trace.NewRecordingTracer()
		tracers[i].CountersOnly()
		own[i] = newSmallTracer(&w, rec.arr[i])
		own[i].self, own[i].rec, own[i].mesh, own[i].order = i, &rec, tracers[i], order
	}
	nodeLines, startGrid := smallSwitch(t, "SMSG_NODE_LINES"), smallSwitch(t, "SMSG_START_GRID")
	beats := newSmallBeats(n)
	gate := newSmallVoteGate(t, &w, cfg, n) // SMSG_VOTE_RULES, nil without it
	if gate != nil {
		t.Logf("      vote rules (SMSG_VOTE_RULES=%s): a vote leaves when its voter has the slot's block, or at %v; held in validation until the node has the block: %t", w.voteRules, cfg.release, gate.hold)
		for i := range own {
			own[i].gate = gate
		}
	}
	// SMSG_PEER_TRACE=1: each node's log of its peers' lifecycle (diag.PeerTraces), also made
	// outside the bubbles.
	pt := diag.NewPeerTraces(t, n)
	cut := newSmallCut(t, &w, n, p.Seed)          // SMSG_CUTOFF_PCT, nil without it
	silent := newSmallSilent(t, &w, cut, p.Seed)  // SMSG_SILENT_PCT or SMSG_FAILING, nil without them
	adopt := newSmallAdopt(t, v, &w, cut, p.Seed) // SMSG_ADOPT, nil without it
	windows := newSmallWindows()
	choices := newSmallChoices(t, v, &w, silent, p) // SEGMENT_ASK_ORDER's choices, nil without it
	onHost, pubsubHost := wishes.onHost(cut.onHost(pt.OnHost())), failFirstOpen(t, n)
	var sg *smallSG // SMSG_SG_KINDS (sg.go), made once the partitions are known, before any bubble
	perNodeOpts := func(t cell.TB) func(i int) []pubsub.Option {
		return func(i int) []pubsub.Option {
			// No WithRequestObservation: its ledger never expires and no decision reads it.
			opts := []pubsub.Option{pubsub.WithRawTracer(tracers[i]), pubsub.WithRawTracer(own[i]),
				pubsub.WithValidateQueueSize(cfg.validateQueue)}
			opts = append(opts, pt.Opts(i)...)
			opts = append(opts, cell.StructuredIDOpts()...)
			opts = append(opts, v.PubsubOpts(t, i)...)
			// Last: the phase arm's WithGossipSubParams overwrites every parameter, the
			// heartbeat's initial delay with them, so placed before it the per-node heartbeat
			// phase would leave the arm in lockstep: every mesh would form at the same heartbeat, from
			// the peers whose subscriptions arrived first, which are the nearest.
			opts = append(opts, gossipsub.PaceOpts(t, i, p.Seed)...)
			beats.note(i, p.Seed)
			opts = append(opts, cut.opts()...)
			opts = append(opts, silent.opts(i)...)
			if sg != nil {
				// The node's seacast-go settings, at the phase arm's push degree; its binding starts on the host
				// once the subnets have settled.
				sg.opts(i, v.PushDegree(i), v.Uplinks[i])
			}
			return opts
		}
	}
	// SMSG_PARTS=<K>: the nodes in K partitions, each its own bubble, joined by an
	// exchange in windows of SMSG_WINDOW_US (smallParts). Without it, one bubble, as always.
	parts, window := smallParts(t, cfg, v, p)
	if sg = newSmallSG(t, cfg, &w, &rec, own, tracers, n, parts, p.Seed); sg != nil {
		if v.ArmName == "whole" {
			sg.besideWhole(cfg.sgPace)
		}
		sg.order = order
		t.Logf("      %s", sg.kindsLine())
		if l := sg.woofSetup(); l != "" {
			t.Logf("      %s", l)
		}
		if sg.seacast != nil { // a node's settings at push degree 0, for the row's line
			t.Logf("      %s", sg.seacastSetup(v.Uplinks, sg.cp.NodeConfig(0, 0, 0)))
		}
		if l := sg.stripeLine(v.Uplinks); l != "" {
			t.Logf("      %s", l)
		}
	}
	var pn *network.Partitioned
	var partCfg network.NetworkConfig
	if parts > 0 {
		pn = network.NewPartitioned(n, parts, window, p.Seed)
		partCfg = cell.NetworkConfigOf(t, cell.NetworkSpec{Links: cell.MeshLinksLogged(t, n, p.Rate), Edges: cell.MeshGraph(t, n),
			Latency: simnet.StaticLatency(p.Latency), PerNodeOpts: perNodeOpts(t), OnHost: onHost, PubsubHost: pubsubHost})
	}
	// Shared by every partition: each node's CPU (made in its own bubble), each node's view of its
	// subscriptions, and the counts over every partition's goroutines.
	// SMSG_TIMELINE_MS (timeline.go): the slots' traffic and arrivals over time, counted by each node's
	// tracer; set before any bubble runs.
	tl := newSmallTimeline(t, cfg, n, len(w.kinds), parts)
	for i := range own {
		own[i].tl = tl
	}
	cpus := make([]*smallCPU, n)
	views := make([]smallNodeView, n)
	var foreign atomic.Int64
	released := make([]atomic.Int64, cfg.slots)
	skippedAggs := make([]atomic.Int64, cfg.slots) // staggered aggregates their aggregators did not send
	unsent := make([]atomic.Int64, cfg.slots)      // messages with after=block whose publisher had no block by the slot's end
	maxLag := make([]atomic.Int64, cfg.slots)

	// body runs the cell in one bubble (part 0, pn nil), or partition part's share of it. A step over
	// the whole network (a mesh check, a slot's resets and report) is nw.Global, which every
	// partition reaches at the same virtual instant after a settle; partition 0 takes it, and logs
	// what every partition would.
	body := func(t cell.TB, part int) {
		// pubsub's announceRetry sleepers (cell.RunDiffusion has the reason).
		defer func() {
			time.Sleep(cell.AnnounceRetryCeiling)
			b.Wait()
		}()
		cell.MemPhase("hosts")
		var nw *network.Network
		var stop func()
		if pn == nil {
			nw, stop = cell.NewNetwork(t, cell.NetworkSpec{
				Links:       cell.MeshLinksLogged(t, n, p.Rate),
				Edges:       cell.MeshGraph(t, n),
				Latency:     simnet.StaticLatency(p.Latency),
				PerNodeOpts: perNodeOpts(t),
				OnHost:      onHost,
				PubsubHost:  pubsubHost,
			})
		} else {
			nw, stop = pn.Build(t, part, partCfg)
		}
		var wg sync.WaitGroup
		defer stop()
		defer pt.Close(nw.Owns) // the trace's Identify readers, before the hosts close
		defer wg.Wait()

		for i := range n {
			if nw.Owns(i) {
				cpus[i] = newSmallCPU(cfg)
				gate.open(i)
			}
		}
		for c, kd := range w.kinds {
			if !kd.spec.stagger.subset {
				continue
			}
			// ignore=subset on a kind sent whole: each node's validator on the kind's topic.
			for i, ps := range nw.Pubsubs {
				if !nw.Owns(i) {
					continue
				}
				if err := ps.RegisterTopicValidator(w.kindTopic(c, 0), rec.subset[i].validate); err != nil {
					t.Fatal(err)
				}
			}
		}
		if cfg.verify > 0 {
			for i, ps := range nw.Pubsubs {
				if !nw.Owns(i) {
					continue
				}
				cpus[i].self = nw.Hosts[i].ID()
				for s := range cfg.subnets {
					// One CPU a node, whatever the subnet: its workers are shared.
					if err := ps.RegisterTopicValidator(w.topic(s), gate.validator(i, cpus[i].self, cpus[i].validate)); err != nil {
						t.Fatal(err)
					}
				}
			}
		}
		// A partition's run writes nothing to v, which every partition's bubble shares (cell.MeshVariant.PartRun).
		var run *cell.MeshRun
		if pn == nil {
			var ok bool
			if run, ok = v.Setup(t, nw, p).(*cell.MeshRun); !ok {
				t.Fatal("the Q6 variant's run is not a q6Run")
			}
		} else {
			run = v.PartRun(t, nw)
		}
		defer run.Cancel()
		cell.MemPhase("settle")
		var meshLine string
		if pn == nil {
			meshLine = run.Settle(t, tracers)
		} else {
			meshLine = run.SettlePart(t, tracers)
		}
		if nw.Leads() {
			t.Logf("      mesh settled: %s", meshLine)
		}
		cell.MemPhase("subnets")
		// The subnets. One subnet of every node is the setup's topic, which every node joined and
		// subscribed to. In any other cell every node cancels that subscription, and every subnet's
		// topic (w.topic) is joined by every node, for fanout, and subscribed to by its members only.
		// Each background kind's topics (w.kindTopic) are joined and subscribed to the same way, kind
		// after kind.
		topics := make([][][]*pubsub.Topic, len(w.kinds)) // [kind][topic][node]
		subsOf := make([][]*pubsub.Subscription, n)
		first := 0
		if !w.ownTopics {
			topics[0] = append(topics[0], run.Topics)
			for i := range n {
				if nw.Owns(i) {
					subsOf[i] = append(subsOf[i], run.Subs[i])
				}
			}
			first = 1
		} else {
			for i := range n {
				if nw.Owns(i) {
					run.Subs[i].Cancel()
				}
			}
		}
		// SMSG_SUB_BATCHES: a batch ends at the topic whose subscriptions bring the (node, topic) pairs
		// done to its share of all of them. Each batch but the last is followed by subGap of virtual
		// time and a wait, so its announcements (an RPC to every peer for each subscription) and the
		// heartbeat's grafts are delivered and acknowledged before the next batch writes its own.
		pairs := 0
		for c, k := range w.kinds {
			from := 0
			if c == 0 {
				from = first
			}
			for s := from; s < len(k.member); s++ {
				for i := range n {
					if k.member[s][i] {
						pairs++
					}
				}
			}
		}
		subbed, batch := 0, 1
		var batchEnds []int
		for c, k := range w.kinds {
			from := 0
			if c == 0 {
				from = first
			}
			for s := from; s < len(k.member); s++ {
				ts := make([]*pubsub.Topic, n)
				for i, ps := range nw.Pubsubs {
					if !nw.Owns(i) {
						continue
					}
					tp, err := ps.Join(w.kindTopic(c, s))
					if err != nil {
						t.Fatal(err)
					}
					ts[i] = tp
					if k.member[s][i] {
						sub, err := tp.Subscribe(pubsub.WithBufferSize(network.SubscriptionBuffer))
						if err != nil {
							t.Fatal(err)
						}
						subsOf[i] = append(subsOf[i], sub)
						defer sub.Cancel()
						subbed++
					}
				}
				topics[c] = append(topics[c], ts)
				if subbed < pairs && batch < cfg.subBatches && subbed*cfg.subBatches >= batch*pairs {
					time.Sleep(cfg.subGap)
					b.Wait()
					batchEnds = append(batchEnds, subbed)
					// a topic larger than a share ends more than one
					for batch < cfg.subBatches && subbed*cfg.subBatches >= batch*pairs {
						batch++
					}
				}
			}
		}
		if cfg.subBatches > 1 && nw.Leads() {
			t.Logf("      subscriptions (SMSG_SUB_BATCHES=%d): %d (node, topic) pairs in %d batches, ending after pairs %v and %d, with %v of virtual time and a wait after each but the last",
				cfg.subBatches, pairs, len(batchEnds)+1, batchEnds, subbed, cfg.subGap)
		}
		if w.multi() {
			// The meshes form again over the members, as JoinAndSubscribe lets them.
			time.Sleep(network.MeshFormation)
			b.Wait()
			for i := range n {
				if nw.Owns(i) {
					views[i] = smallViewOf(nw, w, i)
				}
			}
			nw.Global(func() {
				line, wrong, edges := smallSubnetMeshLine(nw, w, tracers, views)
				t.Logf("      subnets settled: %s", line)
				t.Logf("      peers at the check (K1's cause): %s", smallPeerStateLine(nw, views))
				for _, e := range edges {
					t.Logf("      an edge whose listed peers differ: %s", smallEdgeState(nw, views, e[0], e[1]))
				}
				if pt != nil {
					t.Logf("      peer trace (SMSG_PEER_TRACE): %s", pt.Summary(nw.Hosts))
					for _, e := range edges {
						t.Logf("      peer trace of an edge whose listed peers differ: %s", pt.Edge(e[0], e[1], nw.Hosts))
					}
				}
				if wrong > 0 {
					t.Errorf("K1: %d (node, topic) pairs where pubsub's view differs from the members, and mesh entries whose peer is not subscribed", wrong)
				}
			})
		}
		if cfg.setupOnly {
			cell.MemPhase("teardown")
			if nw.Leads() {
				t.Logf("      setup only (SMSG_SETUP_ONLY): the subnets have settled; no slot runs")
			}
			return
		}
		if sg != nil {
			// SMSG_SG_KINDS: the partition's nodes' bindings start on their hosts, with their links up, and stop
			// before the subscriptions and the hosts do. The stop comes first, so that a setup that fails after
			// making some (t.Fatalf) still stops them: stop passes over what setup didn't make.
			defer sg.stop(nw)
			sg.setup(t, nw)
		}

		ctx, cancel := context.WithTimeout(context.Background(), time.Duration(cfg.slots)*cfg.slot+network.NetworkOpTimeout)
		defer cancel()
		// Each node drains each of its subscriptions (arrivals are read at pubsub's delivery, by its
		// tracer).
		for i := range n {
			for _, sub := range subsOf[i] { // empty for another partition's node
				wg.Add(1)
				go func(sub *pubsub.Subscription) {
					defer wg.Done()
					smallDrain(ctx, w, sub, &foreign)
				}(sub)
			}
		}

		if wait := smallStartGridWait(t, time.Now()); wait > 0 {
			time.Sleep(wait)
			b.Wait()
		}
		t0 := time.Now()
		if nw.Leads() {
			t.Logf("      slots start at %v on the bubble's virtual clock", bubbleClock(t0))
		}
		tl.startOf(part, t0)
		prevUndelivered := 0
		for s := range cfg.slots {
			slotStart := t0.Add(time.Duration(s) * cfg.slot)
			time.Sleep(time.Until(slotStart))
			if sg != nil {
				sg.advance(t, nw, s)                     // the partition's nodes to the slot, before its releases
				sg.expire(ctx, t, nw, &wg, s, slotStart) // SMSG_EXPIRE's timers for the slot's groups
			}
			cell.MemPhase(fmt.Sprintf("slot%d", s+1))
			// Everything runnable at this instant runs before the counters are read and reset.
			b.Wait()
			var base smallSlotStart
			nw.Global(func() {
				for _, tr := range tracers {
					tr.ResetCounters()
				}
				for _, r := range own {
					r.take()
					r.resetKinds()
				}
				tl.startSlot(s, slotStart) // where the bytes by kind start over
				for _, c := range cpus {
					c.reset()
				}
				cell.UploadNewWindow(cell.HorizonReadsOf(nw).Ins)
				cell.Instruments.Rate().Reset()
				base = smallSlotStart{at: slotStart, link: network.DownlinkBytes(nw), mesh: cell.MeshSizes(tracers), wire: takeWireSnap(nw), ignored: gossipsub.IgnoredAtLimits(nw.Pubsubs)}
			})
			first, last := s*w.perSlot, (s+1)*w.perSlot
			released, maxLag, skippedAggs, unsent := &released[s], &maxLag[s], &skippedAggs[s], &unsent[s]
			for k := first; k < last; k++ {
				if !nw.Owns(w.pub[k]) {
					continue // another partition publishes it
				}
				wg.Add(1)
				go func(k int) {
					defer wg.Done()
					at := slotStart.Add(w.offset[k])
					switch {
					case gate != nil && w.isVote(k):
						var ok bool
						if at, ok = gate.leave(ctx, k, at); !ok {
							return
						}
					case w.kinds[w.kind[k]].spec.after && w.sentIn(w.kind[k], s):
						var ok bool
						if at, ok = gate.after(ctx, k, at, slotStart.Add(cfg.slot)); !ok {
							if ctx.Err() == nil {
								unsent.Add(1) // no block, no message: every pair of it is undelivered
							}
							return
						}
					default:
						timer := time.NewTimer(time.Until(at))
						defer timer.Stop()
						select {
						case <-ctx.Done():
							return
						case <-timer.C:
						}
					}
					if !w.sentIn(w.kind[k], s) {
						rec.skipped[k].Store(true) // slots=: this kind is not sent in this slot
						skippedAggs.Add(1)
						return
					}
					if w.kinds[w.kind[k]].spec.stagger.positions > 0 && !smallAggregate(t, &w, &rec, k, slotStart) {
						skippedAggs.Add(1) // should_broadcast_aggregate: covered, not sent
						return
					}
					pub := w.pub[k]
					rec.pub[k].Store(at.UnixNano()) // the release: delays are read from it
					if sg != nil && w.kinds[w.kind[k]].sg {
						// SMSG_SG_KINDS: the group goes out through the publisher's seacast-go node.
						if err := sg.publish(ctx, k, pub); err != nil {
							t.Errorf("message %d: %v", k, err)
							return
						}
					} else {
						// Every frame of the message in one batch, as the payload cell's driver publishes a group.
						var batch pubsub.MessageBatch
						for _, f := range w.msgs[k] {
							if err := topics[w.kind[k]][w.subnet[k]][pub].AddToBatch(ctx, &batch, f); err != nil {
								t.Errorf("message %d: %v", k, err)
								return
							}
						}
						if err := nw.Pubsubs[pub].PublishBatch(&batch); err != nil {
							t.Errorf("message %d: %v", k, err)
							return
						}
					}
					gate.has(pub, int32(k)) // lint:ignore uintcast -- k is below the cell's message count.
					released.Add(1)
					lag := int64(time.Since(at))
					for {
						m := maxLag.Load()
						if lag <= m || maxLag.CompareAndSwap(m, lag) {
							break
						}
					}
				}(k)
			}
			time.Sleep(time.Until(slotStart.Add(cfg.slot)))
			b.Wait()
			if sg != nil {
				sg.take(t, nw) // the partition's links and relations, for the slot's line
			}
			nw.Global(func() {
				if r, sk, un := int(released.Load()), int(skippedAggs.Load()), int(unsent.Load()); r+sk+un != last-first {
					t.Errorf("slot %d: %d of %d messages published by the slot's end, %d skipped, %d without their block", s+1, r, last-first, sk, un)
				}
				prevUndelivered = smallSlotReport(t, cfg, v, nw, w, &rec, s, first, last, base, tracers, own, cpus, prevUndelivered,
					time.Duration(maxLag.Load()))
				if startGrid || cut != nil {
					smallProposerReport(t, nw, w, first, cut, beats, base.at)
				}
				cut.report(t, w, &rec, first, base.at, cfg.deadline, n)
				gate.report(t, &rec, cut, s, first, base.at, cfg.slot, cfg.release, cfg.deadline, n)
				smallSlotsReport(t, &w, &rec, gate, s, first, n, base.at.Add(cfg.slot))
				if nodeLines {
					smallNodeLines(t, &w, &rec, own, cut, first, base.at, base.link, network.DownlinkBytes(nw))
					t.Logf("        %s", smallIgnoredLine(base.ignored, gossipsub.IgnoredAtLimits(nw.Pubsubs)))
				}
				for _, l := range windows.lines(t, &w, cut, func(i int) (pubsub.RequestRulesStat, map[string]pubsub.RequestWindowStat, bool) {
					return smallRequestsOf(nw.Pubsubs[i])
				}) {
					t.Logf("        %s", l)
				}
				adopt.report(t, w, own, &rec, cut, first, base.at, cfg.deadline, func(i int) int64 { return cell.UploadStatsOf(nw.Pubsubs[i]).AllBytes },
					func(i int) (wrong []string, of int) { return v.Plus.Runs(i, nw.Pubsubs[i]) })
				adopt.extension(t, v.Plus.PushPull(), n, func(i int) peer.ID { return nw.Hosts[i].ID() }, func(i int) []peer.ID { return nw.Hosts[i].Network().Peers() },
					func(i int) ([]peer.ID, bool) { return nw.Pubsubs[i].PushPullPeers() })
				// Gossipsub-Plus's counters over every node since the cell's start; none on stock gossipsub.
				for _, l := range v.Plus.Lines(nw.Pubsubs, w.class, w.classes) {
					t.Logf("        %s", l)
				}
				if l := silent.line(); l != "" {
					t.Logf("        %s", l)
				}
				for _, l := range choices.lines() {
					t.Logf("        %s", l)
				}
				if sg != nil {
					t.Logf("%s", sg.line(t, s))
					t.Logf("%s", sg.firstLine(s))
					for _, l := range append([]string{sg.custodyLine(s), sg.voteCustodyLine(s), sg.columnsLine(s), sg.aggLine(s), sg.expireLine(s)},
						sg.diagLines(s, first, slotStart)...) {
						if l != "" {
							t.Logf("%s", l)
						}
					}
				}
				if order != nil {
					hostIdx := make(map[peer.ID]int, len(nw.Hosts))
					for i, h := range nw.Hosts {
						hostIdx[h.ID()] = i
					}
					idx := func(p peer.ID) int {
						if i, ok := hostIdx[p]; ok {
							return i
						}
						return -1
					}
					t.Logf("%s", order.line(&w, &rec, s, func(c int) string {
						if w.kinds[c].sg {
							return "seacast-go"
						}
						return "the fork"
					}, idx))
					if cfg.orderDump != "" {
						if err := order.dump(cfg.orderDump, &w, &rec, s, idx); err != nil {
							t.Errorf("SMSG_ORDER_DUMP: %v", err)
						}
					}
				}
				cell.MemCheck(t, s+1)
			})
		}
		cell.MemPhase("teardown")
		if f := foreign.Load(); f > 0 && nw.Leads() {
			t.Errorf("%d deliveries of messages outside the workload", f)
		}
		cancel()
	}
	if pn == nil {
		b.Test(func(t cell.TB) { body(t, 0) })
	} else {
		var pw sync.WaitGroup
		for part := range parts {
			pw.Add(1)
			go func() {
				defer pw.Done()
				b.Test(func(t cell.TB) { body(t, part) })
			}()
		}
		pw.Wait()
		st := pn.Stats()
		t.Logf("      partitions (SMSG_PARTS): %d, window %v: %d windows, %d packets crossed, %d dropped (for a partition that had left), %d due within a window, %d delivered late; each partition's real time waiting at barriers %v",
			parts, window, st.Windows, st.Crossed, st.Dropped, st.Early, st.Late, st.Waited)
		if st.Early != 0 || st.Late != 0 {
			t.Errorf("partitions: %d packets between partitions due within a window, %d delivered late (want 0 and 0)", st.Early, st.Late)
		}
	}
	tl.write(t, &w, &rec, n) // after every bubble has ended
	t.Logf("small messages: wall %v", time.Since(wall).Round(time.Millisecond))
}

func smallHeartbeatPhase() string {
	if v := scenario.Getenv("SEGMENT_HEARTBEAT_PHASE"); v != "" {
		return v
	}
	return "random"
}

func smallPublishersName(cfg smallConfig) string {
	switch cfg.fixedPublisher {
	case -1:
		return "uniform"
	case -2:
		return "rotate"
	case -3:
		return "uniform over tier " + cfg.pubTier
	case -4:
		parts := make([]string, len(cfg.pubMix))
		for i, m := range cfg.pubMix {
			parts[i] = fmt.Sprintf("%s=%d", m.tier, m.weight)
		}
		return "by weight " + strings.Join(parts, ",")
	}
	return fmt.Sprintf("node %d", cfg.fixedPublisher)
}

// smallAggsName is the counting set as the header names it: the nodes drawn, or the tier.
func smallAggsName(cfg smallConfig, w smallWorkload) string {
	if cfg.aggTier != "" {
		return fmt.Sprintf("(tier %s, nodes %d-%d)", cfg.aggTier, w.aggs[0], w.aggs[len(w.aggs)-1])
	}
	return fmt.Sprint(w.aggs)
}

// smallQuantiles is the nearest-rank p50, p90, p99 and max of ds, with censored entries ranked
// last; -1 where the rank falls among them.
func smallQuantiles(ds []time.Duration, censored int) (p50, p90, p99, maxD time.Duration) {
	sort.Slice(ds, func(a, b int) bool { return ds[a] < ds[b] })
	all := len(ds) + censored
	q := func(p float64) time.Duration {
		rank := int(math.Ceil(p * float64(all)))
		if rank < 1 {
			rank = 1
		}
		if rank > len(ds) {
			return -1
		}
		return ds[rank-1]
	}
	maxD = -1
	if censored == 0 && len(ds) > 0 {
		maxD = ds[len(ds)-1]
	}
	return q(0.50), q(0.90), q(0.99), maxD
}

func smallMs(d time.Duration) string { return report.MsOrCensored(d) }

// smallPairs reads the (message, receiver) pairs of the messages k of [first, last) for which
// msgIn(k) holds, over the receivers for which in(i) holds that are members of the message's
// topic, the publisher excluded: the delays from release, the pairs with no delivery yet, the pairs
// delivered by the cutoff (the slot's start plus the kind's cutoff), the messages delivered to every
// such receiver by the cutoff, and the messages read.
func smallPairs(w smallWorkload, rec *smallRecords, first, last, n int, msgIn func(int) bool, in func(int) bool, cutoff int64) (ds []time.Duration, censored, byCutoff, allByCutoff, msgs int) {
	for k := first; k < last; k++ {
		if !msgIn(k) {
			continue
		}
		msgs++
		relAt := rec.pub[k].Load()
		all := true
		for i := range n {
			if i == w.pub[k] || !in(i) || !w.isMember(i, k) {
				continue
			}
			at := rec.arr[i][k].Load()
			if relAt == 0 || at == 0 {
				censored++
				all = false
				continue
			}
			ds = append(ds, time.Duration(at-relAt))
			if at <= cutoff {
				byCutoff++
			} else {
				all = false
			}
		}
		if all {
			allByCutoff++
		}
	}
	return ds, censored, byCutoff, allByCutoff, msgs
}

// smallPairsReading is a report.SlotPairs from smallPairs's results, with the delays' quantiles.
func smallPairsReading(ds []time.Duration, cens, by, allBy, msgs int, cutoff time.Duration) report.SlotPairs {
	p50, p90, p99, mx := smallQuantiles(ds, cens)
	return report.SlotPairs{N: len(ds) + cens, By: by, Undelivered: cens, AllBy: allBy, Msgs: msgs, P50: p50, P90: p90, P99: p99,
		Max: mx, Cutoff: cutoff}
}

func smallMedianP99(v []int64) (int64, int64) {
	if len(v) == 0 {
		return 0, 0
	}
	s := append([]int64(nil), v...)
	sort.Slice(s, func(a, b int) bool { return s[a] < s[b] })
	return s[len(s)/2], s[int(math.Ceil(0.99*float64(len(s))))-1]
}

// smallSlotReport reads slot s and returns how many of its aggregator pairs were undelivered at its
// end, which the next slot's report flags: past a breaking point a slot's backlog spills into the
// next one's bytes. Every line reads the votes alone, messages [first, first+votes), except each
// background kind's own lines (smallKindReport) and the byte and limit lines, which count whatever
// moved.
func smallSlotReport(t cell.TB, cfg smallConfig, v *cell.MeshVariant, nw *network.Network, w smallWorkload, rec *smallRecords, s, first, last int,
	base smallSlotStart, tracers []*trace.RecordingTracer, own []*smallTracer, cpus []*smallCPU, prevUndelivered int, maxLag time.Duration) int {
	t.Helper()
	n := len(tracers)
	a := w.votes
	vLast := first + a
	tiered := scenario.Getenv("SEGMENT_TIERS") != ""
	wire := 0
	pubs, byClass := map[int]bool{}, map[string]int{}
	for k := first; k < vLast; k++ {
		for _, f := range w.msgs[k] {
			wire += len(f)
		}
		pubs[w.pub[k]] = true
		byClass[w.class[w.pub[k]]]++
	}
	meshSum := 0
	for _, m := range base.mesh {
		meshSum += m
	}
	byTier := make([]report.TierCount, 0, len(w.classes))
	for _, c := range w.classes {
		byTier = append(byTier, report.TierCount{Name: c, N: byClass[c]})
	}
	t.Logf("%s", report.SlotHeaderLine(report.SlotHeader{Slot: s, Slots: cfg.slots, Msgs: a, Wire: wire, Publishers: len(pubs),
		Tiered: tiered, DC: byClass["dc"], ByTier: byTier, MaxLag: maxLag, Mesh: network.SummariseMesh(base.mesh), MeshSum: meshSum}))
	if prevUndelivered > 0 {
		t.Logf("        %s", report.SlotCarryLine(prevUndelivered))
	}
	cutoff := base.at.Add(cfg.deadline).UnixNano()
	undeliveredAgg, delivered := 0, 0
	anySubnet := func(int) bool { return true }
	readIn := func(name string, msgIn func(int) bool, in func(int) bool, agg bool) (pairs, by int) {
		ds, cens, by, allBy, msgs := smallPairs(w, rec, first, vLast, n, msgIn, in, cutoff)
		delivered += len(ds)
		if agg {
			undeliveredAgg = cens
		}
		p := smallPairsReading(ds, cens, by, allBy, msgs, cfg.deadline)
		t.Logf("        %s", report.SlotPairsLine(name, p))
		return p.N, by
	}
	read := func(name string, in func(int) bool, agg bool) (pairs, by int) {
		return readIn(name, anySubnet, in, agg)
	}
	read(report.AggregatorsLabel(len(w.aggs)), func(i int) bool { return w.isAgg[i] }, true)
	// The votes the aggregators hold by each collection cutoff of a staggered kind (position p
	// collects until its collect + p x step: 4.8, 5.4, 6.0 and 6.6 s under BG=pqspec). A reading
	// only, beside the line above: the share of (aggregator, vote) pairs an aggregator at each
	// position could include, were it any of these nodes.
	for c := 1; c < len(w.kinds); c++ {
		st := w.kinds[c].spec.stagger
		if st.positions == 0 {
			continue
		}
		cuts := make([]report.SlotCutoff, 0, st.positions)
		for pos := range st.positions {
			collect, _ := st.times(w.kinds[c].spec.at, pos)
			ds, cens, by, _, _ := smallPairs(w, rec, first, vLast, n, anySubnet, func(i int) bool { return w.isAgg[i] }, base.at.Add(collect).UnixNano())
			cuts = append(cuts, report.SlotCutoff{At: collect, By: by, Pairs: len(ds) + cens})
		}
		t.Logf("        %s", report.SlotCutoffsLine(len(w.aggs), w.kinds[c].spec.name, cuts))
	}
	allPairs, allBy := read(report.AllNodesLabel(n), func(int) bool { return true }, false)
	if !w.allMember || cfg.subnets > 1 {
		// Each subnet's own line, over its members; the subnets part the messages, so their pairs
		// sum to the all-node line's (a check on the membership, every slot).
		delivered0 := delivered
		sumPairs, sumBy := 0, 0
		for s := range cfg.subnets {
			members := 0
			for i := range n {
				if w.member[s][i] {
					members++
				}
			}
			p, b := readIn(report.SubnetLabel(s, members), func(k int) bool { return w.subnet[k] == s }, func(int) bool { return true }, false)
			sumPairs += p
			sumBy += b
		}
		delivered = delivered0 // the subnet lines count again what the all-node line counted
		if sumPairs != allPairs || sumBy != allBy {
			t.Errorf("slot %d: the subnets' pairs %d (by the cutoff %d), all nodes' %d (%d)", s+1, sumPairs, sumBy, allPairs, allBy)
		}
		// The publishers' sends of their own frames, by whether the publisher is in the message's
		// subnet: a member pushes to its mesh, a node outside to its fanout; later sends answer IWANTs.
		sends := map[bool]report.OwnSends{}
		for _, inside := range []bool{true, false} {
			msgs, none, push, later, lo, hi := 0, 0, 0, 0, -1, 0
			for k := first; k < vLast; k++ {
				if w.isMember(w.pub[k], k) != inside {
					continue
				}
				msgs++
				p := int(rec.push[k].Load())
				push += p
				later += int(rec.later[k].Load())
				if p == 0 {
					none++
				}
				if lo < 0 || p < lo {
					lo = p
				}
				hi = max(hi, p)
			}
			sends[inside] = report.OwnSends{Msgs: msgs, Push: push, Later: later, None: none, Min: lo, Max: hi}
		}
		t.Logf("        %s", report.SlotOwnSendsLine(sends[true], sends[false]))
	}
	if tiered {
		// Each tier's own line; the tiers part the nodes, so their pairs and their pairs by the
		// cutoff sum to the all-node line's (a check on the classes, every slot).
		sumPairs, sumBy := 0, 0
		for _, c := range w.classes {
			size := 0
			for i := range n {
				if w.class[i] == c {
					size++
				}
			}
			p, b := read(report.TierLabel(c, size), func(i int) bool { return w.class[i] == c }, false)
			sumPairs += p
			sumBy += b
		}
		if sumPairs != allPairs || sumBy != allBy {
			t.Errorf("slot %d: the tiers' pairs %d (by the cutoff %d), all nodes' %d (%d)", s+1, sumPairs, sumBy, allPairs, allBy)
		}
	}
	if delivered == 0 {
		t.Errorf("slot %d: no pair delivered", s+1)
	}
	for c := 1; c < len(w.kinds); c++ {
		smallKindReport(t, w, rec, s, first, c, base.at, n)
	}
	// Earlier slots' votes delivered during this slot (the validations' identity counts votes).
	carried := 0
	startNano := base.at.UnixNano()
	for k := 0; k < first; k++ {
		if !w.isVote(k) {
			continue
		}
		for i := range n {
			if at := rec.arr[i][k].Load(); at >= startNano {
				carried++
			}
		}
	}
	if carried > 0 {
		t.Logf("        %s", report.SlotCarriedLine(carried))
	}

	// Bytes per node class, over the slot's 12 s window: whatever moved in it, an earlier slot's
	// duplicates or answers included (the carry-over lines count only first deliveries). Received:
	// data is the payload of every rpc.Publish (pushes and answers alike, duplicates included),
	// control the protobuf size of every control message, link rx what each downlink took in (every
	// protocol and framing). Sent: what each node's writer wrote (the fork's upload counters, at the
	// write: a frame cancelled at dispatch is not in it).
	linkNow := network.DownlinkBytes(nw)
	// voteRx is the ratio's numerator: the data received, which with a background is the votes' alone
	// (the tracer's bytes by kind); every other figure of the line counts every kind.
	type row struct{ dataRx, voteRx, ctrlRx, link, written, dups, idw, frames []int64 }
	classes := map[string]*row{}
	for _, c := range w.classes {
		classes[c] = &row{}
	}
	totFrames, totDrops, totIDW, totAns, undeliverable := 0, 0, 0, int64(0), 0
	traced := wireTraced{data: make([]int64, n), ctrl: make([]int64, n), frames: make([]int64, n)}
	for i, tr := range tracers {
		dups, _, rx, _ := tr.Counts()
		c := tr.ControlSeen()
		drops, undel := tr.Losses()
		frames, _ := tr.RecvFrames()
		up := cell.UploadStatsOf(nw.Pubsubs[i])
		totFrames += frames
		totDrops += drops
		undeliverable += undel
		totIDW += c.IdontwantSent
		totAns += up.AnswerFrames
		r := classes[w.class[i]]
		r.dataRx, r.ctrlRx = append(r.dataRx, int64(rx)), append(r.ctrlRx, int64(c.BytesRecv))
		voteRx := int64(rx)
		if len(w.kinds) > 1 {
			voteRx = own[i].rxKind[0].Load()
		}
		r.voteRx = append(r.voteRx, voteRx)
		traced.data[i], traced.ctrl[i], traced.frames[i] = int64(rx), int64(c.BytesRecv), int64(frames)
		r.link = append(r.link, int64(linkNow[i]-base.link[i])) // lint:ignore uintcast -- a slot's bytes on one downlink.
		r.written = append(r.written, up.AllBytes)
		r.dups, r.idw, r.frames = append(r.dups, int64(dups)), append(r.idw, int64(c.IdontwantSent)), append(r.frames, int64(frames))
	}
	for _, name := range w.classes {
		r := classes[name]
		if len(r.dataRx) == 0 {
			continue
		}
		du50, _ := smallMedianP99(r.dups)
		id50, _ := smallMedianP99(r.idw)
		f50, _ := smallMedianP99(r.frames)
		vr50, _ := smallMedianP99(r.voteRx)
		t.Logf("        %s", report.SlotBytesLine(report.SlotBytes{Class: name, Nodes: len(r.dataRx), DataRx: smallMedP99(r.dataRx),
			CtrlRx: smallMedP99(r.ctrlRx), Link: smallMedP99(r.link), Written: smallMedP99(r.written), Msgs: a, Wire: wire,
			VoteRxP50: vr50, FramesP50: f50, DupsP50: du50, IDontWantP50: id50}))
		set := []int{}
		for i := range n {
			if w.class[i] == name {
				set = append(set, i)
			}
		}
		if l := cell.UploadLine(cell.HorizonReadsOf(nw).Ins, name, set); l != "" {
			t.Logf("        %s", l)
		}
		// Each node's own totals first (data: pushes and answers; control: every control kind and
		// the rest of the write), then each kind's p99 on its own: the tails of different kinds can
		// come from different nodes, so the kinds' figures neither sum nor give the totals' tails.
		var dataW, ctrlW, push, ans, ihave, iwant, idw, gp, other []int64
		for _, i := range set {
			u := cell.UploadStatsOf(nw.Pubsubs[i])
			dataW = append(dataW, u.PushBytes+u.AnswerBytes)
			ctrlW = append(ctrlW, u.IHaveBytes+u.IWantBytes+u.IDontWantBytes+u.GraftPruneBytes+u.OtherBytes)
			push, ans, ihave, iwant = append(push, u.PushBytes), append(ans, u.AnswerBytes), append(ihave, u.IHaveBytes), append(iwant, u.IWantBytes)
			idw, gp, other = append(idw, u.IDontWantBytes), append(gp, u.GraftPruneBytes), append(other, u.OtherBytes)
		}
		_, p99push := smallMedianP99(push)
		_, p99ans := smallMedianP99(ans)
		_, p99ihave := smallMedianP99(ihave)
		_, p99iwant := smallMedianP99(iwant)
		_, p99idw := smallMedianP99(idw)
		_, p99gp := smallMedianP99(gp)
		_, p99other := smallMedianP99(other)
		t.Logf("        %s", report.SlotWrittenLine(report.SlotWritten{Class: name, Data: smallMedP99(dataW), Ctrl: smallMedP99(ctrlW),
			Push: p99push, Answers: p99ans, IHave: p99ihave, IWant: p99iwant, IDontWant: p99idw, GraftPrune: p99gp,
			Other: p99other}))
	}
	if len(w.kinds) > 1 {
		smallKindBytes(t, w, rec, own, tracers, first, last)
	}
	// With several subnets the tracer's mesh sizes are over every topic, and a message reaches only its subnet: the
	// line then gives no one-forward count.
	t.Logf("        %s", report.SlotPerMessageLine(report.SlotPerMessage{Frames: totFrames, Answers: totAns, IDontWant: totIDW,
		Drops: totDrops, Msgs: a, Multi: w.multi(), MeshSum: meshSum, N: n}))
	wireReport(t, nw, w, base.wire, traced)
	if undeliverable > 0 {
		t.Errorf("slot %d: %d deliveries dropped at a full subscription buffer: the drain fell behind", s+1, undeliverable)
	}

	t.Logf("        %s", cell.AnnounceLine(cell.Instruments.Rate()))
	reasons := map[string]int{}
	for _, r := range own {
		for k, c := range r.take() {
			reasons[k] += c
		}
	}
	if len(reasons) > 0 {
		t.Logf("        %s", report.SlotRejectedLine(reasons))
	}
	if cfg.verify > 0 {
		var busy []float64
		var waits []time.Duration
		calls := 0
		nodeMaxWait := time.Duration(0)
		for _, c := range cpus {
			b, k, ws := c.reset()
			busy = append(busy, float64(b)/float64(cfg.slot)/float64(cfg.workers))
			waits = append(waits, ws...)
			calls += k
			for _, x := range ws {
				nodeMaxWait = max(nodeMaxWait, x)
			}
		}
		sort.Float64s(busy)
		c := report.SlotCPU{Verify: cfg.verify, Workers: cfg.workers, Validations: len(waits) > 0}
		if c.Validations {
			w50, _, w99, _ := smallQuantiles(waits, 0)
			c.Calls, c.Slot, c.BusyP50, c.BusyMax = calls, cfg.slot, busy[len(busy)/2], busy[len(busy)-1]
			c.WaitP50, c.WaitP99, c.WaitMax = w50, w99, nodeMaxWait
		}
		t.Logf("        %s", report.SlotCPULine(c))
	}
	return undeliveredAgg
}

// smallKindReport reads background kind c's messages of slot s over their topics' members, by the
// kind's cutoff: one line over every member, then one per tier, whose pairs sum to it (checked). The
// first line counts the messages whose publisher is a member of their topic, which does not receive
// its own (a known answer: pairs = count x the (node, topic) memberships - those messages). The lines
// do not take the vote lines' form ("tier <name> (<size>): ..."), which the readers parse.
func smallKindReport(t cell.TB, w smallWorkload, rec *smallRecords, s, first, c int, slotStart time.Time, n int) {
	t.Helper()
	k := w.kinds[c]
	kFirst := first + k.first
	kLast := kFirst + k.spec.topics*k.spec.count
	cutoff := slotStart.Add(k.spec.cutoff).UnixNano()
	pubs, byClass := map[int]bool{}, map[string]int{}
	ownIn, skipped := 0, 0
	for x := kFirst; x < kLast; x++ {
		if rec.skipped[x].Load() {
			skipped++ // staggered, and its aggregator sent nothing: no pairs, no publisher
			continue
		}
		pubs[w.pub[x]] = true
		byClass[w.class[w.pub[x]]]++
		if w.isMember(w.pub[x], x) {
			ownIn++
		}
	}
	byTier := make([]report.TierCount, 0, len(w.classes))
	for _, name := range w.classes {
		byTier = append(byTier, report.TierCount{Name: name, N: byClass[name]})
	}
	anyMsg := func(x int) bool { return !rec.skipped[x].Load() }
	read := func(in func(int) bool) report.SlotPairs {
		ds, cens, by, allBy, msgs := smallPairs(w, rec, kFirst, kLast, n, anyMsg, in, cutoff)
		return smallPairsReading(ds, cens, by, allBy, msgs, k.spec.cutoff)
	}
	all := read(func(int) bool { return true })
	allPairs, allBy := all.N, all.By
	staggered := k.spec.stagger.positions > 0
	if staggered {
		smallStaggerReport(t, &w, rec, rec.subset, kFirst, kLast)
	}
	t.Logf("        %s", report.KindHeaderLine(report.KindHeader{Kind: k.spec.name, Msgs: kLast - kFirst - skipped, Publishers: len(pubs),
		ByTier: byTier, OwnIn: ownIn, All: all}))
	var votePairs, voteBy int
	if staggered {
		var vline string
		votePairs, voteBy, vline = smallVoteCover(&w, rec, kFirst, kLast, n, cutoff, func(int) bool { return true })
		t.Logf("        %s", report.KindVotesLine(k.spec.name, vline))
	}
	if scenario.Getenv("SEGMENT_TIERS") == "" {
		return
	}
	sumPairs, sumBy, sumVP, sumVB := 0, 0, 0, 0
	for _, name := range w.classes {
		inTier := func(i int) bool { return w.class[i] == name }
		p := read(inTier)
		sumPairs += p.N
		sumBy += p.By
		t.Logf("        %s", report.KindTierLine(k.spec.name, name, p))
		if staggered {
			vp, vb, vline := smallVoteCover(&w, rec, kFirst, kLast, n, cutoff, inTier)
			sumVP += vp
			sumVB += vb
			t.Logf("        %s", report.KindVotesTierLine(k.spec.name, name, vline))
		}
	}
	if sumPairs != allPairs || sumBy != allBy {
		t.Errorf("slot %d, kind %s: the tiers' pairs %d (by the cutoff %d), all members' %d (%d)", s+1, k.spec.name, sumPairs, sumBy, allPairs, allBy)
	}
	if sumVP != votePairs || sumVB != voteBy {
		t.Errorf("slot %d, kind %s: the tiers' vote pairs %d (by the cutoff %d), all members' %d (%d)", s+1, k.spec.name, sumVP, sumVB, votePairs, voteBy)
	}
	if k.sukun {
		smallSukunOwnSends(t, rec, kFirst, kLast, k.spec.name)
	} else {
		smallKindOwnSends(t, w, rec, kFirst, kLast, k.spec.name)
	}
}

// smallKindBytes prints each tier's data bytes by kind over the slot, from its start to the report,
// since the byte lines above count every kind together. Received is every
// rpc.Publish's data, duplicates included; queued is every one handed to the node's writers, a
// relay's forwards and answers included and a frame the writer later cancels too. It reads a known
// answer: a node's data received of a kind is at least what its deliveries of this slot's
// messages [first, last) of that kind took, its own messages excluded. A delivery takes its need
// distinct frames, each at least the message's smallest frame, and every one of them was received
// after the release, so after the counters' reset at the slot's start. Duplicates, and an earlier
// slot's messages delivered in this one, only add. The kinds' received bytes sum to the recording
// tracer's data received at every node, both reset at the same instant, unless a topic is outside
// the workload. A kind on sukunrt's woof package (SMSG_WOOF_ENGINE) gets no such bound: its bytes are
// the package's chunk messages, whose size isn't the fork's frame (in the 24-node cell, with few
// duplicates, 16 of 17 nodes of its largest tier fell below the bound, at p50 0.99 of it).
func smallKindBytes(t cell.TB, w smallWorkload, rec *smallRecords, own []*smallTracer, tracers []*trace.RecordingTracer, first, last int) {
	t.Helper()
	n, nk := len(tracers), len(w.kinds)
	want := make([][]int64, n)
	sumOff := 0
	for i := range n {
		want[i] = make([]int64, nk)
		for k := first; k < last; k++ {
			if w.pub[k] == i || rec.arr[i][k].Load() == 0 {
				continue
			}
			m := len(w.msgs[k][0])
			for _, f := range w.msgs[k] {
				m = min(m, len(f))
			}
			want[i][w.kind[k]] += int64(w.need[k] * m)
		}
		_, _, rx, _ := tracers[i].Counts()
		var sum int64
		for c := range nk {
			sum += own[i].rxKind[c].Load()
		}
		if sum != int64(rx) {
			sumOff++
		}
	}
	t.Logf("        %s", report.KindBytesHeaderLine(sumOff))
	for _, name := range w.classes {
		parts := []report.KindBytes{}
		for c, k := range w.kinds {
			var rx, tx, ratio []int64
			short := 0
			for i := range n {
				if w.class[i] != name {
					continue
				}
				got := own[i].rxKind[c].Load()
				rx, tx = append(rx, got), append(tx, own[i].txKind[c].Load())
				if want[i][c] > 0 {
					ratio = append(ratio, got*1000/want[i][c])
				}
				if got < want[i][c] {
					short++
				}
			}
			q50, _ := smallMedianP99(ratio)
			parts = append(parts, report.KindBytes{Kind: k.spec.name, Received: smallMedP99(rx), Queued: smallMedP99(tx),
				WithDeliveries: len(ratio), RatioP50: q50, Below: short, Unbounded: k.sukun})
		}
		t.Logf("        %s", report.KindBytesLine(name, parts))
	}
}

// smallKindOwnSends prints a kind's publishers' sends of their own messages, by whether the publisher
// is a member of the message's topic. A member pushes at the release to its mesh; a known answer is
// that the push equals the publisher's mesh at it, in every arm, where SEACAST is on the vote topics
// only. A node outside pushes to its fanout. Later sends answer IWANTs.
func smallKindOwnSends(t cell.TB, w smallWorkload, rec *smallRecords, kFirst, kLast int, name string) {
	t.Helper()
	sends := map[bool]report.OwnSends{}
	for _, inside := range []bool{true, false} {
		msgs, none, push, later, whole, lo, hi := 0, 0, 0, 0, 0, -1, 0
		for k := kFirst; k < kLast; k++ {
			if w.isMember(w.pub[k], k) != inside || rec.skipped[k].Load() {
				continue
			}
			msgs++
			p := int(rec.push[k].Load())
			push += p
			later += int(rec.later[k].Load())
			if p == 0 {
				none++
			} else if int(rec.meshAt[k].Load())-1 == p {
				whole++
			}
			if lo < 0 || p < lo {
				lo = p
			}
			hi = max(hi, p)
		}
		sends[inside] = report.OwnSends{Msgs: msgs, Push: push, Later: later, None: none, Whole: whole, Min: lo, Max: hi}
	}
	t.Logf("        %s", report.KindOwnSendsLine(name, sends[true], sends[false]))
}

// smallSukunOwnSends prints an engine kind's publishers' sends of their own aggregates, in place of smallKindOwnSends:
// the package's hook doesn't tell a push from an answer, so there is no push at the release to read, only every chunk
// message a publisher sent of its own aggregate (smallSGSukunTap's later).
func smallSukunOwnSends(t cell.TB, rec *smallRecords, kFirst, kLast int, name string) {
	t.Helper()
	msgs, sent, lo, hi := 0, 0, -1, 0
	for k := kFirst; k < kLast; k++ {
		if rec.skipped[k].Load() {
			continue
		}
		msgs++
		c := int(rec.later[k].Load())
		sent += c
		if lo < 0 || c < lo {
			lo = c
		}
		hi = max(hi, c)
	}
	t.Logf("        %s", report.KindEngineOwnSendsLine(name, msgs, sent, lo, hi))
}
