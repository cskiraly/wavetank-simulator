// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package gossipsub

import (
	"fmt"
	"strconv"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
)

// TB is the part of *testing.T that the settings call on a bad knob value, so that a cell
// fails there as it did when they were the harness's own.
type TB interface {
	Helper()
	Fatalf(format string, args ...any)
}

// MeshParams is the harness mesh configuration with this study's overrides applied.
// SEGMENT_MESH_D sets the mesh degree; **Dlazy is left at its default on purpose**: it sets the
// IHAVE fan-out, so holding it fixed isolates a change in push width from a change in announce
// width -- and the announce plane is what the pull arms feed on. SEGMENT_IDONTWANT_THRESHOLD
// moves the message size above which IDONTWANT is emitted.
//
// SEGMENT_ANNOUNCE_EXTRA, the announce width beyond the mesh (SEACAST protocol-v2.md's [D5]
// ANNOUNCE_EXTRA), is the one exception, since it is about the announce width itself. sample (the
// default) is the mesh plus heartbeat gossip, as before. none and all set Dlazy and GossipFactor to
// zero, so no heartbeat gossip leaves at all: under none a node offers what it holds only along its
// mesh; under all it also offers each message it forwards to every joined peer outside the mesh at
// forward time (WithPhaseAnnounceAllJoined, in phasePubsubOptsMatch), which is why the spec's
// send_gossip offers nothing under ALL_JOINED. Under a link filter both also remove the filter's
// lazy channel, the inactive-link ids gossiped to mesh peers.
func MeshParams() pubsub.GossipSubParams {
	o := MeshOverrides()
	pp := network.MeshParams(o.MeshDegree, o.IDontWantThreshold)
	switch v := AnnounceExtra(); v {
	case "sample":
	case "none", "all":
		pp.Dlazy, pp.GossipFactor = 0, 0
	}
	return pp
}

// AnnounceExtra is SEGMENT_ANNOUNCE_EXTRA: none, sample (the default) or all.
func AnnounceExtra() string {
	switch v := scenario.Getenv("SEGMENT_ANNOUNCE_EXTRA"); v {
	case "", "sample":
		return "sample"
	case "none", "all":
		return v
	default:
		panic(fmt.Sprintf("bad SEGMENT_ANNOUNCE_EXTRA %q (want none, sample or all)", v))
	}
}

func MeshOverrides() network.Overrides {
	o := network.NewOverrides()
	if v := scenario.Getenv("SEGMENT_IDONTWANT_THRESHOLD"); v != "" {
		k, err := strconv.Atoi(v)
		if err != nil || k < 0 {
			panic(fmt.Sprintf("bad SEGMENT_IDONTWANT_THRESHOLD %q", v))
		}
		o.IDontWantThreshold = k
	}
	if d, err := strconv.Atoi(scenario.Getenv("SEGMENT_MESH_D")); err == nil && d >= 1 {
		o.MeshDegree = d
	}
	// SEGMENT_FAIL_QUEUE_SIZE lowers the outbound queue depth so slowed writers can
	// drive genuine admission overflow (doDropRPC), not just backpressure latency: the 600
	// production default is hard to overflow via a slow drain alone.
	if v := scenario.Getenv("SEGMENT_FAIL_QUEUE_SIZE"); v != "" {
		if k, err := strconv.Atoi(v); err == nil && k > 0 {
			o.PeerOutboundQueueSize = k
		}
	}
	return o
}

func ProductionOpts() []pubsub.Option {
	opts := network.ProductionPubsubOptsWith(MeshOverrides())
	if ProcCost() > 0 {
		opts = append(opts, pubsub.WithValidateWorkers(ProcWorkers()))
	}
	return opts
}

// ProcCost is SEGMENT_PROC_US: the virtual time a node spends on each received data message
// before it acts on it -- hashing, proof check, decompression, router work. Spent inside a topic
// validator, so a segment is forwarded only after it has been "processed", with ProcWorkers
// validators running at once per node. Zero, the default and the harness's historical
// assumption, is free processing; the knob exists to price configurations that trade bytes for
// message count (16 KiB segments, 64 topics, 128 coded shards).
func ProcCost() time.Duration {
	v := scenario.Getenv("SEGMENT_PROC_US")
	if v == "" {
		return 0
	}
	us, err := strconv.Atoi(v)
	if err != nil || us < 0 {
		panic(fmt.Sprintf("bad SEGMENT_PROC_US %q", v))
	}
	return time.Duration(us) * time.Microsecond
}

// ProcWorkers is SEGMENT_PROC_WORKERS, the validators a node runs concurrently under ProcCost;
// default 4. Set explicitly because gossipsub's own default is the host's CPU count, which
// would make the result depend on the box.
func ProcWorkers() int {
	if n, err := strconv.Atoi(scenario.Getenv("SEGMENT_PROC_WORKERS")); err == nil && n > 0 {
		return n
	}
	return 4
}

// PhaseParamsOpts is what Wavetank keeps of the phase arm's per-node options: the gossipsub
// parameters it installed, with the IHAVE budget raised. The old pubsub fork's phase forwarding
// and its policies (WithPhaseForwarding, the announce, selection, meshless and source options) are
// not in Wavetank: the phase arm stays only as the seacast-go cells' base, with every kind on
// seacast-go, where no message rides gossipsub (a seacast-go cell's other topics run plain
// gossipsub). The parameters stay as the phase arm set
// them, the heartbeat's initial delay with them (pace.go). The callers refuse the cells
// whose messages the phase forwarding would have carried.
func PhaseParamsOpts(t TB) []pubsub.Option {
	t.Helper()
	return []pubsub.Option{network.WithParams(PhaseParams(t))}
}

// PhaseParams is the gossipsub parameters that PhaseParamsOpts installs.
func PhaseParams(t TB) pubsub.GossipSubParams {
	t.Helper()
	// MeshParams(), not p2p.GossipSubParams(): these per-node opts are applied *after* the base
	// opts, so building from the raw production params would silently override SEGMENT_MESH_D for
	// every phase arm -- which it did, leaving the mesh at D=8 while the settle band was computed
	// for the requested D.
	pp := MeshParams()
	// Phase forwarding announces per message, immediately: gossipsub.go sends one IHAVE RPC per
	// (message, peer) carrying a single id, which is the point — the receiver pulls at once rather
	// than waiting for the heartbeat's gossip. But MaxIHaveMessages counts IHAVE *RPCs* received
	// from a peer within one heartbeat (700 ms here) and defaults to 10, a figure sized for stock
	// gossipsub, which announces only from the heartbeat: one RPC per peer per heartbeat carrying
	// up to MaxIHaveLength = 5000 ids. Under phase forwarding a relay sends one RPC per segment, so
	// a K = 32 group inside one heartbeat puts 32 RPCs on each link and the default drops 22 of
	// them silently. Hence the raise. The honest fix is to batch the immediate announcements per
	// peer, which the wire format already allows; SEGMENT_MAX_IHAVE_MESSAGES exists to measure what
	// the default costs, for honest relays and for a liar alike.
	pp.MaxIHaveMessages = 4096
	if v := scenario.Getenv("SEGMENT_MAX_IHAVE_MESSAGES"); v != "" {
		k, err := strconv.Atoi(v)
		if err != nil || k < 1 {
			t.Fatalf("bad SEGMENT_MAX_IHAVE_MESSAGES %q", v)
		}
		pp.MaxIHaveMessages = k
	}
	// SEGMENT_MAX_IDONTWANT_MESSAGES moves the IDONTWANT frames a peer may send in a heartbeat (stock
	// 1,000). A frame past it is ignored whole, with the HAVE bitmaps and hose acknowledgements it
	// carries; at one chunk a message every group costs about two such frames a mesh link, so many
	// small messages pass the stock figure where one payload's chunks never did (TestSmallMessages).
	if v := scenario.Getenv("SEGMENT_MAX_IDONTWANT_MESSAGES"); v != "" {
		k, err := strconv.Atoi(v)
		if err != nil || k < 1 {
			t.Fatalf("bad SEGMENT_MAX_IDONTWANT_MESSAGES %q", v)
		}
		pp.MaxIDontWantMessages = k
	}
	return pp
}
