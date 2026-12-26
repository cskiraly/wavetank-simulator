// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package gossipsub

// Heartbeat phase and paced gossip. Every node's heartbeat ticker used to start at the
// same virtual instant, so the whole network gossiped in lockstep and a publish's phase in the
// cycle was the same everywhere; with messages 12 s apart that phase drifted 100 ms per message
// and the publisher's heartbeat gossip caught more receivers mid-diffusion every time. Real nodes'
// phases are independent, so each node now starts at its own.
//
//	SEGMENT_HEARTBEAT_PHASE=random   (default) each node's first heartbeat at a phase in
//	                                 [0, heartbeat), drawn from the seed and the node index
//	SEGMENT_HEARTBEAT_PHASE=lockstep every node at the library's initial delay, as every cell
//	                                 ran before the phase was drawn per node
//	SEGMENT_HEARTBEAT_PHASE=random-last  the same draw, applied after the variant's options
//
// The default does not hold for a phase arm: phasePubsubOptsMatch installs WithGossipSubParams
// after these options, which resets the initial delay to the library's 100 ms, so every phase arm
// has run in lockstep (found 2026-10-11 with SEGMENT_MESH_DUMP). With the joins at one instant,
// the first heartbeat after them then comes (setup time - 100 ms) mod 700 ms later for every node
// at once, and grafts only the peers whose subscriptions have arrived by then: within the region
// when that is under about 30 ms. random-last keeps the draw; the default stays as it ran, so the
// cells already measured reproduce. (Wavetank keeps that: the phase arm's parameters go through
// network.WithParams, and the delay through network.WithHeartbeatInitialDelay, which installs
// the parameters in force with the delay changed.)
//
// The old pubsub fork's paced gossip (SEGMENT_GOSSIP_PACE) is in Wavetank's fork for the whole
// arm's Gossipsub-Plus, which reads the knob (plus.go), at a minimum age of 0: the research's
// Gossipsub-Plus left SEGMENT_GOSSIP_MIN_AGE_MS unset, and SEGMENT_GOSSIP_PACE_HOSE needs the
// hose, which stays in the simulator's Prysm checkout. The phase arm's line still sets
// SEGMENT_GOSSIP_PACE, where with every kind on seacast-go no message rides gossipsub, so its
// router is not paced; seacast-go's nodes read the knob themselves.

import (
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
)

func PaceOpts(t TB, i int, seed uint64) []pubsub.Option {
	t.Helper()
	var opts []pubsub.Option
	hb := MeshParams().HeartbeatInterval
	switch v := scenario.Getenv("SEGMENT_HEARTBEAT_PHASE"); v {
	case "lockstep", "random-last":
	case "", "random":
		opts = append(opts, network.WithHeartbeatInitialDelay(network.HeartbeatPhase(i, seed, hb)))
	default:
		t.Fatalf("bad SEGMENT_HEARTBEAT_PHASE %q (want random, random-last or lockstep)", v)
	}
	return opts
}

// PhaseLastOpts is the phase for SEGMENT_HEARTBEAT_PHASE=random-last, for the driver to
// append after the variant's options; nil otherwise.
func PhaseLastOpts(i int, seed uint64) []pubsub.Option {
	if scenario.Getenv("SEGMENT_HEARTBEAT_PHASE") != "random-last" {
		return nil
	}
	return []pubsub.Option{network.WithHeartbeatInitialDelay(network.HeartbeatPhase(i, seed, MeshParams().HeartbeatInterval))}
}
