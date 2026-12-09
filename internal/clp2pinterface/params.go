// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package clp2pinterface

import (
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
)

// GossipSubParams returns the gossipsub parameters of specs/phase0/p2p-interface.md ("Gossipsub
// Parameters"): D 8, D_low 6, D_high 12, D_lazy 6, a 0.7 s heartbeat, a 60 s fanout TTL, and a
// message cache of 6 windows of which 3 are gossiped. The specification leaves every other field
// open; each takes go-libp2p-pubsub v0.19.0's default. All 31 are written out, so that a change of
// the library's defaults cannot move them.
//
// The specification's seen_ttl is not a field here: it is the library's TimeCacheDuration, which
// this function does not set.
func GossipSubParams() pubsub.GossipSubParams {
	return pubsub.GossipSubParams{
		// The specification's values.
		D:                 8,
		Dlo:               6,
		Dhi:               12,
		Dlazy:             6,
		HeartbeatInterval: 700 * time.Millisecond,
		FanoutTTL:         60 * time.Second,
		HistoryLength:     6,
		HistoryGossip:     3,

		// The library's defaults.
		Dscore:                    4,
		Dout:                      2,
		GossipFactor:              0.25,
		GossipRetransmission:      3,
		HeartbeatInitialDelay:     100 * time.Millisecond,
		SlowHeartbeatWarning:      0.1,
		PrunePeers:                16,
		PruneBackoff:              time.Minute,
		UnsubscribeBackoff:        10 * time.Second,
		Connectors:                8,
		MaxPendingConnections:     128,
		ConnectionTimeout:         30 * time.Second,
		DirectConnectTicks:        300,
		DirectConnectInitialDelay: time.Second,
		OpportunisticGraftTicks:   60,
		OpportunisticGraftPeers:   2,
		GraftFloodThreshold:       10 * time.Second,
		MaxIHaveLength:            5000,
		MaxIHaveMessages:          10,
		MaxIDontWantLength:        10,
		MaxIDontWantMessages:      1000,
		IWantFollowupTime:         3 * time.Second,
		IDontWantMessageThreshold: 1024,
		IDontWantMessageTTL:       3,
	}
}
