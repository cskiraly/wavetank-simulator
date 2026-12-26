// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

import (
	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
)

// LatencyFromEnv is SEGMENT_LATENCY_MODEL's latency over n nodes: base when the knob is unset or uniform, and under
// geo the synthetic geography's on the topology seed (network.GeoLatency) with its summary, which is "" otherwise.
// SEGMENT_LATENCY_SCALE multiplies the geography's latencies, so a cell without the geography refuses it.
func LatencyFromEnv(t TB, base simlibp2p.LatencyFunc, n int) (simlibp2p.LatencyFunc, string) {
	t.Helper()
	switch scenario.Getenv("SEGMENT_LATENCY_MODEL") {
	case "", "uniform":
		if scenario.Getenv("SEGMENT_LATENCY_SCALE") != "" {
			t.Fatal("SEGMENT_LATENCY_SCALE needs SEGMENT_LATENCY_MODEL=geo")
		}
		return base, ""
	case "geo":
		return network.GeoLatency(t, MeshGraphSeed(t), n)
	default:
		t.Fatalf("bad SEGMENT_LATENCY_MODEL %q", scenario.Getenv("SEGMENT_LATENCY_MODEL"))
		return nil, ""
	}
}

// NetworkConfig is nc checked against the environment and given the environment's overrides
// (gossipsub.MeshOverrides): SEGMENT_NO_SIGN with the library's defaults is refused.
func NetworkConfig(t TB, nc network.NetworkConfig) network.NetworkConfig {
	t.Helper()
	if nc.LibraryDefaults && scenario.Getenv("SEGMENT_NO_SIGN") != "" {
		t.Fatal("SEGMENT_NO_SIGN needs Prysm's message id: the library's default is From and Seqno, which an authorless message lacks")
	}
	nc.Overrides = gossipsub.MeshOverrides()
	return nc
}

// SubstrateOpts translates the environment (SEGMENT_NO_SIGN, SEGMENT_DET_RAND) into the network-wide pubsub
// options and the per-node ones. Each list puts the environment's options after the caller's, so that an environment
// setting wins a conflict with a caller's: the network-wide list is base, then SEGMENT_NO_SIGN's; node i's is
// nodeOpts(i) (InstrumentedSubstrateOpts gives the instruments there), then perNodeBase(i), then SEGMENT_DET_RAND's
// seeded shuffle.
func SubstrateOpts(t TB, base []pubsub.Option, nodeOpts, perNodeBase func(int) []pubsub.Option) ([]pubsub.Option, func(int) []pubsub.Option) {
	t.Helper()
	opts := append([]pubsub.Option{}, base...)
	// SEGMENT_NO_SIGN=1: Prysm's message policy (beacon-chain/p2p/pubsub.go), unsigned and authorless, so no relay can skip the source.
	if scenario.Getenv("SEGMENT_NO_SIGN") != "" {
		opts = append(opts, pubsub.WithMessageSignaturePolicy(pubsub.StrictNoSign), pubsub.WithNoAuthor())
	}

	// SEGMENT_DET_RAND pins the gossipsub mesh draw to the topology seed (common random
	// numbers): per-node seeded shuffle sources plus sort-before-shuffle in the hook fork.
	detRand := scenario.Getenv("SEGMENT_DET_RAND") != ""
	detSeed := int64(MeshGraphSeed(t))

	perNode := func(i int) []pubsub.Option {
		out := nodeOpts(i)
		if perNodeBase != nil {
			out = append(out, perNodeBase(i)...)
		}
		if detRand {
			out = append(out, pubsub.WithDeterministicRand(detSeed*1000003+int64(i)))
		}
		return out
	}
	return opts, perNode
}
