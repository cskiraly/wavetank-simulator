// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

// The network layer the payload cell calls: the network's config, its translation of the environment and its
// builder, the join and the mesh wait, the background traffic, the links and the graph, and the publisher's
// omissions. Each takes the cell's TB.

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
)

var gossipDhi = gossipsub.MeshParams().Dhi

// awaitMeshOn is network.AwaitMesh on nw, which may be a partition's view (network.AwaitMeshOn).
func awaitMeshOn(t TB, nw *network.Network, tracers []*trace.RecordingTracer, wallClock bool) []int {
	return network.AwaitMeshOn(t, nw, tracers, wallClock, gossipsub.MeshParams())
}

func JoinAndSubscribeAll(t TB, nw *network.Network, wallClock bool) ([]*pubsub.Topic, []*pubsub.Subscription, func()) {
	return network.JoinAndSubscribe(t, nw, workload.Topic(), wallClock)
}

// startBackgroundTraffic reads this study's cadence and size, then defers to network.StartBackgroundTraffic.
// SEGMENT_BG_MSG_BYTES and SEGMENT_BG_INTERVAL_MS set each node's own publish size and cadence;
// the aggregate seen by any node is that times its mesh in-degree, as with real gossip. No-op
// when SEGMENT_BG_INTERVAL_MS is unset.
func startBackgroundTraffic(t TB, nw *network.Network, ctx context.Context, wg *sync.WaitGroup) (sent *atomic.Int64, stop func()) {
	t.Helper()
	msgBytes := 8 << 10
	if v := scenario.Getenv("SEGMENT_BG_MSG_BYTES"); v != "" {
		if k, err := strconv.Atoi(v); err == nil && k > 0 {
			msgBytes = k
		}
	}
	return network.StartBackgroundTraffic(t, nw, ctx, wg, "segmenttest/background",
		scenario.Millis("SEGMENT_BG_INTERVAL_MS", 0), msgBytes)
}

// NetworkSpec is network's config and nothing more: the study's own knobs are read from the
// environment by NewNetwork and translated into network's options there (NetworkConfigOf).
type NetworkSpec struct {
	Links           []simlibp2p.NodeLinkSettingsAndCount
	Edges           []network.Edge
	Latency         simlibp2p.LatencyFunc
	PubsubOpts      []pubsub.Option
	PerNodeOpts     func(idx int) []pubsub.Option
	OnHost          func(idx int, h host.Host)
	PubsubHost      func(idx int, h host.Host) host.Host
	LibraryDefaults bool
	WallClock       bool
}

// NewNetwork translates this study's environment into network's options and brings the network
// up. Every knob below used to be read inside the builder; the behaviour is identical, but the
// decisions are now visible in one place.
func NewNetwork(t TB, cfg NetworkSpec) (*network.Network, func()) {
	t.Helper()
	return network.New(t, NetworkConfigOf(t, cfg))
}

// NetworkConfigOf is NewNetwork's translation of the environment, without bringing the network
// up: a partitioned cell (SMSG_PARTS) makes it once, outside the bubbles, and each partition builds
// its own nodes from it.
func NetworkConfigOf(t TB, cfg NetworkSpec) network.NetworkConfig {
	t.Helper()
	n := 0
	for _, l := range cfg.Links {
		n += l.Count
	}

	// SEGMENT_LATENCY_MODEL=geo replaces whatever latency the experiment configured with the
	// synthetic-geography model, for every cell at once. Uniform latency is known to
	// distort push/pull races (the PPPT writeup moved to RIPE-Atlas latencies for exactly
	// this reason), and those races are what the phase policies manipulate.
	latency, summary := LatencyFromEnv(t, cfg.Latency, n)
	if summary != "" {
		t.Logf("latency model geo: %s", summary)
	}
	// SEGMENT_TIER_DELAY adds each tier's egress delay on top (TierDelayFromEnv), as a devnet's tc
	// netem does; partitioned cells take this function too, so their window check stays a lower bound.
	if delayed, summary := TierDelayFromEnv(t, latency, n, MeshGraphSeed(t)); summary != "" {
		latency = delayed
		t.Logf("%s", summary)
	}

	opts, perNode := InstrumentedSubstrateOpts(t, n, cfg.Links, cfg.PubsubOpts, cfg.PerNodeOpts)
	return NetworkConfig(t, network.NetworkConfig{
		Links:           cfg.Links,
		Edges:           cfg.Edges,
		Latency:         latency,
		PubsubOpts:      opts,
		PerNodeOpts:     perNode,
		OnHost:          cfg.OnHost,
		PubsubHost:      cfg.PubsubHost,
		LibraryDefaults: cfg.LibraryDefaults,
		WallClock:       cfg.WallClock,
	})
}

// InstrumentedSubstrateOpts is SubstrateOpts with the instruments on every node, and the announce line printed when
// the cell ends. perNodeBase is the caller's per-node options (tracer, ids, the variant's). n and links fed the request
// policies of the arms that stayed behind, which Wavetank does not carry.
// Shared by NetworkConfigOf above and the Shadow node, which builds one node of the
// same network in its own process.
func InstrumentedSubstrateOpts(t TB, n int, links []simlibp2p.NodeLinkSettingsAndCount, base []pubsub.Option, perNodeBase func(int) []pubsub.Option) ([]pubsub.Option, func(int) []pubsub.Option) {
	t.Helper()
	t.Cleanup(func() { t.Logf("        %s", AnnounceLine(Instruments.Rate())) })
	return SubstrateOpts(t, base, InstrumentsOpts, perNodeBase)
}

// MeshLinksLogged is MeshLinks, which prints the uplink population's line under the heterogeneity sweep.
func MeshLinksLogged(t TB, n, defaultRate int) []simlibp2p.NodeLinkSettingsAndCount {
	t.Helper()
	links, line := MeshLinks(t, n, defaultRate)
	if line != "" {
		t.Logf("      %s", line)
	}
	return links
}

// MeshGraph builds the connectivity graph for a mesh experiment.
//
// Use this rather than calling randomRegular with a literal degree: the whole point is that the
// number chosen here is *not* D, and a literal at the call site is how that invariant was lost in
// the first place.
func MeshGraph(t TB, n int) []network.Edge {
	t.Helper()
	d := ConnectivityDegree(t, n)
	if d <= gossipDhi {
		t.Fatalf("values differ: expected true (bool), actual false (bool): "+
			"connectivity degree %d must exceed Dhi=%d, or every peer can be a mesh peer "+
			"and there are no non-mesh peers to gossip or announce to", d, gossipDhi)
	}
	edges, err := network.RandomRegular(n, d, MeshGraphSeed(t))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	return edges
}

// FailPublishOmitLogged is FailPublishOmit, which prints its line when the test ends.
func FailPublishOmitLogged(t TB, total int) map[int]bool {
	t.Helper()
	omit, line := FailPublishOmit(t, total)
	if line != "" {
		t.Cleanup(func() { t.Logf("%s", line) })
	}
	return omit
}

// SrcPerPeerOmitLogged is SrcPerPeerOmit, which prints its line.
func SrcPerPeerOmitLogged(t TB, total, keep int) map[int]bool {
	t.Helper()
	omit, line := SrcPerPeerOmit(t, total, keep)
	if line != "" {
		t.Logf("%s", line)
	}
	return omit
}
