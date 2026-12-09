// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package harness

// Segment-study bindings for the shared gossipsub harness in internal/network.
//
// The harness itself -- topology generators, link and latency models, the production pubsub
// configuration, the network builder and the recording tracer -- was written here and promoted
// to internal/network so other studies could use the same substrate. Behaviour is unchanged.
//
// What stays here is everything specific to *this* study: the SEGMENT_* environment variables
// that select an arm, the segment size, the phase-forwarding options, and the failure-injection
// node sets. The builder no longer reads the environment, so those decisions are made in
// newSimNetwork below and handed over as pubsub options -- which also means an arm's
// configuration is visible at one call site instead of scattered through the harness.
//
// The aliases and one-line wrappers keep the fourteen experiment files that call these names
// compiling unchanged.

import (
	"context"
	"fmt"
	"net"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/require"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
	"github.com/marcopolo/simnet"
)

// Harness types and constants, under the names this package has always used.
type (
	edge       = network.Edge
	simNetwork = network.Network
)

const (
	defaultLatency      = network.DefaultLatency
	defaultRate         = network.DefaultRate
	meshFormation       = network.MeshFormation
	subscriptionBuffer  = network.SubscriptionBuffer
	networkOpTimeout    = network.NetworkOpTimeout
	productionQueueSize = network.ProductionQueueSize
)

func newEdge(i, j int) edge { return network.NewEdge(i, j) }
func line(n int) []edge     { return network.Line(n) }
func star(n int) []edge     { return network.Star(n) }
func grid(w, h int) []edge  { return network.Grid(w, h) }

func circulant(n, d int) []edge { return network.Circulant(n, d) }

func randomRegular(n, d int, seed uint64) ([]edge, error) { return network.RandomRegular(n, d, seed) }

func degrees(n int, es []edge) []int  { return network.Degrees(n, es) }
func connected(n int, es []edge) bool { return network.Connected(n, es) }
func isEqualEdges(a, b []edge) bool   { return network.EqualEdges(a, b) }
func geoMix(x uint64) uint64          { return network.GeoMix(x) }

var gossipDhi = gossipsub.MeshParams().Dhi

func uniformLinks(n, bitsPerSecond int) []simlibp2p.NodeLinkSettingsAndCount {
	return network.UniformLinks(n, bitsPerSecond)
}

func asymmetricLinks(n, upBitsPerSecond, downBitsPerSecond int) []simlibp2p.NodeLinkSettingsAndCount {
	return network.AsymmetricLinks(n, upBitsPerSecond, downBitsPerSecond)
}

func latencyMatrix(n int, oneWay func(from, to int) time.Duration) simlibp2p.LatencyFunc {
	return network.LatencyMatrix(n, oneWay)
}

func geoLatency(t *testing.T, seed uint64, n int) (simlibp2p.LatencyFunc, string) {
	return network.GeoLatency(t, seed, n)
}

func geoLatencyPair(t *testing.T, seed uint64, n int) (simlibp2p.LatencyFunc, string, func(i, j int) time.Duration) {
	return network.GeoLatencyPair(t, seed, n)
}

func settle(wallClock bool) { network.Settle(wallClock) }

// awaitMeshOn is network.AwaitMesh on nw, which may be a partition's view (network.AwaitMeshOn).
func awaitMeshOn(t *testing.T, nw *simNetwork, tracers []*recordingTracer, wallClock bool) []int {
	return network.AwaitMeshOn(t, nw, tracers, wallClock, gossipsub.MeshParams())
}

func summariseMesh(sizes []int) string { return network.SummariseMesh(sizes) }

func joinAndSubscribeAll(t *testing.T, nw *simNetwork, wallClock bool) ([]*pubsub.Topic, []*pubsub.Subscription, func()) {
	return network.JoinAndSubscribe(t, nw, workload.Topic(), wallClock)
}

// startBackgroundTraffic reads this study's cadence and size, then defers to the harness.
// SEGMENT_BG_MSG_BYTES and SEGMENT_BG_INTERVAL_MS set each node's own publish size and cadence;
// the aggregate seen by any node is that times its mesh in-degree, as with real gossip. No-op
// when SEGMENT_BG_INTERVAL_MS is unset.
func startBackgroundTraffic(t *testing.T, nw *simNetwork, ctx context.Context, wg *sync.WaitGroup) (sent *atomic.Int64, stop func()) {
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

// registerProcValidator installs the processing-cost validator on one topic when the knob is set.
func registerProcValidator(t *testing.T, ps *pubsub.PubSub, topic string) {
	t.Helper()
	d := gossipsub.ProcCost()
	if d == 0 {
		return
	}
	require.NoError(t, ps.RegisterTopicValidator(topic, func(context.Context, peer.ID, *pubsub.Message) pubsub.ValidationResult {
		time.Sleep(d)
		return pubsub.ValidationAccept
	}))
}

// networkConfig is the harness config plus nothing: the study's own knobs are read from the
// environment by newSimNetwork and translated into harness options there.
type networkConfig struct {
	links           []simlibp2p.NodeLinkSettingsAndCount
	edges           []edge
	latency         simlibp2p.LatencyFunc
	pubsubOpts      []pubsub.Option
	perNodeOpts     func(idx int) []pubsub.Option
	onHost          func(idx int, h host.Host)
	pubsubHost      func(idx int, h host.Host) host.Host
	libraryDefaults bool
	wallClock       bool
}

// newSimNetwork translates this study's environment into harness options and brings the network
// up. Every knob below used to be read inside the builder; the behaviour is identical, but the
// decisions are now visible in one place.
func newSimNetwork(t *testing.T, cfg networkConfig) (*simNetwork, func()) {
	t.Helper()
	return network.New(t, simNetworkConfig(t, cfg))
}

// simNetworkConfig is newSimNetwork's translation of the environment, without bringing the network
// up: a partitioned cell (SMSG_PARTS) makes it once, outside the bubbles, and each partition builds
// its own nodes from it.
func simNetworkConfig(t *testing.T, cfg networkConfig) network.NetworkConfig {
	t.Helper()
	n := 0
	for _, l := range cfg.links {
		n += l.Count
	}

	// SEGMENT_LATENCY_MODEL=geo replaces whatever latency the experiment configured with the
	// synthetic-geography model, for every harness at once. Uniform latency is known to
	// distort push/pull races (the PPPT writeup moved to RIPE-Atlas latencies for exactly
	// this reason), and those races are what the phase policies manipulate.
	latency, summary := cell.LatencyFromEnv(t, cfg.latency, n)
	if summary != "" {
		t.Logf("latency model geo: %s", summary)
	}
	// SEGMENT_TIER_DELAY adds each tier's egress delay on top (cell.TierDelayFromEnv), as a devnet's tc
	// netem does; partitioned cells take this function too, so their window check stays a lower bound.
	if delayed, summary := cell.TierDelayFromEnv(t, latency, n, cell.MeshGraphSeed(t)); summary != "" {
		latency = delayed
		t.Logf("%s", summary)
	}

	opts, perNode := substrateOpts(t, n, cfg.links, cfg.pubsubOpts, cfg.perNodeOpts)
	return cell.NetworkConfig(t, network.NetworkConfig{
		Links:           cfg.links,
		Edges:           cfg.edges,
		Latency:         latency,
		PubsubOpts:      opts,
		PerNodeOpts:     perNode,
		OnHost:          cfg.onHost,
		PubsubHost:      cfg.pubsubHost,
		LibraryDefaults: cfg.libraryDefaults,
		WallClock:       cfg.wallClock,
	})
}

// substrateOpts is cell.SubstrateOpts with the instruments on every node, and the announce line printed when the cell
// ends. perNodeBase is the caller's per-node options (tracer, ids, the variant's). n and links fed the request
// policies of the arms that stayed behind, which this harness does not carry.
// Shared by simNetworkConfig above and the Shadow node, which builds one node of the
// same network in its own process.
func substrateOpts(t *testing.T, n int, links []simlibp2p.NodeLinkSettingsAndCount, base []pubsub.Option, perNodeBase func(int) []pubsub.Option) ([]pubsub.Option, func(int) []pubsub.Option) {
	t.Helper()
	t.Cleanup(func() { t.Logf("        %s", announceLine(instruments.Rate())) })
	return cell.SubstrateOpts(t, base, instrumentsOpts, perNodeBase)
}

// Connectivity degree, mesh degree, and why they must differ.
//
// Every mesh experiment on this branch until now built the graph with `randomRegular(n, 8, 7)` --
// eight libp2p connections per node -- against Prysm's mesh target of `D = 8`. The graph degree
// therefore *equalled* the mesh degree, which quietly removed a whole half of gossipsub:
//
//   - Every peer was a mesh peer, so there were **zero non-mesh topic peers**.
//   - `emitGossip` targets only non-mesh peers, so **no IHAVE was ever emitted** and none of
//     `Dlazy = 6`'s per-heartbeat traffic existed.
//   - Mesh maintenance could not do anything: the mesh had to be the whole graph, so GRAFT and
//     PRUNE were decorative and a node could never drop a bad peer for a better one.
//   - The segment study's variant B (partial messages) announces through `EmitGossip`, which is
//     handed exactly those non-mesh peers, so **the announce half of announce-then-pull had
//     never run at all**.
//
// Real Prysm holds up to 70 connections (`--p2p-max-peers`) and grafts `D = 8` of them per topic,
// leaving ~62 outside the mesh. What matters for the mechanisms above is only that the degree
// exceed `Dhi = 12`, so that some peers are guaranteed to sit outside the mesh however grafting
// lands.
const (
	// meshSettleTimeout bounds the wait for grafting to finish. It must exceed gossipsub's
	// PruneBackoff (one minute): a node that gets pruned while grafting collects backoffs and
	// sits below Dlo until they expire, which is a transient, not a failure. The previous
	// 30 s deadline was shorter than the backoff and produced a nondeterministic
	// one-node-below-Dlo fatal that read exactly like a diffusion stall -- six occurrences
	// across every arm, all passing identical re-runs, growing with n because more nodes
	// means more graft collisions. Virtual time in a bubble costs nothing when the mesh
	// settles sooner, so generous is free.
	meshSettleTimeout = network.MeshSettleTimeout
	// meshPollInterval is how often mesh sizes are re-read while waiting.
	meshPollInterval = network.MeshPollInterval
)

// meshLinks is cell.MeshLinks, which prints the uplink population's line under the heterogeneity sweep.
func meshLinks(t *testing.T, n, defaultRate int) []simlibp2p.NodeLinkSettingsAndCount {
	t.Helper()
	links, line := cell.MeshLinks(t, n, defaultRate)
	if line != "" {
		t.Logf("      %s", line)
	}
	return links
}

// linkClasses is cell.LinkClasses, which prints the uplink population's line under the heterogeneity sweep.
func linkClasses(t *testing.T, n, defaultRate int) []network.LinkClass {
	t.Helper()
	cs, line := cell.LinkClasses(t, n, defaultRate)
	if line != "" {
		t.Logf("      %s", line)
	}
	return cs
}

// TestTopologyGenerators checks the graphs before any of them carries an experiment. A wrong
// edge list produces a plausible-looking measurement of the wrong thing.
func TestTopologyGenerators(t *testing.T) {
	t.Run("line", func(t *testing.T) {
		es := line(5)
		require.Equal(t, 4, len(es))
		require.Equal(t, true, connected(5, es))
		d := degrees(5, es)
		require.DeepEqual(t, []int{1, 2, 2, 2, 1}, d)
		require.Equal(t, 0, len(line(1)), "a single node has no edges")
	})

	t.Run("star", func(t *testing.T) {
		es := star(5)
		require.Equal(t, 4, len(es))
		require.Equal(t, true, connected(5, es))
		d := degrees(5, es)
		require.DeepEqual(t, []int{4, 1, 1, 1, 1}, d)
	})

	t.Run("grid", func(t *testing.T) {
		es := grid(3, 3)
		// 2 horizontal per row x 3 rows, plus 2 vertical per column x 3 columns.
		require.Equal(t, 12, len(es))
		require.Equal(t, true, connected(9, es))
		d := degrees(9, es)
		require.Equal(t, 2, d[0], "corner has two neighbours")
		require.Equal(t, 4, d[4], "centre has four neighbours")
		require.Equal(t, 3, d[1], "edge has three neighbours")
	})

	t.Run("random regular is regular and connected", func(t *testing.T) {
		es, err := randomRegular(20, 8, 42)
		require.NoError(t, err)
		require.Equal(t, 20*8/2, len(es))
		require.Equal(t, true, connected(20, es))
		for i, d := range degrees(20, es) {
			require.Equal(t, 8, d, fmt.Sprintf("node %d degree", i))
		}
	})

	t.Run("random regular is deterministic in seed", func(t *testing.T) {
		a, err := randomRegular(20, 8, 42)
		require.NoError(t, err)
		b, err := randomRegular(20, 8, 42)
		require.NoError(t, err)
		require.DeepEqual(t, a, b)
		c, err := randomRegular(20, 8, 43)
		require.NoError(t, err)
		require.Equal(t, false, isEqualEdges(a, c), "a different seed should give a different graph")
	})

	t.Run("random regular rejects impossible parameters", func(t *testing.T) {
		_, err := randomRegular(5, 5, 1)
		require.NotNil(t, err, "degree must be below the node count")
		_, err = randomRegular(5, 3, 1)
		require.NotNil(t, err, "n*d must be even")
	})

	t.Run("mixing moves away from the ring it starts from", func(t *testing.T) {
		es, err := randomRegular(20, 8, 42)
		require.NoError(t, err)
		require.Equal(t, false, isEqualEdges(es, circulant(20, 8)), "swaps should have changed the graph")
	})

	t.Run("link settings", func(t *testing.T) {
		u := uniformLinks(6, 20*simlibp2p.OneMbps)
		require.Equal(t, 6, u[0].Count)
		require.Equal(t, u[0].LinkSettings.Downlink.BitsPerSecond, u[0].LinkSettings.Uplink.BitsPerSecond)

		// Cells that measure a sender's uplink need it to be the scarce resource rather than the
		// receiver's downlink -- see the note on asymmetricLinks.
		a := asymmetricLinks(6, 5*simlibp2p.OneMbps, 100*simlibp2p.OneMbps)
		require.Equal(t, true,
			a[0].LinkSettings.Uplink.BitsPerSecond < a[0].LinkSettings.Downlink.BitsPerSecond)
	})

	t.Run("connected detects a split graph", func(t *testing.T) {
		require.Equal(t, false, connected(4, []edge{newEdge(0, 1), newEdge(2, 3)}))
	})
}

// TestLatencyMatrix checks the per-pair lookup, which is the capability the harness offers and
// the experiments have not been using.
func TestLatencyMatrix(t *testing.T) {
	// Node 2 is "far": every packet touching it costs more.
	f := latencyMatrix(4, func(from, to int) time.Duration {
		if from == 2 || to == 2 {
			return 100 * time.Millisecond
		}
		return 10 * time.Millisecond
	})
	addr := func(i int) net.Addr {
		return &net.UDPAddr{IP: simnet.IntToPublicIPv4(i), Port: 8000}
	}
	require.Equal(t, 10*time.Millisecond, f(&simnet.Packet{From: addr(0), To: addr(1)}))
	require.Equal(t, 100*time.Millisecond, f(&simnet.Packet{From: addr(0), To: addr(2)}))
	require.Equal(t, 100*time.Millisecond, f(&simnet.Packet{From: addr(2), To: addr(3)}))

	// An endpoint outside the matrix falls back rather than reporting no latency at all.
	unknown := &net.UDPAddr{IP: net.IPv4(203, 0, 113, 9), Port: 8000}
	require.Equal(t, defaultLatency, f(&simnet.Packet{From: addr(0), To: unknown}))
}

// TestTopologyScaleCost stands up a degree-8 topology and records the cost of *existing*.
//
// **This is not a capacity measurement, and it has been misread as one three times.** It pushes a
// five-byte message, so its ~89 goroutines and ~0.9 MiB per node cover standing the topology up and
// nothing else. Carrying a real payload costs about **6.6 MiB per node** -- measured at n=500 in
// TestQ6RealisticMesh, seven times higher -- because in-flight segments, reassembly buffers and
// per-peer queues all scale with the transfer, not with the graph.
//
// Use this to check the graph forms. For "how large a network can we drive", use the payload cell's figures.
// Do not read a latency number out of this test either: a five-byte message measures mesh state.
//
// The resource figures are logged rather than asserted -- they are process-wide, so other tests in
// this binary contribute -- but they are the right order of magnitude for what they do cover.
func TestTopologyScaleCost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const nodes = 30
		edges, err := randomRegular(nodes, 8, 7)
		require.NoError(t, err)
		nw, stop := newSimNetwork(t, networkConfig{
			links: uniformLinks(nodes, 20*simlibp2p.OneMbps),
			edges: edges,
		})
		defer stop()

		topicStr := workload.Topic()
		topics := make([]*pubsub.Topic, nodes)
		subs := make([]*pubsub.Subscription, nodes)
		for i, ps := range nw.Pubsubs {
			topic, err := ps.Join(topicStr)
			require.NoError(t, err)
			registerProcValidator(t, ps, topicStr)
			topics[i] = topic
			sub, err := topic.Subscribe()
			require.NoError(t, err)
			defer sub.Cancel()
			subs[i] = sub
		}
		time.Sleep(meshFormation)
		synctest.Wait()

		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		t.Logf("%d nodes at degree 8: %d goroutines, %d MiB heap (process-wide)",
			nodes, runtime.NumGoroutine(), ms.HeapAlloc>>20)

		// Every node receives, which is the assertion that makes the cost figure meaningful:
		// a graph that came up but does not deliver would cost the same.
		payload := []byte("scale cost probe")
		require.NoError(t, topics[0].Publish(context.Background(), payload))
		for i := 1; i < nodes; i++ {
			msg, err := subs[i].Next(context.Background())
			require.NoError(t, err)
			require.DeepEqual(t, payload, msg.Data, fmt.Sprintf("node %d", i))
		}
	})
}

// TestMultiNodeTopologyForms is the smoke test for the helper itself: a topology larger than two
// nodes comes up, meshes, and carries a message to a node that is not adjacent to the publisher.
// It says nothing about timing.
func TestMultiNodeTopologyForms(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const nodes = 4
		nw, stop := newSimNetwork(t, networkConfig{
			links: uniformLinks(nodes, 20*simlibp2p.OneMbps),
			edges: line(nodes),
		})
		defer stop()
		require.Equal(t, nodes, nw.Len())

		topicStr := workload.Topic()
		topics := make([]*pubsub.Topic, nodes)
		subs := make([]*pubsub.Subscription, nodes)
		for i, ps := range nw.Pubsubs {
			topic, err := ps.Join(topicStr)
			require.NoError(t, err)
			registerProcValidator(t, ps, topicStr)
			topics[i] = topic
			sub, err := topic.Subscribe()
			require.NoError(t, err)
			defer sub.Cancel()
			subs[i] = sub
		}
		time.Sleep(meshFormation)
		synctest.Wait()

		// Publish at one end and read at the other: node 3 has no edge to node 0, so anything
		// it receives was forwarded, which is what makes this a topology test.
		payload := []byte("segment topology smoke test")
		require.NoError(t, topics[0].Publish(context.Background(), payload))

		msg, err := subs[nodes-1].Next(context.Background())
		require.NoError(t, err)
		require.DeepEqual(t, payload, msg.Data)
	})
}

// meshGraph builds the connectivity graph for a mesh experiment.
//
// Use this rather than calling randomRegular with a literal degree: the whole point is that the
// number chosen here is *not* D, and a literal at the call site is how that invariant was lost in
// the first place.
func meshGraph(t *testing.T, n int) []edge {
	t.Helper()
	d := cell.ConnectivityDegree(t, n)
	require.Equal(t, true, d > gossipDhi,
		fmt.Sprintf("connectivity degree %d must exceed Dhi=%d, or every peer can be a mesh peer "+
			"and there are no non-mesh peers to gossip or announce to", d, gossipDhi))
	edges, err := randomRegular(n, d, cell.MeshGraphSeed(t))
	require.NoError(t, err)
	return edges
}

// failPublishOmit is cell.FailPublishOmit, which prints its line when the test ends.
func failPublishOmit(t *testing.T, total int) map[int]bool {
	t.Helper()
	omit, line := cell.FailPublishOmit(t, total)
	if line != "" {
		t.Cleanup(func() { t.Logf("%s", line) })
	}
	return omit
}

// srcPerPeerOmit is cell.SrcPerPeerOmit, which prints its line.
func srcPerPeerOmit(t *testing.T, total, keep int) map[int]bool {
	t.Helper()
	omit, line := cell.SrcPerPeerOmit(t, total, keep)
	if line != "" {
		t.Logf("%s", line)
	}
	return omit
}

// networkDialsBy is the instant a partitioned cell's dials are done by (network.DialsBy).
const networkDialsBy = network.DialsBy
