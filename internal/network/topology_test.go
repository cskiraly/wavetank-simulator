// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package network_test

// The topologies' tests: the graph generators, the per-pair latency lookup, and two networks
// stood up on simnet, one to record what a standing network costs and one to see a multi-node
// topology mesh and carry a message. The networks are built by cell.NewNetwork, as the cells
// build theirs, with the arm's settings handed over as pubsub options.

import (
	"context"
	"fmt"
	"net"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/require"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
	"github.com/marcopolo/simnet"
)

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
//   - The segment study's partial-messages variant announces through `EmitGossip`, which is
//     handed exactly those non-mesh peers, so **the announce half of announce-then-pull had
//     never run at all**.
//
// Real Prysm holds up to 70 connections (`--p2p-max-peers`) and grafts `D = 8` of them per topic,
// leaving ~62 outside the mesh. What matters for the mechanisms above is only that the degree
// exceed `Dhi = 12`, so that some peers are guaranteed to sit outside the mesh however grafting
// lands.

// TestTopologyGenerators checks the graphs before any of them carries an experiment. A wrong
// edge list produces a plausible-looking measurement of the wrong thing.
func TestTopologyGenerators(t *testing.T) {
	t.Run("line", func(t *testing.T) {
		es := network.Line(5)
		require.Equal(t, 4, len(es))
		require.Equal(t, true, network.Connected(5, es))
		d := network.Degrees(5, es)
		require.DeepEqual(t, []int{1, 2, 2, 2, 1}, d)
		require.Equal(t, 0, len(network.Line(1)), "a single node has no edges")
	})

	t.Run("star", func(t *testing.T) {
		es := network.Star(5)
		require.Equal(t, 4, len(es))
		require.Equal(t, true, network.Connected(5, es))
		d := network.Degrees(5, es)
		require.DeepEqual(t, []int{4, 1, 1, 1, 1}, d)
	})

	t.Run("grid", func(t *testing.T) {
		es := network.Grid(3, 3)
		// 2 horizontal per row x 3 rows, plus 2 vertical per column x 3 columns.
		require.Equal(t, 12, len(es))
		require.Equal(t, true, network.Connected(9, es))
		d := network.Degrees(9, es)
		require.Equal(t, 2, d[0], "corner has two neighbours")
		require.Equal(t, 4, d[4], "centre has four neighbours")
		require.Equal(t, 3, d[1], "edge has three neighbours")
	})

	t.Run("random regular is regular and connected", func(t *testing.T) {
		es, err := network.RandomRegular(20, 8, 42)
		require.NoError(t, err)
		require.Equal(t, 20*8/2, len(es))
		require.Equal(t, true, network.Connected(20, es))
		for i, d := range network.Degrees(20, es) {
			require.Equal(t, 8, d, fmt.Sprintf("node %d degree", i))
		}
	})

	t.Run("random regular is deterministic in seed", func(t *testing.T) {
		a, err := network.RandomRegular(20, 8, 42)
		require.NoError(t, err)
		b, err := network.RandomRegular(20, 8, 42)
		require.NoError(t, err)
		require.DeepEqual(t, a, b)
		c, err := network.RandomRegular(20, 8, 43)
		require.NoError(t, err)
		require.Equal(t, false, network.EqualEdges(a, c), "a different seed should give a different graph")
	})

	t.Run("random regular rejects impossible parameters", func(t *testing.T) {
		_, err := network.RandomRegular(5, 5, 1)
		require.NotNil(t, err, "degree must be below the node count")
		_, err = network.RandomRegular(5, 3, 1)
		require.NotNil(t, err, "n*d must be even")
	})

	t.Run("mixing moves away from the ring it starts from", func(t *testing.T) {
		es, err := network.RandomRegular(20, 8, 42)
		require.NoError(t, err)
		require.Equal(t, false, network.EqualEdges(es, network.Circulant(20, 8)), "swaps should have changed the graph")
	})

	t.Run("link settings", func(t *testing.T) {
		u := network.UniformLinks(6, 20*simlibp2p.OneMbps)
		require.Equal(t, 6, u[0].Count)
		require.Equal(t, u[0].LinkSettings.Downlink.BitsPerSecond, u[0].LinkSettings.Uplink.BitsPerSecond)

		// Cells that measure a sender's uplink need it to be the scarce resource rather than the
		// receiver's downlink -- see the note on asymmetricLinks.
		a := network.AsymmetricLinks(6, 5*simlibp2p.OneMbps, 100*simlibp2p.OneMbps)
		require.Equal(t, true,
			a[0].LinkSettings.Uplink.BitsPerSecond < a[0].LinkSettings.Downlink.BitsPerSecond)
	})

	t.Run("connected detects a split graph", func(t *testing.T) {
		require.Equal(t, false, network.Connected(4, []network.Edge{network.NewEdge(0, 1), network.NewEdge(2, 3)}))
	})
}

// TestLatencyMatrix checks the per-pair lookup, which is the capability the harness offers and
// the experiments have not been using.
func TestLatencyMatrix(t *testing.T) {
	// Node 2 is "far": every packet touching it costs more.
	f := network.LatencyMatrix(4, func(from, to int) time.Duration {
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
	require.Equal(t, network.DefaultLatency, f(&simnet.Packet{From: addr(0), To: unknown}))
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
		edges, err := network.RandomRegular(nodes, 8, 7)
		require.NoError(t, err)
		nw, stop := cell.NewNetwork(t, cell.NetworkSpec{
			Links: network.UniformLinks(nodes, 20*simlibp2p.OneMbps),
			Edges: edges,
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
		time.Sleep(network.MeshFormation)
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
		nw, stop := cell.NewNetwork(t, cell.NetworkSpec{
			Links: network.UniformLinks(nodes, 20*simlibp2p.OneMbps),
			Edges: network.Line(nodes),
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
		time.Sleep(network.MeshFormation)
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
