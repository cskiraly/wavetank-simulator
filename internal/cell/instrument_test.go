// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell_test

// The instruments' test. TestInstrumentationObservesTheWire runs the recording tracer
// (internal/trace) on two nodes and holds what it records to what was published. It is what
// justifies trusting the cells' byte figures, so it stays beside the cells that report them. Its
// companion on the payloads' compression, TestPayloadEntropy, is in internal/network.

import (
	"bytes"
	"context"
	"testing"
	"testing/synctest"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/clp2pinterface"
	"github.com/cskiraly/wavetank-simulator/internal/consensus"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/require"
	"github.com/cskiraly/wavetank-simulator/internal/segments"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
)

// TestInstrumentationObservesTheWire validates the tracer before any measurement trusts it: the
// publisher's sends and the receiver's deliveries must both line up with what was published.
func TestInstrumentationObservesTheWire(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tracers := []*trace.RecordingTracer{trace.NewRecordingTracer(), trace.NewRecordingTracer()}
		nw, stop := cell.NewNetwork(t, cell.NetworkSpec{
			Links: network.UniformLinks(2, 20*simlibp2p.OneMbps),
			Edges: network.Line(2),
			PerNodeOpts: func(i int) []pubsub.Option {
				return []pubsub.Option{pubsub.WithRawTracer(tracers[i])}
			},
		})
		defer stop()

		const slot = consensus.Slot(96)
		payload := network.HighEntropyPayload(256<<10, 7)

		// Subscribe the publisher too, not just the receiver. A node that joins without
		// subscribing publishes through fanout rather than the mesh, and a real Prysm node
		// subscribes to the topics it publishes on -- so not subscribing here would measure the
		// wrong code path. This is what cell.JoinAndSubscribeAll exists to get right by default.
		topics, subs, cancelSubs := cell.JoinAndSubscribeAll(t, nw, false)
		defer cancelSubs()
		topic0, sub1 := topics[0], subs[1]

		segs := cell.SignedSegments(t, slot, 3, payload, segments.DefaultSegmentSize)
		// The digest table maps wire bytes back to segment index, so the tracer needs no decoder.
		known := make(map[trace.Digest]int, len(segs))
		wire := make([][]byte, len(segs))
		for i, s := range segs {
			var buf bytes.Buffer
			_, err := clp2pinterface.EncodeGossip(&buf, s)
			require.NoError(t, err)
			wire[i] = buf.Bytes()
			known[trace.DigestOf(wire[i])] = i
		}

		for _, w := range wire {
			require.NoError(t, topic0.Publish(context.Background(), w))
		}
		for range segs {
			_, err := sub1.Next(context.Background())
			require.NoError(t, err)
		}
		synctest.Wait()

		// The publisher forwarded every segment to its one peer, in publication order.
		sent := tracers[0].SendOrderTo(nw.Hosts[1].ID(), known)
		require.Equal(t, len(segs), len(sent), "publisher should have sent every segment")
		for i, idx := range sent {
			require.Equal(t, i, idx, "publisher sent out of order")
		}

		// The receiver saw them all, and the tracer's view matches the subscription's.
		got := tracers[1].ArrivalOrder(known)
		require.Equal(t, len(segs), len(got), "receiver should have been delivered every segment")

		_, firstIdx, ok := tracers[1].FirstForward(known)
		require.Equal(t, false, ok, "a leaf node has nobody to forward to")
		_ = firstIdx

		_, _, recvBytes, sentBytes := tracers[1].Counts()
		require.Equal(t, true, recvBytes > 0, "receiver should have counted bytes")
		require.Equal(t, 0, sentBytes, "a leaf node sends no payload")
		require.Equal(t, 1, tracers[0].MeshPeers(), "publisher should be grafted to its one peer")
	})
}
