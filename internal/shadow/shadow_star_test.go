// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package shadow_test

// The in-process harness on a star: one publisher, n-1 leaves, every leaf in the publisher's mesh.
// It isolates how the publisher's uplink is shared across its parallel mesh pushes -- the leaves'
// completion times are all near D x (message / rate) when the flows share fairly, and spread from
// one message time upwards when one flow at a time wins -- which is the first place the Shadow
// network and simnet can differ on a whole message. SHADOW_STAR=1 runs it; SHADOW_EDGES=star runs
// the same cell under Shadow.

import (
	"context"
	"sort"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/require"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/marcopolo/simnet"
)

func TestShadowStar(t *testing.T) {
	if scenario.Getenv("SHADOW_STAR") == "" {
		t.Skip("SHADOW_STAR=1 runs the whole-message star cell in the in-process harness")
	}
	qc := cell.ConfigFromEnv(t)
	require.Equal(t, 1, len(qc.Arms), "one arm")
	n := shadowN(t)
	v := qc.Variant(t, qc.Arms[0], cell.EnvMbps("SEGMENT_UP_MBPS", network.DefaultRate), network.DefaultLatency, n)
	synctest.Test(t, func(t *testing.T) {
		tracers := make([]*trace.RecordingTracer, n)
		for i := range tracers {
			tracers[i] = trace.NewRecordingTracer()
		}
		nw, stop := cell.NewNetwork(t, cell.NetworkSpec{
			Links:   cell.MeshLinksLogged(t, n, network.DefaultRate),
			Edges:   network.Star(n),
			Latency: simnet.StaticLatency(network.DefaultLatency),
			PerNodeOpts: func(i int) []pubsub.Option {
				opts := []pubsub.Option{pubsub.WithRawTracer(tracers[i])}
				opts = append(opts, cell.StructuredIDOpts()...)
				return append(opts, v.PubsubOpts(t, i)...)
			},
		})
		defer stop()
		topics, subs, cancelSubs := cell.JoinAndSubscribeAll(t, nw, false)
		defer cancelSubs()
		// A leaf's mesh is the publisher alone, below Dlo, so the mesh cannot be awaited; the
		// join's formation sleep has run, and the publisher's mesh is what the cell is about.
		t.Logf("publisher mesh %d of %d leaves", tracers[0].MeshPeers(), n-1)
		ctx, cancel := context.WithTimeout(context.Background(), network.NetworkOpTimeout)
		defer cancel()
		var wg sync.WaitGroup
		times := make([]time.Duration, n)
		start := time.Now()
		for i := 1; i < n; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				if v.WatchNode(ctx, idx, nw.Pubsubs[idx], subs[idx]) {
					times[idx] = time.Since(start)
				}
			}(i)
		}
		require.NoError(t, v.PublishFrom(ctx, topics[0], nw.Pubsubs[0], cell.FailPublishOmitLogged(t, len(v.Arm.Msgs))))
		wg.Wait()
		sorted := append([]time.Duration(nil), times[1:]...)
		sort.Slice(sorted, func(a, b int) bool { return sorted[a] < sorted[b] })
		var text string
		for _, d := range sorted {
			text += " " + d.Round(time.Millisecond).String()
		}
		_, _, _, tx := tracers[0].Counts()
		t.Logf("star n=%d %s: leaf completion times%s; publisher tx %d B", n, v.Arm.Name, text, tx)
	})
}
