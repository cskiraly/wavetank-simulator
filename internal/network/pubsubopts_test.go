// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package network

import (
	"context"
	"runtime"
	"testing"
	"testing/synctest"
	"time"
	"weak"

	"github.com/cskiraly/wavetank-simulator/internal/require"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/marcopolo/simnet"
)

// TestHeartbeatDelayKeepsParams checks that WithHeartbeatInitialDelay installs the parameters an earlier WithParams
// gave the router, with only the delay changed, and that the registry lets the router go: once the router's bubble
// has ended and the router is collected, its entry is gone.
func TestHeartbeatDelayKeepsParams(t *testing.T) {
	p := MeshParams(5, 3)
	const d = 7 * time.Millisecond
	var k weak.Pointer[pubsub.PubSub]
	synctest.Test(t, func(t *testing.T) {
		nw := &simnet.Simnet{LatencyFunc: func(*simnet.Packet) time.Duration { return time.Millisecond }}
		nw.Start()
		defer nw.Close()
		h, err := NewSimHost(1, 0, nw, UniformLinks(1, 50_000_000)[0].LinkSettings)
		require.NoError(t, err)
		defer h.Close()
		synctest.Wait()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, err := pubsub.NewGossipSub(ctx, h, WithParams(p), WithHeartbeatInitialDelay(d))
		require.NoError(t, err)
		k = weak.Make(ps)
		v, ok := paramsOf.Load(k)
		require.Equal(t, true, ok, "no parameters recorded for the router")
		want := p
		want.HeartbeatInitialDelay = d
		require.DeepEqual(t, want, v.(pubsub.GossipSubParams))
	})
	// Every goroutine of the bubble has exited, so only the registry could still hold the router.
	for range 200 {
		runtime.GC()
		if _, ok := paramsOf.Load(k); !ok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("the registry still holds the parameters of a router that nothing else holds")
}
