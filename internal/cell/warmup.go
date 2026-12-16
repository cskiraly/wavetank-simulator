// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

// Link-level transport warm-up: grow every QUIC connection's congestion window before the
// measured publish, without touching anything above the transport.
//
// Why this exists. quic-go starts a connection with a 40 KiB congestion window
// (initialCongestionWindow=32 packets x InitialPacketSize=1280), so a sender that puts more than
// that on a link in one burst pays slow start. Our figures start their clock at publish, on
// connections that have carried only control traffic -- which is application-limited and so does
// not grow the window. 40 KiB is 3.2x what RFC 9002 recommends, which is why the threshold is
// worth being able to move.
//
// Why a raw stream rather than a warm-up topic. A decoy publish warms the transport *and* fills
// the seen cache, message cache and IDONTWANT state, and the second effect can outweigh the first
// -- measured at K=128, where warming made the arm 62% slower. A stream on a dummy protocol is
// invisible to gossipsub: the pubsub tracers never fire, so no counter reset is needed and no
// protocol state is disturbed. Coverage is exact rather than a mesh subset, because the congestion
// window is a property of the sender, so every node warming toward all of its peers warms every
// connection in both directions.
//
// What this cannot do. The congestion window is internal to quic-go, so this warms *blind*: there
// is no way to read back the window achieved. WarmupStats therefore reports the second-half
// throughput of each transfer, which is the best available proxy -- a flow that finishes near line
// rate has a window at least the bandwidth-delay product. The quic-go override (option B) sets the
// window to a known value instead, and the two are meant to check each other.

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"sync"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	p2pnet "github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
)

// WarmupProtocol is deliberately not an Ethereum protocol id: nothing should ever route this.
const WarmupProtocol = protocol.ID("/wavetank/transport-warmup/1.0.0")

// WarmupChunk is one initial congestion window, so the first chunk is the one that fits without
// waiting for an acknowledgement and every later one measures growth.
const WarmupChunk = 40 << 10

// WarmupDrain is how long to let the links empty after warming, in virtual time. Generous on
// purpose: it costs nothing, and an incompletely drained warm-up is indistinguishable from a
// warm-up that made things worse.
const WarmupDrain = 5 * time.Second

// ApplyInitialCWND sets QUIC's initial congestion window, in packets, from
// SEGMENT_INITIAL_CWND_PACKETS. Unset leaves quic-go's own value.
//
// This is the alternative to warming: instead of sending traffic to grow the window past its
// starting point, start it where you want. It sends nothing, so unlike every warm-up it perturbs
// no other layer -- no protocol state, no queues, no RTT estimates.
//
// It sets the *default* rather than a Config field because go-libp2p's quicreuse builds its own
// quic.Config from an unexported package variable, so the field is unreachable from here. Needs
// a quic-go fork at v0.64.1 or later that adds the setter, through a local
// `replace github.com/quic-go/quic-go => ...` in go.mod (deliberately not committed), and the
// `quicfork` build tag; without the tag the sweep fails loudly instead of
// silently measuring the default window. The tagged implementations live in
// quicwindow_fork.go / quicwindow_default.go.
//
// Reference points, at quic-go's 1280-byte packet size: 10 packets = 12.5 KiB is what RFC 9002
// §7.2 recommends, 32 = 40 KiB is quic-go's default, and the per-connection fair-share
// bandwidth-delay product at D=8 on a 50 Mbps uplink is ~38 KiB -- so the default sits almost
// exactly on the BDP for this workload, apparently by coincidence.
func ApplyInitialCWND(t TB) {
	v := scenario.Getenv("SEGMENT_INITIAL_CWND_PACKETS")
	if v == "" {
		return
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		t.Fatalf("bad SEGMENT_INITIAL_CWND_PACKETS %q", v)
	}
	setInitialCWND(t, uint32(n))
	t.Logf("      initial congestion window: %d packets (%d KiB at 1280 B/packet)", n, n*1280>>10)
}

// WarmupBytes reports how many bytes to push per connection, 0 when disabled.
//
// Sizing: in slow start the window grows by roughly one byte per byte acknowledged, so the target
// is about the window wanted. The bandwidth-delay product is the point past which more buys
// nothing -- 50 Mbps x 50 ms RTT is ~305 KiB -- so 320 KiB is a sensible default once enabled.
func WarmupBytes(t TB) int {
	v := scenario.Getenv("SEGMENT_WARMUP_BYTES")
	if v == "" {
		return 0
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		t.Fatalf("bad SEGMENT_WARMUP_BYTES %q", v)
	}
	return n
}

// WarmupStats is the self-check. Without it a warm-up that self-congested and backed off looks
// exactly like one that worked.
type WarmupStats struct {
	Links      int
	Bytes      int
	Elapsed    time.Duration
	FirstHalf  time.Duration // summed across links
	SecondHalf time.Duration
}

// SecondHalfRate returns the mean throughput of the back half of the transfers, in bits/sec.
//
// This is the number to read. If it approaches the link rate the windows grew; if it sits near the
// first-half rate the warm-up achieved little; if it is *below* it, the warm-up congested the
// network and the windows may have backed off past where they started.
func (w WarmupStats) SecondHalfRate() float64 {
	if w.SecondHalf <= 0 || w.Links == 0 {
		return 0
	}
	return float64(w.Bytes/2*8) * float64(w.Links) / w.SecondHalf.Seconds()
}

func (w WarmupStats) FirstHalfRate() float64 {
	if w.FirstHalf <= 0 || w.Links == 0 {
		return 0
	}
	return float64(w.Bytes/2*8) * float64(w.Links) / w.FirstHalf.Seconds()
}

// registerWarmupHandlers installs a read-and-discard handler on every host.
func registerWarmupHandlers(nw *network.Network) {
	for _, h := range nw.Hosts {
		h.SetStreamHandler(WarmupProtocol, func(s p2pnet.Stream) {
			_, _ = io.Copy(io.Discard, s)
			_ = s.Close()
		})
	}
}

// TransportWarmUp is the driver's link-level warm-up (SEGMENT_WARMUP_BYTES): every link warmed with WarmupBytes
// (warmConnections), then drained and settled, and the line the driver prints for it. It returns false when the knob
// is off, with nothing done.
func TransportWarmUp(t TB, ctx context.Context, nw *network.Network) (string, bool) {
	n := WarmupBytes(t)
	if n <= 0 {
		return "", false
	}
	ws := warmConnections(t, ctx, nw, n)
	// Let the warm-up fully drain before the clock starts. A stream Close only closes
	// the write side, and synctest.Wait returns without advancing the clock, so
	// neither alone empties the links: the measured publish would contend with
	// warm-up bytes still in flight and read as the warm-up making things slower.
	// Virtual time, so the sleep is free, and quic-go does not shrink the congestion
	// window when a connection idles.
	time.Sleep(WarmupDrain)
	network.Settle(false)
	return fmt.Sprintf("transport warm-up: %d links x %dKiB, first half %.1f Mbps, second half %.1f Mbps, %v",
		ws.Links, ws.Bytes>>10, ws.FirstHalfRate()/1e6, ws.SecondHalfRate()/1e6, ws.Elapsed), true
}

// warmConnections pushes bytes down every connection, one peer at a time per node.
//
// Sequential per node on purpose. Warming all of a node's peers at once puts 20 flows on one
// uplink, which congests the link, drops packets and backs the windows off -- the warm-up would
// then leave the network *worse* than cold. One flow at a time still saturates the uplink, which
// is what grows the window fastest, and peers are visited in a per-node rotation so arrivals
// spread across receivers instead of converging on whoever sorts first.
func warmConnections(t TB, ctx context.Context, nw *network.Network, perLink int) WarmupStats {
	t.Helper()
	if perLink <= 0 {
		return WarmupStats{}
	}
	registerWarmupHandlers(nw)

	buf := make([]byte, WarmupChunk)
	for i := range buf {
		buf[i] = byte(i * 31)
	}

	var mu sync.Mutex
	stats := WarmupStats{Bytes: perLink}
	start := time.Now()

	var wg sync.WaitGroup
	for i, h := range nw.Hosts {
		wg.Add(1)
		go func(i int, h hostWithNetwork) {
			defer wg.Done()
			peers := h.Network().Peers()
			for k := range peers {
				// Rotate the starting point per node so every node does not begin with the
				// same peer, which would pile every first flow onto one receiver.
				p := peers[(k+i)%len(peers)]
				first, second, ok := WarmOnePeer(ctx, h, p, buf, perLink)
				if !ok {
					continue
				}
				mu.Lock()
				stats.Links++
				stats.FirstHalf += first
				stats.SecondHalf += second
				mu.Unlock()
			}
		}(i, h)
	}
	wg.Wait()
	stats.Elapsed = time.Since(start)
	return stats
}

// hostWithNetwork is the slice of host.Host this file needs, named so the loop above reads.
type hostWithNetwork interface {
	Network() p2pnet.Network
	NewStream(context.Context, peer.ID, ...protocol.ID) (p2pnet.Stream, error)
	SetStreamHandler(protocol.ID, p2pnet.StreamHandler)
}

// WarmOnePeer writes perLink bytes to one peer, timing each half of the transfer.
//
// Writes block once the congestion and flow-control windows are full, which is what makes the
// halves comparable: the second half is faster exactly to the extent the window grew.
func WarmOnePeer(ctx context.Context, h hostWithNetwork, p peer.ID, buf []byte, perLink int) (first, second time.Duration, ok bool) {
	s, err := h.NewStream(ctx, p, WarmupProtocol)
	if err != nil {
		// A peer that will not accept the stream is not a failure of the cell: it warms
		// nothing and is counted by its absence from links.
		return 0, 0, false
	}
	defer func() { _ = s.Close() }()

	half := perLink / 2
	t0 := time.Now()
	if !writeN(s, buf, half) {
		return 0, 0, false
	}
	t1 := time.Now()
	if !writeN(s, buf, perLink-half) {
		return 0, 0, false
	}
	return t1.Sub(t0), time.Since(t1), true
}

func writeN(w io.Writer, buf []byte, n int) bool {
	for n > 0 {
		c := min(n, len(buf))
		if _, err := w.Write(buf[:c]); err != nil {
			return false
		}
		n -= c
	}
	return true
}
