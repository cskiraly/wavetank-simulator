// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package network

// Bytes on the wire, per node: what each node's downlink took in (less its drops), UDP payloads with every QUIC
// header and acknowledgement in them, for all protocols on the host. It is the one byte count that
// does not depend on where an arm's own counters sit, so it compares arms whose application
// counters differ in kind: a gossipsub message is counted whole when it arrives, while ethp2p's
// broadcast cancels chunk streams in flight and their data never reaches an application read.

// DownlinkBytes is each node's downlink byte counter now: bytes enqueued minus bytes dropped.
func DownlinkBytes(nw *Network) []uint64 {
	if nw == nil || nw.Sim == nil {
		return nil
	}
	stats := nw.Sim.LinkStats()
	out := make([]uint64, len(stats))
	for i, s := range stats {
		out[i] = s.Downlink.BytesEnqueued - s.Downlink.BytesDropped
	}
	return out
}

// SocketBytes is each node's socket receive counter now: what its downlink handed it. DownlinkBytes
// counts at the queue's intake instead, so over an interval the two differ by the change in what
// waits in the queue (more at the end than the start makes link rx the larger).
func SocketBytes(nw *Network) []uint64 {
	if nw == nil || nw.Sim == nil {
		return nil
	}
	stats := nw.Sim.ConnStats()
	out := make([]uint64, len(stats))
	for i, s := range stats {
		out[i] = uint64(s.BytesRcvd)
	}
	return out
}

// LinkRxSince sums, over the network, what the downlinks took in less their drops since base.
func LinkRxSince(nw *Network, base []uint64) int {
	now := DownlinkBytes(nw)
	if now == nil || len(base) != len(now) {
		return 0
	}
	var sum uint64
	for i := range now {
		sum += now[i] - base[i]
	}
	return int(sum)
}

// SocketRxSince sums, over the network, what the sockets received since base.
func SocketRxSince(nw *Network, base []uint64) int {
	now := SocketBytes(nw)
	if now == nil || len(base) != len(now) {
		return 0
	}
	var sum uint64
	for i := range now {
		sum += now[i] - base[i]
	}
	return int(sum)
}
