// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package report

import "fmt"

// MedP99 is a per-node figure's median and p99 over a set of nodes (the small-messages study's smallMedianP99).
type MedP99 struct{ P50, P99 int64 }

// WireSums is a tier's wire counters summed over its nodes: the downlinks' intake, the sockets' bytes and packets,
// the downlinks' and uplinks' drops, QUIC's bytes received and declared lost (toward the node, and on its own
// sends), the tracers' data, control and data frames, and the whole messages' bytes read.
type WireSums struct {
	Link, Socket, Packets, DownDrops, UpDrops, QUICRx, LostToward, LostOwn, Data, Ctrl, Frames, Whole int64
}

// WireTier is one tier's wire line: its name and nodes, its nodes' counters per node, and their sums.
type WireTier struct {
	Name                                                             string
	Nodes                                                            int
	Socket, Packets, DownDrops, UpDrops, QUICRx, LostToward, LostOwn MedP99
	Sum                                                              WireSums
}

// WireTierLine is a small-messages slot's wire line of one tier.
func WireTierLine(w WireTier) string {
	s := w.Sum
	return fmt.Sprintf("wire [%s %d] per node p50/p99: socket %d/%d B in %d/%d packets; downlink drops %d/%d, uplink drops %d/%d; QUIC received %d/%d, declared lost toward it %d/%d, on its own sends %d/%d; tier sums: link %d, socket %d, packets %d, downlink drops %d, uplink drops %d, QUIC received %d, lost toward %d, lost own %d, traced data %d, traced control %d, data frames %d, whole %d",
		w.Name, w.Nodes, w.Socket.P50, w.Socket.P99, w.Packets.P50, w.Packets.P99, w.DownDrops.P50, w.DownDrops.P99,
		w.UpDrops.P50, w.UpDrops.P99, w.QUICRx.P50, w.QUICRx.P99, w.LostToward.P50, w.LostToward.P99, w.LostOwn.P50,
		w.LostOwn.P99, s.Link, s.Socket, s.Packets, s.DownDrops, s.UpDrops, s.QUICRx, s.LostToward, s.LostOwn, s.Data,
		s.Ctrl, s.Frames, s.Whole)
}

// WireNetwork is the network's wire line: the tiers' sums, the run-wide helpers' link and socket, QUIC's counts,
// the tracers' and the writers' bytes, and the connections and counters that moved.
type WireNetwork struct {
	Link, LinkHelper, Socket, SocketHelper, DownDrops, UpDrops int64
	QUICTx, QUICRx, LostOwn, LostToward, LostOutside           int64
	Data, Ctrl, WrittenData, WrittenFrames, WrittenAll         int64
	Closed, Opened, OverLink, Backwards                        int
}

// WireNetworkLine is a small-messages slot's wire line of the whole network.
func WireNetworkLine(w WireNetwork) string {
	return fmt.Sprintf("wire, network: link %d (helper %d), socket %d (helper %d), downlink drops %d, uplink drops %d; QUIC sent %d, received %d, declared lost %d (toward nodes %d, toward peers outside %d); traced data %d, control %d; written data %d in %d frames, written in all %d; connections closed %d, opened %d; nodes with socket over link since the start %d; counters that went down %d",
		w.Link, w.LinkHelper, w.Socket, w.SocketHelper, w.DownDrops, w.UpDrops, w.QUICTx, w.QUICRx, w.LostOwn,
		w.LostToward, w.LostOutside, w.Data, w.Ctrl, w.WrittenData, w.WrittenFrames, w.WrittenAll, w.Closed, w.Opened,
		w.OverLink, w.Backwards)
}

// WireNoCountersLine is the wire report's one line when the network's link or socket counters miss a node: the
// nodes, and the links and sockets at the slot's start and now.
func WireNoCountersLine(n, baseLinks, nowLinks, baseSocks, nowSocks int) string {
	return fmt.Sprintf("wire: no simnet counters (%d nodes, %d and %d links, %d and %d sockets)", n, baseLinks, nowLinks,
		baseSocks, nowSocks)
}

// WireNoTracerLine is the wire report's one line when the tracers' counts miss a node: the nodes with data,
// control and frame counts, of n.
func WireNoTracerLine(data, ctrl, frames, n int) string {
	return fmt.Sprintf("wire: tracer counts for %d, %d and %d of %d nodes", data, ctrl, frames, n)
}

// WireNoReadLine is the wire report's one line when the whole messages' read counters miss a node: the nodes
// counted at the slot's start and now, of n.
func WireNoReadLine(base, now, n int) string {
	return fmt.Sprintf("wire: read counters for %d and %d of %d nodes", base, now, n)
}
