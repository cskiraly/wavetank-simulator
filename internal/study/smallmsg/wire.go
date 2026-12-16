// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

import (
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/report"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/quic-go/quic-go"
)

// The wire lines: where a slot's downlink bytes went, below the tracer's data and control. Per node,
// over the slot:
//   - link: what the downlink's queue took in, less CoDel's drops (network.DownlinkBytes);
//   - socket: what the downlink handed the node's socket (network.SocketBytes), in bytes and packets; link
//     less socket is the change in what waits in the queue or on the wire;
//   - CoDel's drops on the node's downlink and on its uplink;
//   - QUIC: the bytes the node's connections received (quic-go counts duplicate stream data in it),
//     the bytes its peers declared lost on their connections to it, and the bytes it declared lost on
//     its own. quic-go only ever adds to BytesLost, so a packet declared lost and then delivered stays
//     counted: declared losses toward a node above what CoDel dropped on the way were needless resends.
//   - the bytes of the RPCs the node read whole, each with its length prefix (the instruments'
//     RecvRPC count, wholeBytesOf);
//   - the tracer's data and control, in tier sums.
// So a tier's gap splits, over the slot: link - traced = (link - socket) + (socket - QUIC received)
// + (QUIC received - whole) + (whole - traced). (The simulator's earlier pubsub fork also counted what
// the stream readers pulled from QUIC and the RPCs a read error cut short, from inside the router's
// read loop, which no tracer sees.)
// The lines read counters only; they change nothing a cell does.

// wireConn is one QUIC connection's counters at a slot's start, with its two ends as node indices
// (remote is -1 for a peer outside the network).
type wireConn struct {
	owner, remote int
	at            quic.ConnectionStats
}

// wireTraced is what each node's tracer counted in the slot, by node index: data (the payload of every
// rpc.Publish received, duplicates included), control (the protobuf size of every control message received)
// and data frames received. The wire lines give their tier sums beside the link's, so a tier's gap,
// link - (data + control), is a difference of sums.
type wireTraced struct{ data, ctrl, frames []int64 }

// wireSnap is the counters at a slot's start. whole is each node's bytes of the RPCs read whole since its
// start (wholeBytesOf).
type wireSnap struct {
	link, sock, sockPk, downDrop, upDrop []uint64
	whole                                []uint64
	conns                                map[*quic.Conn]wireConn
}

func takeWireSnap(nw *network.Network) wireSnap {
	s := wireSnap{conns: map[*quic.Conn]wireConn{}}
	if nw == nil || nw.Sim == nil {
		return s
	}
	for _, l := range nw.Sim.LinkStats() {
		s.link = append(s.link, l.Downlink.BytesEnqueued-l.Downlink.BytesDropped)
		s.downDrop = append(s.downDrop, l.Downlink.BytesDropped)
		s.upDrop = append(s.upDrop, l.Uplink.BytesDropped)
	}
	for _, c := range nw.Sim.ConnStats() {
		s.sock = append(s.sock, uint64(c.BytesRcvd))       // lint:ignore uintcast -- a counter that only grows.
		s.sockPk = append(s.sockPk, uint64(c.PacketsRcvd)) // lint:ignore uintcast -- a counter that only grows.
	}
	for _, ps := range nw.Pubsubs {
		s.whole = append(s.whole, uint64(wholeBytesOf(ps))) // lint:ignore uintcast -- a counter that only grows.
	}
	idx := make(map[peer.ID]int, len(nw.Hosts))
	for j, h := range nw.Hosts {
		idx[h.ID()] = j
	}
	for i, h := range nw.Hosts {
		for _, c := range h.Network().Conns() {
			var qc *quic.Conn
			if !c.As(&qc) || qc == nil {
				continue
			}
			remote, ok := idx[c.RemotePeer()]
			if !ok {
				remote = -1
			}
			s.conns[qc] = wireConn{owner: i, remote: remote, at: qc.ConnectionStats()}
		}
	}
	return s
}

// wireSince is a counter's growth; a counter that went down (quic-go's comment allows it for
// BytesLost) counts as no growth, and the caller counts the case.
func wireSince(now, then uint64, backwards *int) int64 {
	if now < then {
		*backwards++
		return 0
	}
	return int64(now - then) // lint:ignore uintcast -- a slot's growth of one counter.
}

// wireReport logs the wire lines for the slot that began at base.
func wireReport(t cell.TB, nw *network.Network, w smallWorkload, base wireSnap, traced wireTraced) {
	t.Helper()
	now := takeWireSnap(nw)
	n := len(nw.Hosts)
	if len(base.link) != n || len(now.link) != n || len(base.sock) != n || len(now.sock) != n {
		t.Logf("        %s", report.WireNoCountersLine(n, len(base.link), len(now.link), len(base.sock), len(now.sock)))
		return
	}
	if len(traced.data) != n || len(traced.ctrl) != n || len(traced.frames) != n {
		t.Logf("        %s", report.WireNoTracerLine(len(traced.data), len(traced.ctrl), len(traced.frames), n))
		return
	}
	if len(base.whole) != n || len(now.whole) != n {
		t.Logf("        %s", report.WireNoReadLine(len(base.whole), len(now.whole), n))
		return
	}
	backwards := 0
	quicRx, quicTx, lostOwn, lostToward := make([]int64, n), make([]int64, n), make([]int64, n), make([]int64, n)
	outside, closed, opened := int64(0), 0, 0
	add := func(c wireConn, then, cur quic.ConnectionStats) {
		quicRx[c.owner] += wireSince(cur.BytesReceived, then.BytesReceived, &backwards)
		quicTx[c.owner] += wireSince(cur.BytesSent, then.BytesSent, &backwards)
		lost := wireSince(cur.BytesLost, then.BytesLost, &backwards)
		lostOwn[c.owner] += lost
		if c.remote >= 0 {
			lostToward[c.remote] += lost
		} else {
			outside += lost
		}
	}
	for qc, c := range now.conns {
		if b, ok := base.conns[qc]; ok {
			add(c, b.at, c.at)
		} else {
			opened++
			add(c, quic.ConnectionStats{}, c.at)
		}
	}
	for qc, b := range base.conns {
		if _, ok := now.conns[qc]; !ok {
			closed++ // closed in the slot: its counters still read, from the pointer held since the start
			add(b, b.at, qc.ConnectionStats())
		}
	}

	type row struct {
		link, sock, sockPk, downDrop, upDrop, quicRx, lostToward, lostOwn []int64
		data, ctrl, frames                                                []int64
		whole                                                             []int64
	}
	rows := map[string]*row{}
	for _, c := range w.classes {
		rows[c] = &row{}
	}
	overLink := 0
	var netLink, netSock, netDown, netUp, netQRx, netQTx, netLostOwn, netLostToward, netData, netCtrl int64
	for i := range n {
		r := rows[w.class[i]]
		if r == nil {
			continue
		}
		if now.sock[i] > now.link[i] {
			overLink++ // a byte cannot leave a queue it never entered
		}
		l := wireSince(now.link[i], base.link[i], &backwards)
		so := wireSince(now.sock[i], base.sock[i], &backwards)
		pk := wireSince(now.sockPk[i], base.sockPk[i], &backwards)
		dd := wireSince(now.downDrop[i], base.downDrop[i], &backwards)
		ud := wireSince(now.upDrop[i], base.upDrop[i], &backwards)
		r.link, r.sock, r.sockPk = append(r.link, l), append(r.sock, so), append(r.sockPk, pk)
		r.downDrop, r.upDrop = append(r.downDrop, dd), append(r.upDrop, ud)
		r.quicRx, r.lostToward, r.lostOwn = append(r.quicRx, quicRx[i]), append(r.lostToward, lostToward[i]), append(r.lostOwn, lostOwn[i])
		r.data, r.ctrl, r.frames = append(r.data, traced.data[i]), append(r.ctrl, traced.ctrl[i]), append(r.frames, traced.frames[i])
		r.whole = append(r.whole, wireSince(now.whole[i], base.whole[i], &backwards))
		netQTx += quicTx[i]
		netLostOwn += lostOwn[i]
		netLostToward += lostToward[i]
	}
	sum := func(v []int64) int64 {
		var s int64
		for _, x := range v {
			s += x
		}
		return s
	}
	for _, name := range w.classes {
		r := rows[name]
		if len(r.sock) == 0 {
			continue
		}
		t.Logf("        %s", report.WireTierLine(report.WireTier{Name: name, Nodes: len(r.sock),
			Socket: smallMedP99(r.sock), Packets: smallMedP99(r.sockPk), DownDrops: smallMedP99(r.downDrop),
			UpDrops: smallMedP99(r.upDrop), QUICRx: smallMedP99(r.quicRx), LostToward: smallMedP99(r.lostToward),
			LostOwn: smallMedP99(r.lostOwn),
			Sum: report.WireSums{Link: sum(r.link), Socket: sum(r.sock), Packets: sum(r.sockPk), DownDrops: sum(r.downDrop),
				UpDrops: sum(r.upDrop), QUICRx: sum(r.quicRx), LostToward: sum(r.lostToward), LostOwn: sum(r.lostOwn),
				Data: sum(r.data), Ctrl: sum(r.ctrl), Frames: sum(r.frames), Whole: sum(r.whole)}}))
		netLink += sum(r.link)
		netSock += sum(r.sock)
		netDown += sum(r.downDrop)
		netUp += sum(r.upDrop)
		netQRx += sum(r.quicRx)
		netData += sum(r.data)
		netCtrl += sum(r.ctrl)
	}
	// The network's link and socket again, read afresh by the run-wide helpers (nothing runs in between: the
	// report runs after synctest.Wait, and reading advances no clock). The report compares them with the tiers' sums,
	// and the declared losses by their owners with those by their remote ends.
	// What the writers wrote in the slot (the instruments' upload counters, reset at the slot's start): a data frame's
	// whole publish field, topic and tags included, so written data over written frames is a frame's size on the
	// wire, against the traced data's payload alone.
	var wData, wFrames, wAll int64
	for _, ps := range nw.Pubsubs {
		u := cell.UploadStatsOf(ps)
		wData += u.PushBytes + u.AnswerBytes
		wFrames += u.PushFrames + u.AnswerFrames
		wAll += u.AllBytes
	}
	t.Logf("        %s", report.WireNetworkLine(report.WireNetwork{Link: netLink, LinkHelper: int64(network.LinkRxSince(nw, base.link)),
		Socket: netSock, SocketHelper: int64(network.SocketRxSince(nw, base.sock)), DownDrops: netDown, UpDrops: netUp,
		QUICTx: netQTx, QUICRx: netQRx, LostOwn: netLostOwn, LostToward: netLostToward, LostOutside: outside,
		Data: netData, Ctrl: netCtrl, WrittenData: wData, WrittenFrames: wFrames, WrittenAll: wAll, Closed: closed,
		Opened: opened, OverLink: overLink, Backwards: backwards}))
}

// smallMedP99 is v's median and p99 by smallMedianP99, as the lines take them.
func smallMedP99(v []int64) report.MedP99 {
	p50, p99 := smallMedianP99(v)
	return report.MedP99{P50: p50, P99: p99}
}

// wholeBytesOf is the bytes of the RPCs the node read whole since its start, each with its length prefix.
func wholeBytesOf(ps *pubsub.PubSub) int64 { return cell.InstrumentsFor(ps).WholeBytes() }
