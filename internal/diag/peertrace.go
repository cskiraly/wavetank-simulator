// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package diag

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/host/eventbus"
)

// SMSG_PEER_TRACE=1 (written for the cause of a K1 failure in a 100-node run at 8 partitions): every
// node keeps a log of its peers' lifecycle as its host and its gossipsub see it. The log holds each
// connection opened and closed, with its direction, and each outbound gossipsub stream opened and
// closed (the router's OnNewOutboundStream and OnClosedOutboundStream). It also holds pubsub's own
// debug lines about a peer: a stream that failed to open, a peer declared dead while still
// connected and its writer respawned, a backoff given up, an inbound stream replaced, a write that
// failed. When the subnets have settled, the cell logs how many of each there were over every
// node, the (node, peer) pairs with more than one connection opened, and the pairs connected at
// that instant with no outbound stream open (pubsub's writer to the peer is gone, so the peer never
// hears the node's subscriptions). After a K1 failure it logs each differing edge's events, from
// both ends. Since 2026-11-28 it also holds each Identify of a peer, completed or failed with its
// error: pubsub opens a writer only to an identified peer, so a failed Identify leaves the edge
// with one direction, which hides both ends from each other (package network's
// TestOneDirectionHidesBothEnds). Its event subscription is closed by Close, in each node's bubble.
//
// Each of pubsub's debug lines then costs a record (the rpc logger's lines are dropped before
// one is made), so it is a diagnostic and off by default. It works in one bubble and in
// partitions alike.

// peerTraceKept are pubsub's log messages about one peer's lifecycle (comm.go, pubsub.go), by
// prefix. Every other line is dropped.
var peerTraceKept = []string{
	"error opening new stream to peer",
	"peer declared dead but still connected",
	"error updating backoff",
	"duplicate inbound stream",
	"new stream for unknown peer",
	"already have connection to peer",
	"unexpected message from peer",
	"error writing message to peer",
	"error popping message from the queue",
	"closing stream for blacklisted peer",
	"ignoring connection from blacklisted peer",
}

type peerEvent struct {
	at     time.Duration // virtual time since the node's host was made
	peer   peer.ID
	what   string // the kind of event: what the counts are by
	detail string // a connection's direction and id, a stream's protocol, an error
}

// peerTrace is one node's log. Its host's notifiee, its pubsub's logger and its tracer write to
// it from the node's bubble; the cell reads it at a meeting of every partition.
type peerTrace struct {
	mu    sync.Mutex
	Start time.Time
	ev    []peerEvent
	idSub event.Subscription // Identify's events, read by a goroutine in the node's bubble
}

func (tr *peerTrace) Add(p peer.ID, what, detail string) {
	now := time.Now()
	tr.mu.Lock()
	tr.ev = append(tr.ev, peerEvent{at: now.Sub(tr.Start), peer: p, what: what, detail: detail})
	tr.mu.Unlock()
}

// About is the node's events About peer p, in order.
func (tr *peerTrace) About(p peer.ID) string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	var out []string
	for _, e := range tr.ev {
		if e.peer != p {
			continue
		}
		s := fmt.Sprintf("%.3fs %s", e.at.Seconds(), e.what)
		if e.detail != "" {
			s += " (" + e.detail + ")"
		}
		out = append(out, s)
	}
	if len(out) == 0 {
		return "none"
	}
	return "[" + strings.Join(out, "; ") + "]"
}

type PeerTraces struct{ Nodes []*peerTrace }

// NewPeerTraces reads SMSG_PEER_TRACE: nil unless it is 1.
func NewPeerTraces(t TB, n int) *PeerTraces {
	t.Helper()
	switch s := scenario.Getenv("SMSG_PEER_TRACE"); s {
	case "":
		return nil
	case "1":
	default:
		t.Fatalf("bad SMSG_PEER_TRACE %q: 1, or unset", s)
	}
	pt := &PeerTraces{Nodes: make([]*peerTrace, n)}
	for i := range pt.Nodes {
		pt.Nodes[i] = &peerTrace{}
	}
	return pt
}

// OnHost attaches each node's notifiee (network.NetworkConfig.OnHost), or is nil when the trace
// is off.
func (pt *PeerTraces) OnHost() func(int, host.Host) {
	if pt == nil {
		return nil
	}
	return func(i int, h host.Host) {
		tr := pt.Nodes[i]
		tr.Start = time.Now()
		h.Network().Notify(&network.NotifyBundle{
			ConnectedF: func(_ network.Network, c network.Conn) {
				tr.Add(c.RemotePeer(), "connection opened", c.Stat().Direction.String()+" "+c.ID())
			},
			DisconnectedF: func(_ network.Network, c network.Conn) {
				tr.Add(c.RemotePeer(), "connection closed", c.Stat().Direction.String()+" "+c.ID())
			},
		})
		// A buffer well over a node's connections, so the emitter (Identify's goroutine) doesn't
		// wait on this reader.
		sub, err := h.EventBus().Subscribe([]any{new(event.EvtPeerIdentificationCompleted), new(event.EvtPeerIdentificationFailed)},
			eventbus.BufSize(4096))
		if err != nil {
			tr.Add("", "trace error", "identify subscription: "+err.Error())
			return
		}
		tr.idSub = sub
		go func() {
			for e := range sub.Out() {
				switch ev := e.(type) {
				case event.EvtPeerIdentificationCompleted:
					tr.Add(ev.Peer, "identify completed", "")
				case event.EvtPeerIdentificationFailed:
					reason := "no reason"
					if ev.Reason != nil {
						reason = ev.Reason.Error()
					}
					tr.Add(ev.Peer, "identify failed", reason)
				}
			}
		}()
	}
}

// Close ends the Identify readers of the nodes this bubble owns; it must run in that bubble
// before it ends (a deferred call after the network is built). Nil-safe.
func (pt *PeerTraces) Close(owns func(int) bool) {
	if pt == nil {
		return
	}
	for i, tr := range pt.Nodes {
		if owns(i) && tr.idSub != nil {
			_ = tr.idSub.Close()
		}
	}
}

// Opts is node i's pubsub options for the trace: its logger and its tracer. None when it is off.
func (pt *PeerTraces) Opts(i int) []pubsub.Option {
	if pt == nil {
		return nil
	}
	tr := pt.Nodes[i]
	return []pubsub.Option{pubsub.WithLogger(slog.New(&PeerLogHandler{Tr: tr})), pubsub.WithRawTracer(&PeerStreamTracer{Tr: tr})}
}

// Summary counts each kind of event over every node. It also counts the (node, peer) pairs with
// more than one connection opened, and the pairs connected now whose last outbound-stream event
// is not an opening.
func (pt *PeerTraces) Summary(hosts []host.Host) string {
	idx := make(map[peer.ID]int, len(hosts))
	for j, h := range hosts {
		idx[h.ID()] = j
	}
	kinds := map[string]int{}
	sample := map[string]string{}
	multi, noWriter := 0, 0
	var multiPairs, noWriterPairs []string
	for i, tr := range pt.Nodes {
		opened := map[peer.ID]int{}
		writer := map[peer.ID]bool{}
		tr.mu.Lock()
		for _, e := range tr.ev {
			kinds[e.what]++
			if _, ok := sample[e.what]; !ok && e.detail != "" && !strings.HasPrefix(e.what, "connection") && !strings.HasPrefix(e.what, "outbound stream") {
				sample[e.what] = e.detail
			}
			switch e.what {
			case "connection opened":
				opened[e.peer]++
			case "outbound stream opened":
				writer[e.peer] = true
			case "outbound stream closed":
				writer[e.peer] = false
			}
		}
		tr.mu.Unlock()
		for p, c := range opened {
			if c > 1 {
				multi++
				if len(multiPairs) < 6 {
					multiPairs = append(multiPairs, fmt.Sprintf("%d-%d (%d)", i, PeerIndex(idx, p), c))
				}
			}
		}
		for _, p := range hosts[i].Network().Peers() {
			if !writer[p] {
				noWriter++
				if len(noWriterPairs) < 6 {
					noWriterPairs = append(noWriterPairs, fmt.Sprintf("%d-%d", i, PeerIndex(idx, p)))
				}
			}
		}
	}
	names := make([]string, 0, len(kinds))
	for k := range kinds {
		names = append(names, k)
	}
	sort.Strings(names)
	counts := make([]string, 0, len(names))
	for _, k := range names {
		s := fmt.Sprintf("%s %d", k, kinds[k])
		if d, ok := sample[k]; ok {
			s += fmt.Sprintf(" (the first: %s)", d)
		}
		counts = append(counts, s)
	}
	sort.Strings(multiPairs)
	sort.Strings(noWriterPairs)
	return fmt.Sprintf("events over every node: %s; (node, peer) pairs with more than one connection opened %d [%s]; (node, peer) pairs connected now with no outbound stream open %d [%s]",
		strings.Join(counts, ", "), multi, strings.Join(multiPairs, " "), noWriter, strings.Join(noWriterPairs, " "))
}

// Edge is the events of nodes i and j about each other.
func (pt *PeerTraces) Edge(i, j int, hosts []host.Host) string {
	return fmt.Sprintf("node %d about node %d: %s; node %d about node %d: %s",
		i, j, pt.Nodes[i].About(hosts[j].ID()), j, i, pt.Nodes[j].About(hosts[i].ID()))
}

func PeerIndex(idx map[peer.ID]int, p peer.ID) int {
	if j, ok := idx[p]; ok {
		return j
	}
	return -1
}

// PeerLogHandler keeps pubsub's log lines about a peer's lifecycle (peerTraceKept) in the node's
// trace and drops the rest.
type PeerLogHandler struct {
	Tr  *peerTrace
	off bool // the rpc logger's: every line dropped before a record is made
}

func (h *PeerLogHandler) Enabled(context.Context, slog.Level) bool { return !h.off }

func (h *PeerLogHandler) Handle(_ context.Context, r slog.Record) error {
	kept := false
	for _, k := range peerTraceKept {
		if strings.HasPrefix(r.Message, k) {
			kept = true
			break
		}
	}
	if !kept {
		return nil
	}
	var p peer.ID
	var detail string
	r.Attrs(func(a slog.Attr) bool {
		switch a.Key {
		case "peer":
			if v, ok := a.Value.Any().(peer.ID); ok {
				p = v
			} else if d, err := peer.Decode(a.Value.Resolve().String()); err == nil {
				p = d
			}
		case "err":
			detail = a.Value.String()
		}
		return true
	})
	h.Tr.Add(p, r.Message, detail)
	return nil
}

func (h *PeerLogHandler) WithAttrs(as []slog.Attr) slog.Handler {
	for _, a := range as {
		if a.Key == "system" && a.Value.String() == "pubsub/rpc" {
			return &PeerLogHandler{Tr: h.Tr, off: true}
		}
	}
	return h
}

func (h *PeerLogHandler) WithGroup(string) slog.Handler { return h }

// PeerStreamTracer logs the router's outbound streams to each peer.
type PeerStreamTracer struct {
	trace.Noop // the RawTracer events it doesn't read
	Tr         *peerTrace
}

func (s *PeerStreamTracer) OnNewOutboundStream(p peer.ID, proto protocol.ID) {
	s.Tr.Add(p, "outbound stream opened", string(proto))
}

func (s *PeerStreamTracer) OnClosedOutboundStream(p peer.ID) {
	s.Tr.Add(p, "outbound stream closed", "")
}
