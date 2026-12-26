// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

// The pairing digests: a log line for reading two cells' results as a pair. It hashes five things: the graph of peers;
// each node's tier; the workload's draws (each message's kind, topic, publisher and release, each kind's sizes and
// members); the workload's schedule (each kind's release, cutoff, publishers' rule and slots= mask, so that a recovery
// cell and a steady one differ); and the network (the slot's length, the number of slots, each link block's node count
// and rates, every pair's latency under the geography or the static one, and SEGMENT_TIER_DELAY's spec). It leaves out how a message is cut, which differs between the arms by design.
// Two cells of one seed, network and workload print equal digests in every arm. Equal digests do not cover the arms'
// settings. The line hashes as the small-messages harness's does (Prysm 84a916899e, smallpair_test.go), so a Wavetank
// cell and a harness cell can be checked for the same draws too.

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"maps"
	"slices"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
)

// smallPairDigests hashes the graph's edges (sorted by A, then B), each node's class in node order, the workload's
// draws (each message's kind, topic, publisher and release, then each kind's name, topics, count, bytes and members),
// its schedule (each kind's name, release, cutoff, publishers' rule and sorted slots= mask) and net (smallPairNet).
// Each digest is the first 16 hex digits of a SHA-256.
func smallPairDigests(edges []network.Edge, w *smallWorkload, net []int64) (graph, tiers, draws, schedule, netw string) {
	sum := func(h hash.Hash) string { return fmt.Sprintf("%x", h.Sum(nil))[:16] }
	put := func(h hash.Hash, xs ...int64) {
		var b [8]byte
		for _, x := range xs {
			binary.BigEndian.PutUint64(b[:], uint64(x)) // a bit pattern for the hash
			h.Write(b[:])
		}
	}
	es := slices.Clone(edges)
	slices.SortFunc(es, func(a, b network.Edge) int {
		if a.A != b.A {
			return a.A - b.A
		}
		return a.B - b.B
	})
	g := sha256.New()
	for _, e := range es {
		put(g, int64(e.A), int64(e.B))
	}
	c := sha256.New()
	for _, name := range w.class {
		c.Write([]byte(name))
		c.Write([]byte{0})
	}
	d, sc := sha256.New(), sha256.New()
	for k := range w.pub {
		put(d, int64(w.kind[k]), int64(w.subnet[k]), int64(w.pub[k]), int64(w.offset[k]))
	}
	for _, kd := range w.kinds {
		d.Write([]byte(kd.spec.name))
		put(d, int64(kd.spec.topics), int64(kd.spec.count), int64(kd.spec.bytes))
		// Only a kind with slotbytes= adds its slots' sizes, so that every other cell keeps its digests.
		for _, sl := range slices.Sorted(maps.Keys(kd.spec.slotBytes)) {
			put(d, int64(sl), int64(kd.spec.slotBytes[sl]))
		}
		sc.Write([]byte(kd.spec.name))
		sc.Write([]byte{0})
		put(sc, int64(kd.spec.at), int64(kd.spec.cutoff))
		sc.Write([]byte(kd.spec.pubs))
		sc.Write([]byte{0})
		if kd.spec.after { // as slotbytes= above: a cell without it keeps its digest
			sc.Write([]byte("after=block"))
		}
		slots := slices.Sorted(maps.Keys(kd.spec.slots))
		put(sc, int64(len(slots)))
		for _, sl := range slots {
			put(sc, int64(sl))
		}
		for _, row := range kd.member {
			for _, in := range row {
				if in {
					d.Write([]byte{1})
				} else {
					d.Write([]byte{0})
				}
			}
		}
	}
	sc.Write([]byte(w.voteRules)) // SMSG_VOTE_RULES: when the votes leave; nothing without it
	nw := sha256.New()
	put(nw, net...)
	return sum(g), sum(c), sum(d), sum(sc), sum(nw)
}

// smallPairNet is the network's part of the digests: the slot's length and the number of slots, each link block's node
// count and uplink and downlink rates in bits a second (cell.MeshLinks's blocks, in order), and the latency every pair
// of nodes gets: with SEGMENT_LATENCY_MODEL=geo, 1 and then the synthetic geography's one-way delay of every ordered
// pair (network.GeoLatencyPair at the graph's seed, as the network applies it), otherwise 0 and the static latency;
// then SEGMENT_TIER_DELAY's spec, one byte a value, which adds each tier's egress delay on top. The harness's
// smallPairNet (Prysm 84a916899e) builds the same list.
func smallPairNet(t cell.TB, cfg smallConfig, n int, latency time.Duration, links []simlibp2p.NodeLinkSettingsAndCount) []int64 {
	t.Helper()
	out := []int64{int64(cfg.slot), int64(cfg.slots)}
	for _, l := range links {
		out = append(out, int64(l.Count), int64(l.LinkSettings.Uplink.BitsPerSecond), int64(l.LinkSettings.Downlink.BitsPerSecond))
	}
	switch scenario.Getenv("SEGMENT_LATENCY_MODEL") {
	case "geo":
		_, _, pair := network.GeoLatencyPair(t, cell.MeshGraphSeed(t), n)
		out = append(out, 1)
		for i := range n {
			for j := range n {
				if i != j {
					out = append(out, int64(pair(i, j)))
				}
			}
		}
	default:
		out = append(out, 0, int64(latency))
	}
	for _, b := range []byte(scenario.Getenv("SEGMENT_TIER_DELAY")) {
		out = append(out, int64(b))
	}
	return out
}

// smallPairLine is the digests' log line, over the cell's graph (cell.MeshGraph, the one its network dials). Its text
// is the harness's, word for word, so that one grep reads the line in both; "one seed and workload" there means one
// network too (the file's comment).
func smallPairLine(t cell.TB, w *smallWorkload, n int, net []int64) string {
	t.Helper()
	g, c, d, sc, nw := smallPairDigests(cell.MeshGraph(t, n), w, net)
	return fmt.Sprintf("pairing digests (equal across the arms of one seed and workload): graph %s, tiers %s, draws %s, "+
		"schedule %s, network %s", g, c, d, sc, nw)
}
