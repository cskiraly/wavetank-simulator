// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package diag

// SEGMENT_TOPO_DUMP=<path>: the cell's connection graph, written once when the mesh has settled,
// for offline analysis of what a graph-aware adversary can intersect. gzip'd CSV, a header, then
// one row per connection end (each connection twice, once from either node):
//
//	node,peer,dir,owd_ms,rtt_ms,node_up_mbps,peer_up_mbps,node_region,peer_region
//
// dir is the libp2p connection's direction at node (out: node dialled it); owd_ms the latency
// model's one-way delay; rtt_ms the QUIC connection's min RTT at the dump; up the node's uplink in
// Mbps as cell's MeshLinks built it; region the geo model's (empty under uniform latency).

import (
	"bufio"
	"compress/gzip"
	"fmt"
	"os"
	"sort"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	p2pnet "github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
	"github.com/quic-go/quic-go"
)

// TopoDumpOut is the dump's path, empty when the instrument is off.
func TopoDumpOut() string { return scenario.Getenv("SEGMENT_TOPO_DUMP") }

// CellGeo is the cell's latency model as a stem policy and the dump read it: each node's region,
// nil when the model has none, and the modelled one-way delay of a pair.
type CellGeo struct {
	Region []int
	OneWay func(i, j int) time.Duration
}

// RegionName is node i's region, empty without regions.
func (g CellGeo) RegionName(i int) string {
	if g.Region == nil {
		return ""
	}
	return network.GeoRegionNames[g.Region[i]]
}

// connDir names a connection's direction at its local end.
func connDir(c p2pnet.Conn) string {
	switch c.Stat().Direction {
	case p2pnet.DirOutbound:
		return "out"
	case p2pnet.DirInbound:
		return "in"
	default:
		return "unknown"
	}
}

// connMinRTT is a connection's QUIC min RTT, 0 before a sample or off QUIC.
func connMinRTT(c p2pnet.Conn) time.Duration {
	var qc *quic.Conn
	if !c.As(&qc) || qc == nil {
		return 0
	}
	return qc.ConnectionStats().MinRTT
}

// WriteTopoDump writes the dump and returns its summary line.
func WriteTopoDump(path string, nw *network.Network, up []int, geo CellGeo) (string, error) {
	f, err := os.Create(path)
	if err != nil {
		return "", err
	}
	zw := gzip.NewWriter(f)
	w := bufio.NewWriterSize(zw, 1<<20)
	idx := make(map[peer.ID]int, len(nw.Hosts))
	for i, h := range nw.Hosts {
		idx[h.ID()] = i
	}
	mbps := func(i int) float64 {
		if i >= len(up) {
			return 0
		}
		return float64(up[i]) / float64(simlibp2p.OneMbps)
	}
	ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
	_, _ = fmt.Fprintln(w, "node,peer,dir,owd_ms,rtt_ms,node_up_mbps,peer_up_mbps,node_region,peer_region")
	rows := 0
	dirs := map[string]int{}
	// against counts the ends whose direction disagrees with the harness's dial order (lower index dials).
	against := 0
	for i, h := range nw.Hosts {
		type end struct {
			j int
			c p2pnet.Conn
		}
		var ends []end
		for _, c := range h.Network().Conns() {
			if j, ok := idx[c.RemotePeer()]; ok {
				ends = append(ends, end{j, c})
			}
		}
		sort.SliceStable(ends, func(a, b int) bool { return ends[a].j < ends[b].j })
		for _, e := range ends {
			d := connDir(e.c)
			dirs[d]++
			if (d == "out") != (i < e.j) {
				against++
			}
			_, _ = fmt.Fprintf(w, "%d,%d,%s,%.3f,%.3f,%g,%g,%s,%s\n", i, e.j, d, ms(geo.OneWay(i, e.j)), ms(connMinRTT(e.c)),
				mbps(i), mbps(e.j), geo.RegionName(i), geo.RegionName(e.j))
			rows++
		}
	}
	if err := w.Flush(); err != nil {
		return "", err
	}
	if err := zw.Close(); err != nil {
		return "", err
	}
	if err := f.Close(); err != nil {
		return "", err
	}
	return fmt.Sprintf("topology dump: %d connection ends (out %d, in %d, unknown %d; %d against the dial order, lower index dials) -> %s",
		rows, dirs["out"], dirs["in"], dirs["unknown"], against, path), nil
}
