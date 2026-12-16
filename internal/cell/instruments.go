// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

// The instruments' registry and the readings the cell calls.

import (
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/report"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
)

// Instruments is the cell's registry (measurement only): every node's instruments fold their per-(peer, heartbeat)
// control-RPC counts into its announce rate at each heartbeat, the driver resets the rate at publish so it describes
// the measured diffusion, and it is read after the run, with no round-trip into any router, so it cannot perturb what
// it measures. One registry serves the process, which runs one cell (a partitioned cell's partitions share it).
var Instruments = &trace.Registry{}

// InstrumentsOpts installs node i's instruments (trace.Registry.Options), which name messages by the cell's
// message id.
func InstrumentsOpts(i int) []pubsub.Option { return Instruments.Options(i, MsgIDFn()) }

// InstrumentsFor is the node's instruments. Every network the cells build installs them (InstrumentedSubstrateOpts), so
// a router without them is a bug of the cell's.
func InstrumentsFor(ps *pubsub.PubSub) *trace.Instruments {
	in, ok := Instruments.For(ps)
	if !ok {
		panic("cell: a router without the instruments (InstrumentedSubstrateOpts installs them on every node)")
	}
	return in
}

// UploadStatsOf is the node's written bytes by class since the last reset of its instruments' upload count
// (trace.Instruments.ResetUpload).
func UploadStatsOf(ps *pubsub.PubSub) trace.UploadStat { return InstrumentsFor(ps).Upload() }

// HorizonReadsOf is nw's readings (HorizonReads): every router's instruments (InstrumentsFor, which panics on a
// router without them), every host's id, and nw.Sim as it is. A nil nw gives the zero value, whose Ins is nil.
func HorizonReadsOf(nw *network.Network) HorizonReads {
	if nw == nil {
		return HorizonReads{}
	}
	r := HorizonReads{Ins: make([]*trace.Instruments, len(nw.Pubsubs)), IDs: make([]peer.ID, len(nw.Hosts)), Links: nw.Sim}
	for i, ps := range nw.Pubsubs {
		r.Ins[i] = InstrumentsFor(ps)
	}
	for i, h := range nw.Hosts {
		r.IDs[i] = h.ID()
	}
	return r
}

// AnnounceLine renders the histogram for a cell's report (report.AnnounceLine).
func AnnounceLine(s *trace.AnnounceRate) string {
	dist := func(ihaveOnly bool, maxC int64) report.AnnounceDist {
		return report.AnnounceDist{P50: s.Quantile(0.5, ihaveOnly), P90: s.Quantile(0.9, ihaveOnly),
			P99: s.Quantile(0.99, ihaveOnly), Max: maxC, Over10: s.Over(10, ihaveOnly)}
	}
	pairs, rpcs, ihaves, maxAll, maxIHave := s.Counts()
	return report.AnnounceLine(report.Announce{Pairs: pairs, RPCs: rpcs, IHaves: ihaves,
		All: dist(false, maxAll), IHave: dist(true, maxIHave)})
}
