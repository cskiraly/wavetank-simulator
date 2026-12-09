// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package harness

// The routers' instruments on every node: the cell's registry (trace.Registry), the options that install them, the
// readers by router, the horizon's readings of a network (cell.HorizonReads, built by horizonReadsOf), and the announce
// line.

import (
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/report"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
)

// The instruments' types keep the harness's names.
type (
	nodeInstruments = trace.Instruments
	ihaveRPCStats   = trace.AnnounceRate
	uploadStat      = trace.UploadStat
	outboundStat    = trace.OutboundStat
	requestLedger   = trace.RequestLedger
	requestRecord   = trace.RequestRecord
	requestAsk      = trace.RequestAsk
)

// instruments is the cell's registry (measurement only): every node's instruments fold their per-(peer, heartbeat)
// control-RPC counts into its announce rate at each heartbeat, the driver resets the rate at publish so it describes
// the measured diffusion, and it is read after the run, with no round-trip into any router, so it cannot perturb what
// it measures. One registry serves the process, which runs one cell (a partitioned cell's partitions share it).
var instruments = &trace.Registry{}

// instrumentsOpts installs node i's instruments (trace.Registry.Options), which name messages by the cell's
// message id.
func instrumentsOpts(i int) []pubsub.Option { return instruments.Options(i, cell.MsgIDFn()) }

// instrumentsFor is the node's instruments. Every network the harness builds installs them (substrateOpts), so a
// router without them is a harness bug.
func instrumentsFor(ps *pubsub.PubSub) *nodeInstruments {
	in, ok := instruments.For(ps)
	if !ok {
		panic("harness: a router without the instruments (substrateOpts installs them on every node)")
	}
	return in
}

// requestObservation turns node's request ledger on, as cell.RunDiffusion and the Shadow node do; it goes after
// instrumentsOpts. The ledger stays off elsewhere, so that the cells that never read it never hold it.
func requestObservation() pubsub.Option { return instruments.ObserveRequests() }

// requestLedgerOf snapshots the node's ledger; nil when request observation is off.
func requestLedgerOf(ps *pubsub.PubSub) *requestLedger { return instrumentsFor(ps).Requests() }

// outboundStatsOf snapshots every peer's queue of the node.
func outboundStatsOf(ps *pubsub.PubSub) map[peer.ID]outboundStat {
	return instrumentsFor(ps).Outbound()
}

// wholeBytesOf is the bytes of the RPCs the node read whole since its start, each with its length prefix.
func wholeBytesOf(ps *pubsub.PubSub) int64 { return instrumentsFor(ps).WholeBytes() }

// uploadStatsOf is the node's written bytes by class since the last resetUploadStats.
func uploadStatsOf(ps *pubsub.PubSub) uploadStat { return instrumentsFor(ps).Upload() }

// uploadPushFramesTo is the pushed frames written to each peer since the last resetUploadStats.
func uploadPushFramesTo(ps *pubsub.PubSub) map[peer.ID]int64 {
	return instrumentsFor(ps).PushFramesTo()
}

// uploadPushPerFrame is, per frame id, how many writes pushed it unasked since the last resetUploadStats.
func uploadPushPerFrame(ps *pubsub.PubSub) map[string]int32 { return instrumentsFor(ps).PushPerFrame() }

// uploadTimes is when the node's writes carrying IHAVE ids, pushed frames and answers left, since the last
// resetUploadStats (each list capped).
func uploadTimes(ps *pubsub.PubSub) (ihave, push, answer []time.Time) {
	return instrumentsFor(ps).UploadTimes()
}

// asksReceived is the ask ids the node received since the last resetUploadStats, all and from its mesh peers.
func asksReceived(ps *pubsub.PubSub) (all, fromMesh int64) { return instrumentsFor(ps).AsksReceived() }

// resetUploadStats starts the upload count afresh (per message of a multi-message cell).
func resetUploadStats(ps *pubsub.PubSub) { instrumentsFor(ps).ResetUpload() }

// horizonReadsOf is nw's readings (cell.HorizonReads): every router's instruments (instrumentsFor, which panics on a
// router without them), every host's id, and nw.Sim as it is. A nil nw gives the zero value, whose Ins is nil.
func horizonReadsOf(nw *simNetwork) cell.HorizonReads {
	if nw == nil {
		return cell.HorizonReads{}
	}
	r := cell.HorizonReads{Ins: make([]*trace.Instruments, len(nw.Pubsubs)), IDs: make([]peer.ID, len(nw.Hosts)), Links: nw.Sim}
	for i, ps := range nw.Pubsubs {
		r.Ins[i] = instrumentsFor(ps)
	}
	for i, h := range nw.Hosts {
		r.IDs[i] = h.ID()
	}
	return r
}

// announceLine renders the histogram for a cell's report (report.AnnounceLine).
func announceLine(s *ihaveRPCStats) string {
	dist := func(ihaveOnly bool, maxC int64) report.AnnounceDist {
		return report.AnnounceDist{P50: s.Quantile(0.5, ihaveOnly), P90: s.Quantile(0.9, ihaveOnly),
			P99: s.Quantile(0.99, ihaveOnly), Max: maxC, Over10: s.Over(10, ihaveOnly)}
	}
	pairs, rpcs, ihaves, maxAll, maxIHave := s.Counts()
	return report.AnnounceLine(report.Announce{Pairs: pairs, RPCs: rpcs, IHaves: ihaves,
		All: dist(false, maxAll), IHave: dist(true, maxIHave)})
}
