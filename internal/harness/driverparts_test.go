// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package harness

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
)

// synctestBubble is the bubble the driver runs a cell's network in, made from the test's *testing.T: Test runs f in a
// synctest bubble and hands it the bubble's own *testing.T, and Wait is synctest.Wait.
func synctestBubble(t *testing.T) cell.Bubble {
	return cell.Bubble{
		Test: func(f func(t cell.TB)) { synctest.Test(t, func(t *testing.T) { f(t) }) },
		Wait: synctest.Wait,
	}
}

// testT is the *testing.T behind tb. The driver hands the harness's parts and the payload cell's variant's methods
// the TB it was given: TestQ6RealisticMesh's *testing.T, or the bubble's (synctestBubble). They still call harness
// code that takes a *testing.T, so each takes it back here. It panics on any other TB.
func testT(tb cell.TB) *testing.T { return tb.(*testing.T) }

// harnessParams is p with the harness's parts the driver calls through its parameters: the instruments' registry and
// its readings, the late-repair log, the network with its links and graph, the transport's initial window and
// warm-up, the cross-check's dump and the heap profile.
func harnessParams(p cell.DiffusionParams) cell.DiffusionParams {
	p.Instruments, p.HorizonReadsOf = instruments, horizonReadsOf
	p.TakeRepairWrites, p.TakeRepairPops = takeRepairWrites, takeRepairPops
	p.NewSimNetwork = func(t cell.TB, links []simlibp2p.NodeLinkSettingsAndCount, edges []edge, latency simlibp2p.LatencyFunc, perNodeOpts func(i int) []pubsub.Option) (*simNetwork, func()) {
		return newSimNetwork(testT(t), networkConfig{links: links, edges: edges, latency: latency, perNodeOpts: perNodeOpts})
	}
	p.MeshLinks = func(t cell.TB, n, defaultRate int) []simlibp2p.NodeLinkSettingsAndCount {
		return meshLinks(testT(t), n, defaultRate)
	}
	p.MeshGraph = func(t cell.TB, n int) []edge { return meshGraph(testT(t), n) }
	p.ApplyInitialCWND = func(t cell.TB) { applyInitialCWND(testT(t)) }
	p.TransportWarmUp = func(t cell.TB, ctx context.Context, nw *simNetwork) (string, bool) {
		return transportWarmUp(testT(t), ctx, nw)
	}
	p.XcDumpOpen = func(t cell.TB) cell.XcDumper { return xcDumpOpen(testT(t)) }
	p.XcDumpOnly = func(t cell.TB) bool { return xcDumpOnly(testT(t)) }
	p.PushDegreeOf = pushDegreeOf
	p.HeapProfile = func(t cell.TB, msg int) { heapProfile(testT(t), msg) }
	return p
}
