// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

// A partition's share of the payload cell's variant and run, for a cell in K partitions (SMSG_PARTS): the
// small-messages study's smallParts (internal/study/smallmsg's parts.go) sets the partitions up and calls these two.

import (
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
)

// PartRun is MeshVariant.Setup's share for one partition of a cell (SMSG_PARTS): the run's topic
// joined and subscribed to on the partition's own nodes. Every partition's bubble shares the
// variant, and Setup writes it (the network, the latency model, the publisher's ID, the stem,
// routes and tracers' message), so a partition's run writes nothing to it: smallRefuse and
// smallParts refuse the knobs that read that state.
func (v *MeshVariant) PartRun(t TB, nw *network.Network) *MeshRun {
	topics, subs, cancelSubs := JoinAndSubscribeAll(t, nw, false)
	return &MeshRun{v: v, nw: nw, Topics: topics, Subs: subs, cancelSubs: cancelSubs, n: nw.Len()}
}

// SettlePart is MeshRun.Settle for a partition's run: the mesh checked over the whole network, at a
// meeting of every partition (awaitMeshOn), and nothing written to the shared variant (Settle sets
// its tracers).
func (r *MeshRun) SettlePart(t TB, tracers []*trace.RecordingTracer) string {
	return network.SummariseMesh(awaitMeshOn(t, r.nw, tracers, false))
}
