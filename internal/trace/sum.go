// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package trace

// Totals is the recording tracers' counts summed over the nodes, and the publisher's own (Sum).
type Totals struct {
	Drops, Dups, RxBytes, TxBytes                    int // drops count dropped RPCs and undeliverable messages
	IDontWantSent, IDontWantRecv, CtrlRx, MeshSlots  int
	PartialRx, PartialTx, PartialRPCs, PartialTxRPCs int // partial-message payload bytes, and the RPCs received and sent
	PartialMetaRx, PartialMetaTx                     int // partial-message metadata (bitmap) bytes
	PubControl                                       ControlCounts
	PublisherTx, PartialPublisherTx                  int
}

// Sum sums every node's recording tracer, and reads the publisher pub's control, sent bytes and sent
// partial-message bytes.
func Sum(tracers []*RecordingTracer, pub int) Totals {
	var s Totals
	for _, tr := range tracers {
		d, u := tr.Losses()
		s.Drops += d + u
		dup, _, rx, tx := tr.Counts()
		s.Dups += dup
		s.RxBytes += rx
		s.TxBytes += tx
		c := tr.ControlSeen()
		s.IDontWantSent += c.IdontwantSent
		s.IDontWantRecv += c.IdontwantRecv
		s.CtrlRx += c.BytesRecv
		s.MeshSlots += tr.MeshSlots()
		prx, ptx, prpcs, ptxrpcs := tr.PartialCounts()
		s.PartialRx += prx
		s.PartialTx += ptx
		s.PartialRPCs += prpcs
		s.PartialTxRPCs += ptxrpcs
		mrx, mtx, _, _ := tr.PartialMetaCounts()
		s.PartialMetaRx += mrx
		s.PartialMetaTx += mtx
	}
	s.PubControl = tracers[pub].ControlSeen()
	_, _, _, s.PublisherTx = tracers[pub].Counts()
	_, s.PartialPublisherTx, _, _ = tracers[pub].PartialCounts()
	return s
}
