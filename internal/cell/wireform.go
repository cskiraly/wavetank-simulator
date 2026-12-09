// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

// The wire form of a cell: the part of an arm's identity its name can hide. A policy name such as
// "A-tuned" says which rules run; how many messages there are, how many complete a node, the unit
// they were cut at and the width of their ids are what the bytes and the control plane follow, and
// two cells that differ in any of them are not a pair. Every variant reports its wire form on the
// in-process driver's log and in the Shadow node's record, and the comparison pairs on it.

import (
	"github.com/cskiraly/wavetank-simulator/internal/report"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// WireForm is one arm's wire form, which its cell prints as one line (String).
type WireForm struct {
	Msgs    int // messages on the wire (K, or K+parity for a coded group)
	Need    int // distinct messages that complete a node
	Unit    int // the segment size the payload was cut at; 0 for the whole message
	Total   int // encoded bytes on the wire, all messages
	IDBytes int // the message id width the nodes compute; 0 where ids do not apply
}

// String is the wire-form line (report.WireFormLine).
func (w WireForm) String() string {
	return report.WireFormLine(report.WireForm{Msgs: w.Msgs, Need: w.Need, Unit: w.Unit, Total: w.Total, IDBytes: w.IDBytes})
}

// IDWidth is the byte length of the message id the cell's nodes compute for one of the arm's
// messages: Prysm's 20-byte id, or the structured id when SEGMENT_STRUCTURED_IDS is on, through
// the same function the nodes install.
func IDWidth(data []byte) int {
	topic := workload.Topic()
	return len(MsgIDFn()(&pubsubpb.Message{Data: data, Topic: &topic}))
}

// StrictCells reports whether SEGMENT_STRICT is set: a measurement run, where a wire-affecting
// knob left to a code default is a mistake rather than a convenience, so segmentSizeBytes fails
// instead of defaulting. Tests and exploratory runs leave it unset.
func StrictCells() bool { return scenario.Getenv("SEGMENT_STRICT") != "" }
