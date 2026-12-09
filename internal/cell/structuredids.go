// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

import (
	"github.com/cskiraly/wavetank-simulator/internal/clp2pinterface"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// ForceStructuredIDs lets a test that cannot work without structured ids turn them on for itself.
// The two-publisher driver is the case: its gate reads a structural claim out of the message id, so
// running it with content-hash ids would measure a gate that silently passes everything. Set before
// arms are built and the network is constructed; the harness's tests that set it are sequential
// (synctest forbids parallel), and a process runs one cell, so a package-level switch is safe.
var ForceStructuredIDs bool

// StructuredIDs reports whether this cell runs structured ids.
func StructuredIDs() bool {
	return ForceStructuredIDs || scenario.Getenv("SEGMENT_STRUCTURED_IDS") != ""
}

// MsgIDFn is the message-id function every node in a cell installs: clp2pinterface.MessageID by default,
// the structured one when the cell enables it.
func MsgIDFn() func(*pubsubpb.Message) string {
	if StructuredIDs() {
		return workload.StructuredMsgID()
	}
	return clp2pinterface.MessageID
}

// StructuredIDOpts installs MsgIDFn over package network's one production options set, and is empty
// when the cell runs content-hash ids.
//
// It exists because the id function is the seam the whole authority layer hangs from: the gate and
// the admission queue read a structural claim out of the id, so a cell running the 20-byte id
// has a gate that passes everything and a queue that never sees a claim. Package network installs its own
// (correctly -- it is the generic harness and knows nothing about segment ids), and the promoted
// options are appended before per-node ones, so overriding here is the intended layering rather
// than a fight with it.
func StructuredIDOpts() []pubsub.Option {
	if !StructuredIDs() {
		return nil
	}
	return []pubsub.Option{pubsub.WithMessageIdFn(MsgIDFn())}
}
