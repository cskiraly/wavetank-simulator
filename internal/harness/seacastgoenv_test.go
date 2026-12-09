// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package harness

import (
	"encoding/binary"
	"errors"
	"fmt"
	"testing"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/wire"
	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/arm/seacastgo"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/clp2pinterface"
	"github.com/cskiraly/wavetank-simulator/internal/consensus"
	"github.com/cskiraly/wavetank-simulator/internal/segments"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
)

// The seacast-go arm's types (internal/arm/seacastgo) under the names the harness's files use.
type (
	seacastGoPath     = seacastgo.Path
	seacastGoEnv      = seacastgo.Env
	seacastGoChunkKey = seacastgo.ChunkKey
)

// seacastGoEnvOf is the seacast-go arm's env in the cells: gossipsub.MeshParams, cell.MeshGraphSeed, workload.Topic,
// the node's instruments in instruments.Rate(), the late-repair log (repairlate_test.go) and seacastGoChunk.
func seacastGoEnvOf(t *testing.T) seacastGoEnv {
	return seacastGoEnv{
		Params:      gossipsub.MeshParams,
		Seed:        func() uint64 { return cell.MeshGraphSeed(t) },
		Topic:       workload.Topic,
		Instruments: func(i int) *nodeInstruments { return instruments.Rate().Node(i) },
		RepairLate:  cell.RepairLateOn,
		RepairWrite: noteRepairWrite,
		RepairPop:   func(fate seacast.PopFate, n int, waited time.Duration) { noteRepairPop(armPopFate(fate), n, waited) },
		Chunk:       seacastGoChunk,
	}
}

// seacastGoHeader is the harness's descriptor as production's SegmentDescriptor in SSZ, wire.DescriptorLen bytes:
// the version, the hash, the content encoding (which the harness's canonical form leaves out), the count, the
// segment size, the total length and the root.
func seacastGoHeader(d *segments.Descriptor, encoding byte) ([]byte, error) {
	if len(d.Root) != 32 {
		return nil, fmt.Errorf("a descriptor root of %d bytes, want 32", len(d.Root))
	}
	h := make([]byte, 0, wire.DescriptorLen)
	h = append(h, d.Version, byte(d.HashID), encoding)
	h = binary.LittleEndian.AppendUint32(h, d.Count)
	h = binary.LittleEndian.AppendUint32(h, d.SegmentSize)
	h = binary.LittleEndian.AppendUint64(h, d.TotalLength)
	return append(h, d.Root...), nil
}

// seacastGoChunk is one of the arm's messages as seacast-go's payload chunk, as payload-repair's ChunkOfSegment makes
// it: the group the payload's with the structured prefix's group root for key, the slot (little-endian) and the
// block root for context, the descriptor for header, and the segment's proof, its steps in order, and data.
func seacastGoChunk(msg []byte, encoding byte) (seacast.Chunk, error) {
	seg := &consensus.ExecutionPayloadSegment{}
	if err := clp2pinterface.DecodeGossip(msg, seg); err != nil {
		return seacast.Chunk{}, err
	}
	k, ok := workload.ParsePrefix(seg.Segment)
	if !ok {
		return seacast.Chunk{}, errors.New("no structured prefix: the chunk's group, slot and block root come from it (SEGMENT_STRUCTURED_IDS)")
	}
	sm, _, err := segments.UnmarshalSegmentMessage(seg.Segment[workload.PrefixLen:])
	if err != nil {
		return seacast.Chunk{}, err
	}
	if sm.Index != k.Index {
		return seacast.Chunk{}, fmt.Errorf("the prefix names index %d, the segment %d", k.Index, sm.Index)
	}
	header, err := seacastGoHeader(sm.Descriptor, encoding)
	if err != nil {
		return seacast.Chunk{}, err
	}
	var proof []byte
	for _, step := range sm.Proof {
		proof = append(proof, step...)
	}
	return seacast.Chunk{
		Group:   seacast.NewGroupID(seacast.TypePayload, k.Group, 0),
		Index:   sm.Index,
		Context: append(binary.LittleEndian.AppendUint64(nil, k.Slot), k.BlockRoot[:]...),
		Header:  header,
		Proof:   proof,
		Data:    sm.Data,
	}, nil
}
