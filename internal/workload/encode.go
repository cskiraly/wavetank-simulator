// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package workload

import (
	"bytes"
	"encoding/binary"

	"github.com/cskiraly/wavetank-simulator/internal/clp2pinterface"
	"github.com/cskiraly/wavetank-simulator/internal/consensus"
	"github.com/cskiraly/wavetank-simulator/internal/segments"
)

// RawBlob is an opaque SSZ byte-list with no length cap, wire-identical to a one-variable-field
// container: a 4-byte offset then the bytes.
//
// Only the whole-message baseline uses it, and only so the payload-size sweep can run above 2 MiB.
// ExecutionPayloadSegment caps `segment` at segments.MaxSegmentMessageSize, which is dominated by
// MaxSegmentSize = 2 MiB, so a 2 MiB payload fits only by the per-message overhead. Raising that
// bound again would relax a deserialization limit on the production segments/p2p/encoder paths for
// the sake of a measurement. Nothing in the mesh driver decodes these bytes; only their length and
// snappy framing matter. consensus.MaxPayloadSize still applies, which is the real ceiling.
type RawBlob []byte

func (b RawBlob) SizeSSZ() int { return 4 + len(b) }

func (b RawBlob) MarshalSSZ() ([]byte, error) {
	return b.MarshalSSZTo(make([]byte, 0, b.SizeSSZ()))
}

func (b RawBlob) MarshalSSZTo(dst []byte) ([]byte, error) {
	var off [4]byte
	binary.LittleEndian.PutUint32(off[:], 4)
	return append(append(dst, off[:]...), b...), nil
}

// EncodeWhole is the payload as one gossip message's bytes: a RawBlob through the gossip encoder.
func EncodeWhole(payload []byte) ([]byte, error) {
	var buf bytes.Buffer
	if _, err := clp2pinterface.EncodeGossip(&buf, RawBlob(payload)); err != nil {
		return nil, err
	}
	return bytes.Clone(buf.Bytes()), nil
}

// EncodeSegments is the payload's K authenticated segments as gossip messages' bytes, exactly as the publisher would
// encode them, each with its structured prefix if prefix is set (PutPrefixes).
func EncodeSegments(payload []byte, segmentSize int, slot consensus.Slot, prefix bool) ([][]byte, error) {
	segs, err := Segments(payload, segmentSize)
	if err != nil {
		return nil, err
	}
	if prefix {
		group, err := GroupID(payload, segmentSize)
		if err != nil {
			return nil, err
		}
		PutPrefixes(segs, slot, group)
	}
	return encodeGossipAll(segs)
}

// encodeGossipAll is each segment's bytes through the gossip encoder.
func encodeGossipAll(segs []*consensus.ExecutionPayloadSegment) ([][]byte, error) {
	out := make([][]byte, 0, len(segs))
	for _, s := range segs {
		var buf bytes.Buffer
		if _, err := clp2pinterface.EncodeGossip(&buf, s); err != nil {
			return nil, err
		}
		out = append(out, bytes.Clone(buf.Bytes()))
	}
	return out, nil
}

// EncodeCoded is the payload's Reed-Solomon coded segments under code (a descriptor version, cell.RSCodeFromEnv's): K
// systematic plus parity segments as gossip messages' bytes, any K completing a node, each with its structured
// prefix if prefix is set. A coded segment carries no signature, so it takes no key. It returns the messages and K.
func EncodeCoded(payload []byte, segmentSize, parity int, slot consensus.Slot, prefix bool, code uint8) ([][]byte, int, error) {
	h, err := segments.HasherByID(segments.HashSHA256)
	if err != nil {
		return nil, 0, err
	}
	msgs, err := segments.BuildCodedSegmentMessagesVersion(code, payload, segmentSize, parity, h)
	if err != nil {
		return nil, 0, err
	}
	k := int(msgs[0].Descriptor.Required()) // lint:ignore uintcast -- bounded by MaxSegments via Validate.
	wire := make([]*consensus.ExecutionPayloadSegment, len(msgs))
	for i, m := range msgs {
		raw, err := m.Marshal()
		if err != nil {
			return nil, 0, err
		}
		wire[i] = &consensus.ExecutionPayloadSegment{Segment: raw}
	}
	if prefix {
		PutPrefixes(wire, slot, msgs[0].Descriptor.GroupID(h))
	}
	out, err := encodeGossipAll(wire)
	if err != nil {
		return nil, 0, err
	}
	return out, k, nil
}

// Segments is the payload's K authenticated segments as wire protos, exactly as the publisher builds them.
func Segments(payload []byte, segmentSize int) ([]*consensus.ExecutionPayloadSegment, error) {
	h, err := segments.HasherByID(segments.HashSHA256)
	if err != nil {
		return nil, err
	}
	msgs, err := segments.BuildSegmentMessages(payload, segmentSize, h)
	if err != nil {
		return nil, err
	}

	out := make([]*consensus.ExecutionPayloadSegment, len(msgs))
	for i, m := range msgs {
		enc, err := m.Marshal()
		if err != nil {
			return nil, err
		}
		out[i] = &consensus.ExecutionPayloadSegment{Segment: enc}
	}
	return out, nil
}

// GroupID is a payload's group id under SHA-256 commitments, as its descriptor names it.
func GroupID(payload []byte, segmentSize int) ([]byte, error) {
	h, err := segments.HasherByID(segments.HashSHA256)
	if err != nil {
		return nil, err
	}
	d, _, err := segments.Commit(payload, segmentSize, h)
	if err != nil {
		return nil, err
	}
	return d.GroupID(h), nil
}

// RSCodeMaxChunks is the bound on a coded group's chunk count under a code.
func RSCodeMaxChunks(code uint8) int {
	if code == segments.VersionCodedLeopard {
		return segments.MaxLeopardSegments
	}
	return segments.MaxCodedSegments
}
