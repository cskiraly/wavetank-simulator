// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package consensus

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/cskiraly/wavetank-simulator/internal/ssz"
)

// The containers that Wavetank's scenarios send as gossip messages. Each field is the
// specification's field name in CamelCase, and each container serializes by SSZ's rules
// (internal/ssz). Fixed-size byte vectors are byte slices that must have their exact size when a
// container is serialized; decoding gives each its own copy of the bytes.

// ErrMissing is returned when a container's field that holds another container is nil.
var ErrMissing = errors.New("consensus: a container field is nil")

// BeaconBlockHeader is specs/phase0/beacon-chain.md's BeaconBlockHeader.
type BeaconBlockHeader struct {
	Slot          Slot
	ProposerIndex ValidatorIndex
	ParentRoot    []byte // Root
	StateRoot     []byte // Root
	BodyRoot      []byte // Root
}

// beaconBlockHeaderSize is its serialized size: two uint64s and three roots.
const beaconBlockHeaderSize = 8 + 8 + 3*BytesPerRoot

// SizeSSZ returns the size of h's serialization.
func (h *BeaconBlockHeader) SizeSSZ() int { return beaconBlockHeaderSize }

// MarshalSSZ returns h's serialization.
func (h *BeaconBlockHeader) MarshalSSZ() ([]byte, error) {
	return h.appendSSZ(make([]byte, 0, beaconBlockHeaderSize))
}

func (h *BeaconBlockHeader) appendSSZ(b []byte) ([]byte, error) {
	b = ssz.AppendUint64(b, uint64(h.Slot))
	b = ssz.AppendUint64(b, uint64(h.ProposerIndex))
	var err error
	for _, r := range [][]byte{h.ParentRoot, h.StateRoot, h.BodyRoot} {
		if b, err = ssz.AppendVector(b, r, BytesPerRoot); err != nil {
			return nil, fmt.Errorf("beacon block header: %w", err)
		}
	}
	return b, nil
}

// UnmarshalSSZ sets h from its serialization.
func (h *BeaconBlockHeader) UnmarshalSSZ(b []byte) error {
	if len(b) != beaconBlockHeaderSize {
		return fmt.Errorf("beacon block header: %w: %d bytes, want %d", ssz.ErrSize, len(b), beaconBlockHeaderSize)
	}
	roots, _ := ssz.SplitVector(b[16:], BytesPerRoot, 3)
	*h = BeaconBlockHeader{
		Slot:          Slot(ssz.Uint64(b[0:])),
		ProposerIndex: ValidatorIndex(ssz.Uint64(b[8:])),
		ParentRoot:    roots[0],
		StateRoot:     roots[1],
		BodyRoot:      roots[2],
	}
	return nil
}

// SignedBeaconBlockHeader is specs/phase0/beacon-chain.md's SignedBeaconBlockHeader.
type SignedBeaconBlockHeader struct {
	Message   *BeaconBlockHeader
	Signature []byte // BLSSignature
}

// signedBeaconBlockHeaderSize is its serialized size: a header and a signature.
const signedBeaconBlockHeaderSize = beaconBlockHeaderSize + BytesPerSignature

// GetMessage returns s's header, or nil when s is nil.
func (s *SignedBeaconBlockHeader) GetMessage() *BeaconBlockHeader {
	if s == nil {
		return nil
	}
	return s.Message
}

// SizeSSZ returns the size of s's serialization.
func (s *SignedBeaconBlockHeader) SizeSSZ() int { return signedBeaconBlockHeaderSize }

// MarshalSSZ returns s's serialization.
func (s *SignedBeaconBlockHeader) MarshalSSZ() ([]byte, error) {
	return s.appendSSZ(make([]byte, 0, signedBeaconBlockHeaderSize))
}

func (s *SignedBeaconBlockHeader) appendSSZ(b []byte) ([]byte, error) {
	if s.Message == nil {
		return nil, fmt.Errorf("signed beacon block header: %w: message", ErrMissing)
	}
	b, err := s.Message.appendSSZ(b)
	if err != nil {
		return nil, err
	}
	if b, err = ssz.AppendVector(b, s.Signature, BytesPerSignature); err != nil {
		return nil, fmt.Errorf("signed beacon block header: signature: %w", err)
	}
	return b, nil
}

// UnmarshalSSZ sets s from its serialization.
func (s *SignedBeaconBlockHeader) UnmarshalSSZ(b []byte) error {
	if len(b) != signedBeaconBlockHeaderSize {
		return fmt.Errorf("signed beacon block header: %w: %d bytes, want %d", ssz.ErrSize, len(b), signedBeaconBlockHeaderSize)
	}
	h := new(BeaconBlockHeader)
	if err := h.UnmarshalSSZ(b[:beaconBlockHeaderSize]); err != nil {
		return err
	}
	sig, _ := ssz.SplitVector(b[beaconBlockHeaderSize:], BytesPerSignature, 1)
	*s = SignedBeaconBlockHeader{Message: h, Signature: sig[0]}
	return nil
}

// DataColumnSidecar is specs/fulu/das-core.md's DataColumnSidecar: one column of a block's
// extended blob data, with the block's commitments, a proof per cell, the signed block header and
// the commitments' inclusion proof.
type DataColumnSidecar struct {
	Index                        uint64                   // ColumnIndex
	Column                       [][]byte                 // DataColumn: List[Cell, MAX_BLOB_COMMITMENTS_PER_BLOCK]
	KzgCommitments               [][]byte                 // BlobKZGCommitments: List[KZGCommitment, MAX_BLOB_COMMITMENTS_PER_BLOCK]
	KzgProofs                    [][]byte                 // KZGProofs: List[KZGProof, MAX_BLOB_COMMITMENTS_PER_BLOCK] (specs/deneb/validator.md)
	SignedBlockHeader            *SignedBeaconBlockHeader // SignedBeaconBlockHeader
	KzgCommitmentsInclusionProof [][]byte                 // KZGCommitmentsInclusionProof: Vector[Bytes32, KZG_COMMITMENTS_INCLUSION_PROOF_DEPTH]
}

// dataColumnSidecarFixed is the size of a sidecar's fixed-size parts: the index, three offsets
// (column, commitments, proofs), the signed header and the inclusion proof. The offsets sit at 8,
// 12 and 16.
const dataColumnSidecarFixed = 8 + 3*ssz.BytesPerLengthOffset + signedBeaconBlockHeaderSize + KZGCommitmentsInclusionProofDepth*BytesPerRoot

// GetSignedBlockHeader returns c's signed header, or nil when c is nil.
func (c *DataColumnSidecar) GetSignedBlockHeader() *SignedBeaconBlockHeader {
	if c == nil {
		return nil
	}
	return c.SignedBlockHeader
}

// SizeSSZ returns the size of c's serialization.
func (c *DataColumnSidecar) SizeSSZ() int {
	return dataColumnSidecarFixed + len(c.Column)*BytesPerCell + (len(c.KzgCommitments)+len(c.KzgProofs))*BytesPerKZG
}

// MarshalSSZ returns c's serialization.
func (c *DataColumnSidecar) MarshalSSZ() ([]byte, error) {
	lists := []struct {
		name  string
		elems [][]byte
		size  int
	}{
		{"column", c.Column, BytesPerCell},
		{"kzg commitments", c.KzgCommitments, BytesPerKZG},
		{"kzg proofs", c.KzgProofs, BytesPerKZG},
	}
	for _, l := range lists {
		if len(l.elems) > MaxBlobCommitmentsPerBlock {
			return nil, fmt.Errorf("data column sidecar: %s: %w: %d elements, at most %d", l.name, ssz.ErrLimit, len(l.elems), MaxBlobCommitmentsPerBlock)
		}
	}
	if c.SignedBlockHeader == nil {
		return nil, fmt.Errorf("data column sidecar: %w: signed block header", ErrMissing)
	}
	size := c.SizeSSZ()
	if err := ssz.CheckLength(size); err != nil {
		return nil, fmt.Errorf("data column sidecar: %w", err)
	}
	b := make([]byte, 0, size)
	b = ssz.AppendUint64(b, c.Index)
	offset := dataColumnSidecarFixed
	for _, l := range lists {
		b = ssz.AppendOffset(b, offset)
		offset += len(l.elems) * l.size
	}
	b, err := c.SignedBlockHeader.appendSSZ(b)
	if err != nil {
		return nil, fmt.Errorf("data column sidecar: %w", err)
	}
	if len(c.KzgCommitmentsInclusionProof) != KZGCommitmentsInclusionProofDepth {
		return nil, fmt.Errorf("data column sidecar: inclusion proof: %w: %d roots, want %d", ssz.ErrSize, len(c.KzgCommitmentsInclusionProof), KZGCommitmentsInclusionProofDepth)
	}
	if b, err = ssz.AppendElements(b, c.KzgCommitmentsInclusionProof, BytesPerRoot); err != nil {
		return nil, fmt.Errorf("data column sidecar: inclusion proof: %w", err)
	}
	for _, l := range lists {
		if b, err = ssz.AppendElements(b, l.elems, l.size); err != nil {
			return nil, fmt.Errorf("data column sidecar: %s: %w", l.name, err)
		}
	}
	return b, nil
}

// UnmarshalSSZ sets c from its serialization.
func (c *DataColumnSidecar) UnmarshalSSZ(b []byte) error {
	parts, err := ssz.VariableParts(b, dataColumnSidecarFixed, 8, 12, 16)
	if err != nil {
		return fmt.Errorf("data column sidecar: %w", err)
	}
	header := new(SignedBeaconBlockHeader)
	const headerAt = 8 + 3*ssz.BytesPerLengthOffset
	if err := header.UnmarshalSSZ(b[headerAt : headerAt+signedBeaconBlockHeaderSize]); err != nil {
		return fmt.Errorf("data column sidecar: %w", err)
	}
	proof, _ := ssz.SplitVector(b[headerAt+signedBeaconBlockHeaderSize:dataColumnSidecarFixed], BytesPerRoot, KZGCommitmentsInclusionProofDepth)
	out := DataColumnSidecar{Index: ssz.Uint64(b), SignedBlockHeader: header, KzgCommitmentsInclusionProof: proof}
	for i, l := range []struct {
		name string
		dst  *[][]byte
		size int
	}{
		{"column", &out.Column, BytesPerCell},
		{"kzg commitments", &out.KzgCommitments, BytesPerKZG},
		{"kzg proofs", &out.KzgProofs, BytesPerKZG},
	} {
		if *l.dst, err = ssz.SplitList(parts[i], l.size, MaxBlobCommitmentsPerBlock); err != nil {
			return fmt.Errorf("data column sidecar: %s: %w", l.name, err)
		}
	}
	*c = out
	return nil
}

// MaxSegmentMessageSize is the largest segment message container/segments makes: a descriptor of 50
// bytes, an index of 4, a proof count of 1, a proof of at most 448 (32 bytes for each of 14
// levels), a data length of 4 and 2 MiB of data, 2,097,659 bytes in all.
const MaxSegmentMessageSize = 2097659

// ExecutionPayloadSegment is the container that carries one segment message on a segment topic: a
// byte list of at most MaxSegmentMessageSize bytes, in container/segments' own format, which SSZ
// only frames. It is not a type of the specifications.
type ExecutionPayloadSegment struct {
	Segment []byte
}

// SizeSSZ returns the size of s's serialization: an offset and the bytes.
func (s *ExecutionPayloadSegment) SizeSSZ() int { return ssz.BytesPerLengthOffset + len(s.Segment) }

// MarshalSSZ returns s's serialization.
func (s *ExecutionPayloadSegment) MarshalSSZ() ([]byte, error) {
	if len(s.Segment) > MaxSegmentMessageSize {
		return nil, fmt.Errorf("execution payload segment: %w: %d bytes, at most %d", ssz.ErrLimit, len(s.Segment), MaxSegmentMessageSize)
	}
	b := make([]byte, 0, s.SizeSSZ())
	b = ssz.AppendOffset(b, ssz.BytesPerLengthOffset)
	return append(b, s.Segment...), nil
}

// UnmarshalSSZ sets s from its serialization.
func (s *ExecutionPayloadSegment) UnmarshalSSZ(b []byte) error {
	parts, err := ssz.VariableParts(b, ssz.BytesPerLengthOffset, 0)
	if err != nil {
		return fmt.Errorf("execution payload segment: %w", err)
	}
	if len(parts[0]) > MaxSegmentMessageSize {
		return fmt.Errorf("execution payload segment: %w: %d bytes, at most %d", ssz.ErrLimit, len(parts[0]), MaxSegmentMessageSize)
	}
	*s = ExecutionPayloadSegment{Segment: bytes.Clone(parts[0])}
	return nil
}
