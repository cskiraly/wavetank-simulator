// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package consensus

import (
	"bytes"
	"crypto/sha256"
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/require"
	"github.com/cskiraly/wavetank-simulator/internal/ssz"
)

// knownSidecar is the sidecar of the known answer: column 77 with three cells, its commitments and
// proofs, a header and an inclusion proof, all made by filler.
func knownSidecar() *DataColumnSidecar {
	sc := &DataColumnSidecar{
		Index: 77,
		SignedBlockHeader: &SignedBeaconBlockHeader{
			Message: &BeaconBlockHeader{
				Slot: 12345, ProposerIndex: 678,
				ParentRoot: filler(1000, 32), StateRoot: filler(2000, 32), BodyRoot: filler(3000, 32),
			},
			Signature: filler(50, 96),
		},
	}
	for i := range 3 {
		sc.Column = append(sc.Column, filler(10+i, 2048))
		sc.KzgCommitments = append(sc.KzgCommitments, filler(20+i, 48))
		sc.KzgProofs = append(sc.KzgProofs, filler(30+i, 48))
	}
	for i := range 4 {
		sc.KzgCommitmentsInclusionProof = append(sc.KzgCommitmentsInclusionProof, filler(40+i, 32))
	}
	return sc
}

func TestDataColumnSidecarKnownAnswer(t *testing.T) {
	sc := knownSidecar()
	b, err := sc.MarshalSSZ()
	require.NoError(t, err)
	// 356 fixed bytes (index 8, three offsets 12, signed header 208, inclusion proof 128) and
	// 3 x 2048 + 3 x 48 + 3 x 48 = 6432 variable ones.
	require.Equal(t, 6788, len(b))
	require.Equal(t, 6788, sc.SizeSSZ())
	h := sha256.Sum256(b)
	require.Equal(t, "ce3e28ceaaada16149363562d9e0386c72691aee5622d9796e0acee6d45bca31", hexOf(h[:]))

	var back DataColumnSidecar
	require.NoError(t, back.UnmarshalSSZ(b))
	require.DeepEqual(t, sc, &back)
	require.Equal(t, sc.SignedBlockHeader.Message.Slot, back.GetSignedBlockHeader().GetMessage().Slot)

	// The decoded sidecar owns its bytes.
	b[dataColumnSidecarFixed] ^= 1
	require.Equal(t, sc.Column[0][0], back.Column[0][0])
}

func TestDataColumnSidecarEmptyLists(t *testing.T) {
	sc := knownSidecar()
	sc.Column, sc.KzgCommitments, sc.KzgProofs = nil, nil, nil
	b, err := sc.MarshalSSZ()
	require.NoError(t, err)
	require.Equal(t, dataColumnSidecarFixed, len(b))
	var back DataColumnSidecar
	require.NoError(t, back.UnmarshalSSZ(b))
	require.DeepEqual(t, sc, &back)
}

func TestDataColumnSidecarRejects(t *testing.T) {
	marshal := func(edit func(*DataColumnSidecar)) error {
		sc := knownSidecar()
		edit(sc)
		_, err := sc.MarshalSSZ()
		return err
	}
	require.ErrorIs(t, marshal(func(sc *DataColumnSidecar) { sc.Column[1] = sc.Column[1][:2047] }), ssz.ErrSize, "a short cell")
	require.ErrorIs(t, marshal(func(sc *DataColumnSidecar) { sc.KzgProofs[2] = append(sc.KzgProofs[2], 0) }), ssz.ErrSize, "a long proof")
	require.ErrorIs(t, marshal(func(sc *DataColumnSidecar) { sc.KzgCommitmentsInclusionProof = sc.KzgCommitmentsInclusionProof[:3] }), ssz.ErrSize, "an inclusion proof of three roots")
	require.ErrorIs(t, marshal(func(sc *DataColumnSidecar) { sc.SignedBlockHeader.Message.BodyRoot = nil }), ssz.ErrSize, "a missing root")
	require.ErrorIs(t, marshal(func(sc *DataColumnSidecar) { sc.SignedBlockHeader.Signature = nil }), ssz.ErrSize, "a missing signature")
	require.ErrorIs(t, marshal(func(sc *DataColumnSidecar) { sc.SignedBlockHeader = nil }), ErrMissing, "no header")
	require.ErrorIs(t, marshal(func(sc *DataColumnSidecar) { sc.SignedBlockHeader.Message = nil }), ErrMissing, "no header message")
	require.ErrorIs(t, marshal(func(sc *DataColumnSidecar) {
		sc.KzgCommitments = make([][]byte, MaxBlobCommitmentsPerBlock+1)
	}), ssz.ErrLimit, "more commitments than the limit")

	good, err := knownSidecar().MarshalSSZ()
	require.NoError(t, err)
	var sc DataColumnSidecar
	require.ErrorIs(t, sc.UnmarshalSSZ(good[:dataColumnSidecarFixed-1]), ssz.ErrSize, "shorter than the fixed parts")
	require.ErrorIs(t, sc.UnmarshalSSZ(good[:len(good)-1]), ssz.ErrSize, "the last proof cut short")
	bad := bytes.Clone(good)
	copy(bad[12:], ssz.AppendOffset(nil, dataColumnSidecarFixed+3*BytesPerCell+1))
	require.ErrorIs(t, sc.UnmarshalSSZ(bad), ssz.ErrSize, "the column part not a whole number of cells")
	bad = bytes.Clone(good)
	copy(bad[8:], ssz.AppendOffset(nil, dataColumnSidecarFixed+1))
	require.ErrorIs(t, sc.UnmarshalSSZ(bad), ssz.ErrOffset, "the column's offset past the fixed parts")
}

func TestExecutionPayloadSegmentKnownAnswers(t *testing.T) {
	// A segment of n bytes serializes to its offset, 04000000, and the bytes: the known answers'
	// lengths n+4 and heads.
	for n, head := range map[int]string{0: "04000000", 1: "0400000001", 1000: "04000000f7030a11", 32768: "040000008a91989f"} {
		s := &ExecutionPayloadSegment{Segment: filler(n, n)}
		b, err := s.MarshalSSZ()
		require.NoError(t, err)
		require.Equal(t, n+4, len(b), n)
		require.Equal(t, n+4, s.SizeSSZ(), n)
		require.Equal(t, head, hexOf(b[:min(8, len(b))]), n)
		require.DeepEqual(t, append([]byte{4, 0, 0, 0}, filler(n, n)...), b, n)

		var back ExecutionPayloadSegment
		require.NoError(t, back.UnmarshalSSZ(b))
		require.Equal(t, true, bytes.Equal(s.Segment, back.Segment), n)
	}
}

func TestExecutionPayloadSegmentLimits(t *testing.T) {
	s := &ExecutionPayloadSegment{Segment: make([]byte, MaxSegmentMessageSize)}
	b, err := s.MarshalSSZ()
	require.NoError(t, err)
	var back ExecutionPayloadSegment
	require.NoError(t, back.UnmarshalSSZ(b))
	require.Equal(t, MaxSegmentMessageSize, len(back.Segment))

	s.Segment = append(s.Segment, 0)
	_, err = s.MarshalSSZ()
	require.ErrorIs(t, err, ssz.ErrLimit, "one byte past the limit")
	require.ErrorIs(t, back.UnmarshalSSZ(append(b, 0)), ssz.ErrLimit, "decoding one byte past the limit")
	require.ErrorIs(t, back.UnmarshalSSZ([]byte{4, 0, 0}), ssz.ErrSize, "shorter than its offset")
	require.ErrorIs(t, back.UnmarshalSSZ([]byte{5, 0, 0, 0, 1}), ssz.ErrOffset, "an offset past the fixed part")
}
