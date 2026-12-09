// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package consensus

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/require"
)

// The known answers below were printed by another implementation of the same specifications
// (Prysm, a consensus client, 2026-12-06), from inputs made by filler, unless a test names another
// source.

// filler returns n bytes, the i-th being (seed + 7i) mod 251: inputs that are the same everywhere
// and do not compress away.
func filler(seed, n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte((seed + i*7) % 251)
	}
	return b
}

func hexOf(b []byte) string { return hex.EncodeToString(b) }

func TestForkDigestKnownAnswers(t *testing.T) {
	require.Equal(t, "cc2c5cdb", hexOf(func() []byte { d := ComputeForkDigest(MainnetGenesisValidatorsRoot, FuluForkEpoch); return d[:] }()),
		"Fulu's digest, Electra's blob parameters in force")
	require.Equal(t, "b5303f2a", hexOf(func() []byte { d := ComputeForkDigest(MainnetGenesisValidatorsRoot, 0); return d[:] }()),
		"genesis's digest")
}

func TestComputeForkVersion(t *testing.T) {
	for epoch, want := range map[Epoch]Version{
		0:                    GenesisForkVersion,
		AltairForkEpoch - 1:  GenesisForkVersion,
		AltairForkEpoch:      AltairForkVersion,
		BellatrixForkEpoch:   BellatrixForkVersion,
		CapellaForkEpoch:     CapellaForkVersion,
		DenebForkEpoch:       DenebForkVersion,
		ElectraForkEpoch:     ElectraForkVersion,
		FuluForkEpoch - 1:    ElectraForkVersion,
		FuluForkEpoch:        FuluForkVersion,
		FuluForkEpoch + 9999: FuluForkVersion,
	} {
		require.Equal(t, want, ComputeForkVersion(epoch), epoch)
	}
}

func TestGetBlobParameters(t *testing.T) {
	electra := BlobParameters{Epoch: ElectraForkEpoch, MaxBlobsPerBlock: 9}
	for epoch, want := range map[Epoch]BlobParameters{
		FuluForkEpoch: electra, // both schedule entries start later
		412671:        electra,
		412672:        {Epoch: 412672, MaxBlobsPerBlock: 15},
		419071:        {Epoch: 412672, MaxBlobsPerBlock: 15},
		419072:        {Epoch: 419072, MaxBlobsPerBlock: 21},
		1 << 40:       {Epoch: 419072, MaxBlobsPerBlock: 21},
	} {
		require.Equal(t, want, GetBlobParameters(epoch), epoch)
	}
}

func TestCustodyKnownAnswers(t *testing.T) {
	// Node ids: the SHA-256 of 32 zero bytes but b[0] = i+1 and b[31] = 0x80+i; four groups each.
	for i, c := range []struct {
		id     string
		groups []uint64
	}{
		{"05e33a7a25dc39ab258dacfea5a955d0d3742731d8f1c42c427bf98ca9c75ccc", []uint64{22, 53, 76, 92}},
		{"36b8f17b0627ec43ba7217b9771abf97d5eb50fd3ecf6ef23e6833af302e191d", []uint64{37, 52, 81, 94}},
		{"171591141259344316c20f7f523eabb2fd7d4aa2d3769763f6820038b5846144", []uint64{15, 72, 99, 111}},
	} {
		var b [32]byte
		b[0], b[31] = byte(i+1), byte(0x80+i)
		id := NodeID(sha256.Sum256(b[:]))
		require.Equal(t, c.id, hexOf(id[:]), "node id", i)
		groups, err := CustodyGroups(id, 4)
		require.NoError(t, err)
		require.DeepEqual(t, c.groups, groups, "node", i)
		var cols []uint64
		for _, g := range groups {
			cs, err := ColumnsForCustodyGroup(g)
			require.NoError(t, err)
			cols = append(cols, cs...)
		}
		require.DeepEqual(t, c.groups, cols, "with as many columns as groups, a group's column is its own index")
	}

	// The all-ones id wraps to zero after its first draw.
	var ones NodeID
	for i := range ones {
		ones[i] = 0xff
	}
	groups, err := CustodyGroups(ones, 8)
	require.NoError(t, err)
	require.DeepEqual(t, []uint64{1, 17, 19, 42, 47, 75, 87, 102}, groups)
}

// TestCustodyToyKnownAnswers checks custody against a Python model of the same functions, written
// apart from the client above (its custody_columns, computed 2026-10-21), on ids
// sha256("dasnode1" ‖ LE64(7) ‖ LE64(i)), eight groups each.
func TestCustodyToyKnownAnswers(t *testing.T) {
	for i, want := range map[int][]uint64{
		1: {45, 58, 65, 75, 90, 100, 115, 126},
		2: {8, 15, 18, 37, 79, 108, 115, 125},
		3: {6, 17, 66, 77, 106, 109, 121, 124},
		4: {2, 10, 54, 65, 79, 95, 99, 108},
	} {
		var b [24]byte
		copy(b[:8], "dasnode1")
		binary.LittleEndian.PutUint64(b[8:], 7)
		binary.LittleEndian.PutUint64(b[16:], uint64(i))
		groups, err := CustodyGroups(NodeID(sha256.Sum256(b[:])), 8)
		require.NoError(t, err)
		require.DeepEqual(t, want, groups, "node", i)
	}
}

func TestCustodyEdges(t *testing.T) {
	all, err := CustodyGroups(NodeID{}, NumberOfCustodyGroups)
	require.NoError(t, err)
	require.Equal(t, NumberOfCustodyGroups, len(all))
	for i, g := range all {
		require.Equal(t, uint64(i), g)
	}
	none, err := CustodyGroups(NodeID{}, 0)
	require.NoError(t, err)
	require.Equal(t, 0, len(none))
	_, err = CustodyGroups(NodeID{}, NumberOfCustodyGroups+1)
	require.NotNil(t, err, "more groups than there are")

	cols, err := ColumnsForCustodyGroup(127)
	require.NoError(t, err)
	require.DeepEqual(t, []uint64{127}, cols)
	_, err = ColumnsForCustodyGroup(NumberOfCustodyGroups)
	require.NotNil(t, err, "a group past the last")
}

func TestIncrementWraps(t *testing.T) {
	n := NodeID{31: 0xfe}
	increment(&n)
	require.Equal(t, NodeID{31: 0xff}, n)
	increment(&n)
	require.Equal(t, NodeID{30: 0x01}, n, "the carry moves to the next byte up")
	for i := range n {
		n[i] = 0xff
	}
	increment(&n)
	require.Equal(t, NodeID{}, n)
}
