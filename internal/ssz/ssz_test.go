// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package ssz

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/require"
)

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	require.NoError(t, err)
	return b
}

func TestUint64IsLittleEndian(t *testing.T) {
	b := AppendUint64(nil, 0x0102030405060708)
	require.DeepEqual(t, unhex(t, "0807060504030201"), b)
	require.Equal(t, uint64(0x0102030405060708), Uint64(b))
	require.DeepEqual(t, unhex(t, "18000000"), AppendOffset(nil, 24))
}

// exampleContainer is the serialization of a container {a: uint64 = 1, b: List[byte] = "xy",
// c: uint64 = 2, d: List[byte] = "z"}, written out by hand from the specification's rule: the
// fixed-size parts (a, b's offset, c, d's offset: 24 bytes), then b's bytes at 24 and d's at 26.
const exampleContainer = "0100000000000000" + "18000000" + "0200000000000000" + "1a000000" + "7879" + "7a"

func TestVariablePartsReadsTheExample(t *testing.T) {
	data := unhex(t, exampleContainer)
	parts, err := VariableParts(data, 24, 8, 20)
	require.NoError(t, err)
	require.DeepEqual(t, [][]byte{[]byte("xy"), []byte("z")}, parts)
	require.Equal(t, uint64(1), Uint64(data[0:]))
	require.Equal(t, uint64(2), Uint64(data[12:]))

	// Writing the same container with the Append functions gives the same bytes.
	var b []byte
	b = AppendUint64(b, 1)
	b = AppendOffset(b, 24)
	b = AppendUint64(b, 2)
	b = AppendOffset(b, 24+2)
	b = append(append(b, "xy"...), "z"...)
	require.DeepEqual(t, data, b)

	// An empty last part is allowed: its offset is the end of the data.
	parts, err = VariableParts(unhex(t, "0100000000000000"+"18000000"+"0200000000000000"+"1a000000"+"7879"), 24, 8, 20)
	require.NoError(t, err)
	require.Equal(t, 0, len(parts[1]))
}

func TestVariablePartsRejectsBadOffsets(t *testing.T) {
	ok := unhex(t, exampleContainer)
	cases := map[string]struct {
		data []byte
		want error
	}{
		"shorter than the fixed parts":        {ok[:23], ErrSize},
		"first offset inside the fixed parts": {withOffset(ok, 8, 20), ErrOffset},
		"first offset past the fixed parts":   {withOffset(ok, 8, 25), ErrOffset},
		"offsets out of order":                {withOffset(ok, 20, 23), ErrOffset},
		"offset past the end":                 {withOffset(ok, 20, 28), ErrOffset},
	}
	for name, c := range cases {
		_, err := VariableParts(c.data, 24, 8, 20)
		require.ErrorIs(t, err, c.want, name)
	}
}

// withOffset returns a copy of data with the offset at position at set to v.
func withOffset(data []byte, at, v int) []byte {
	out := bytes.Clone(data)
	copy(out[at:], AppendOffset(nil, v))
	return out
}

func TestSplitListAndVector(t *testing.T) {
	part := []byte("aabbcc")
	elems, err := SplitList(part, 2, 3)
	require.NoError(t, err)
	require.DeepEqual(t, [][]byte{[]byte("aa"), []byte("bb"), []byte("cc")}, elems)

	// The elements are copies, and an append to one does not reach the next.
	part[0] = 'x'
	require.Equal(t, byte('a'), elems[0][0])
	_ = append(elems[0], 'z')
	require.Equal(t, byte('b'), elems[1][0])

	none, err := SplitList(nil, 2, 3)
	require.NoError(t, err)
	require.Equal(t, 0, len(none))

	_, err = SplitList([]byte("aabbc"), 2, 3)
	require.ErrorIs(t, err, ErrSize, "an element cut short")
	_, err = SplitList([]byte("aabbccdd"), 2, 3)
	require.ErrorIs(t, err, ErrLimit, "four elements, limit three")

	_, err = SplitVector([]byte("aabbcc"), 2, 3)
	require.NoError(t, err)
	_, err = SplitVector([]byte("aabb"), 2, 3)
	require.ErrorIs(t, err, ErrSize, "a vector one element short")
}

func TestAppendChecksSizes(t *testing.T) {
	b, err := AppendVector([]byte{1}, []byte{2, 3}, 2)
	require.NoError(t, err)
	require.DeepEqual(t, []byte{1, 2, 3}, b)
	_, err = AppendVector(nil, []byte{2}, 2)
	require.ErrorIs(t, err, ErrSize)
	_, err = AppendElements(nil, [][]byte{{1, 2}, {3}}, 2)
	require.ErrorIs(t, err, ErrSize)
	require.NoError(t, CheckLength(1<<32-1))
	require.ErrorIs(t, CheckLength(1<<32), ErrSize)
}

func TestNextPowOfTwo(t *testing.T) {
	// The specification's examples.
	for i, want := range map[int]int{0: 1, 1: 1, 2: 2, 3: 4, 4: 4, 6: 8, 9: 16} {
		require.Equal(t, want, nextPowOfTwo(i), i)
	}
}

func TestMerkleize(t *testing.T) {
	a, b, c := Chunk([]byte("a")), Chunk([]byte("b")), Chunk([]byte("c"))
	var zero [BytesPerChunk]byte
	h := func(l, r [BytesPerChunk]byte) [BytesPerChunk]byte { return sha256.Sum256(append(l[:], r[:]...)) }

	require.Equal(t, zero, Merkleize(nil), "no chunks: one zero chunk")
	require.Equal(t, a, Merkleize([][BytesPerChunk]byte{a}), "one chunk is its own root")
	require.Equal(t, h(a, b), Merkleize([][BytesPerChunk]byte{a, b}))
	require.Equal(t, h(h(a, b), h(c, zero)), Merkleize([][BytesPerChunk]byte{a, b, c}), "three chunks padded to four")
	require.Equal(t, [BytesPerChunk]byte{'a'}, a, "a chunk is right-padded with zeros")
}
