// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

// Package ssz holds the parts of SimpleSerialize that Wavetank's containers use, written from the
// SSZ specification (ssz/simple-serialize.md in ethereum/consensus-specs, v1.6.0): uint64 values,
// fixed-size byte vectors, lists and vectors of them, containers with the 4-byte offsets of their
// variable-size fields, and merkleization without a limit.
//
// Serialization of a container is the concatenation of its fixed-size parts, an offset standing in
// for each variable-size field, followed by the variable-size parts in field order; each offset is
// the position of its field's part, counted from the start of the container. A container type
// writes its fields with the Append functions and reads them back with VariableParts and the
// Split functions, which reject the malformed inputs the specification lists: offsets out of
// order or out of range, unused bytes, parts not aligned with their element size, and lists past
// their limit.
package ssz

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

const (
	// BytesPerChunk is the size of a merkleization chunk.
	BytesPerChunk = 32
	// BytesPerLengthOffset is the size of an offset.
	BytesPerLengthOffset = 4
)

var (
	// ErrSize is returned for input of the wrong length.
	ErrSize = errors.New("ssz: wrong size")
	// ErrOffset is returned for an offset out of order or out of range.
	ErrOffset = errors.New("ssz: bad offset")
	// ErrLimit is returned for a list with more elements than its limit.
	ErrLimit = errors.New("ssz: list past its limit")
)

// AppendUint64 appends the serialization of a uint64: its 8 bytes, little-endian.
func AppendUint64(b []byte, v uint64) []byte {
	return binary.LittleEndian.AppendUint64(b, v)
}

// Uint64 reads a uint64 from the first 8 bytes of b.
func Uint64(b []byte) uint64 {
	return binary.LittleEndian.Uint64(b)
}

// AppendOffset appends an offset, the serialization of a uint32.
func AppendOffset(b []byte, offset int) []byte {
	return binary.LittleEndian.AppendUint32(b, uint32(offset))
}

// CheckLength reports whether a serialization of n bytes fits the offsets, which the specification
// requires of every container and list: n < 2^32.
func CheckLength(n int) error {
	if uint64(n) > math.MaxUint32 {
		return fmt.Errorf("%w: %d bytes do not fit 4-byte offsets", ErrSize, n)
	}
	return nil
}

// AppendVector appends a fixed-size byte vector of n bytes.
func AppendVector(b, v []byte, n int) ([]byte, error) {
	if len(v) != n {
		return b, fmt.Errorf("%w: a vector of %d bytes, want %d", ErrSize, len(v), n)
	}
	return append(b, v...), nil
}

// AppendElements appends a list or vector of fixed-size byte vectors of elem bytes each: their
// serializations, one after another.
func AppendElements(b []byte, elems [][]byte, elem int) ([]byte, error) {
	for i, e := range elems {
		if len(e) != elem {
			return b, fmt.Errorf("%w: element %d has %d bytes, want %d", ErrSize, i, len(e), elem)
		}
		b = append(b, e...)
	}
	return b, nil
}

// VariableParts reads the offsets of a container's variable-size fields, at the positions offsetAt
// within its fixed-size parts of fixedSize bytes, and returns the fields' parts in order. The first
// offset must point just past the fixed-size parts, each one at or after the one before, and the
// last part ends where data ends.
func VariableParts(data []byte, fixedSize int, offsetAt ...int) ([][]byte, error) {
	if len(data) < fixedSize {
		return nil, fmt.Errorf("%w: %d bytes, the fixed-size parts take %d", ErrSize, len(data), fixedSize)
	}
	offsets := make([]int, len(offsetAt)+1)
	for i, at := range offsetAt {
		offsets[i] = int(binary.LittleEndian.Uint32(data[at:]))
	}
	offsets[len(offsetAt)] = len(data)
	if len(offsetAt) > 0 && offsets[0] != fixedSize {
		return nil, fmt.Errorf("%w: the first offset is %d, the fixed-size parts end at %d", ErrOffset, offsets[0], fixedSize)
	}
	parts := make([][]byte, len(offsetAt))
	for i := range parts {
		if offsets[i] > offsets[i+1] {
			return nil, fmt.Errorf("%w: offset %d is %d, past the next one's %d", ErrOffset, i, offsets[i], offsets[i+1])
		}
		parts[i] = data[offsets[i]:offsets[i+1]]
	}
	return parts, nil
}

// SplitList splits the part of a list of fixed-size byte vectors of elem bytes each into fresh
// copies of its elements. The part must hold whole elements, at most limit of them.
func SplitList(part []byte, elem, limit int) ([][]byte, error) {
	if len(part)%elem != 0 {
		return nil, fmt.Errorf("%w: a list of %d bytes is not made of %d-byte elements", ErrSize, len(part), elem)
	}
	if n := len(part) / elem; n > limit {
		return nil, fmt.Errorf("%w: %d elements, at most %d", ErrLimit, n, limit)
	}
	return split(part, elem), nil
}

// SplitVector splits the part of a vector of n fixed-size byte vectors of elem bytes each into
// fresh copies of its elements.
func SplitVector(part []byte, elem, n int) ([][]byte, error) {
	if len(part) != elem*n {
		return nil, fmt.Errorf("%w: a vector of %d bytes, want %d elements of %d", ErrSize, len(part), n, elem)
	}
	return split(part, elem), nil
}

// split copies part once and cuts the copy into elements, each capped at its own end so that an
// append to one cannot write into the next.
func split(part []byte, elem int) [][]byte {
	if len(part) == 0 {
		return nil
	}
	buf := append([]byte(nil), part...)
	out := make([][]byte, len(buf)/elem)
	for i := range out {
		out[i] = buf[i*elem : (i+1)*elem : (i+1)*elem]
	}
	return out
}

// Chunk packs a value of at most BytesPerChunk serialized bytes into one chunk, right-padded with
// zeros: the merkleization leaf of a byte vector that fits one chunk.
func Chunk(b []byte) [BytesPerChunk]byte {
	var c [BytesPerChunk]byte
	if len(b) > BytesPerChunk {
		panic(fmt.Sprintf("ssz: %d bytes do not fit one chunk", len(b)))
	}
	copy(c[:], b)
	return c
}

// Merkleize returns the root of chunks merkleized without a limit: the chunks are padded with zero
// chunks to the next power of two (one chunk when there are none), and each pair of nodes is
// hashed with SHA-256 into their parent.
func Merkleize(chunks [][BytesPerChunk]byte) [BytesPerChunk]byte {
	leaves := make([][BytesPerChunk]byte, nextPowOfTwo(len(chunks)))
	copy(leaves, chunks)
	return subtreeRoot(leaves)
}

// subtreeRoot returns the root of a tree over nodes, whose count is a power of two: the hash of
// its left half's root and its right half's.
func subtreeRoot(nodes [][BytesPerChunk]byte) [BytesPerChunk]byte {
	if len(nodes) == 1 {
		return nodes[0]
	}
	half := len(nodes) / 2
	left, right := subtreeRoot(nodes[:half]), subtreeRoot(nodes[half:])
	h := sha256.New()
	h.Write(left[:])
	h.Write(right[:])
	var root [BytesPerChunk]byte
	h.Sum(root[:0])
	return root
}

// nextPowOfTwo is the specification's next_pow_of_two: the smallest power of two at or above i,
// with 0 mapping to 1.
func nextPowOfTwo(i int) int {
	n := 1
	for n < i {
		n *= 2
	}
	return n
}
