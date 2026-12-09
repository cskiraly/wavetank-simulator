// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package clp2pinterface

import (
	"errors"
	"fmt"
	"io"

	"github.com/golang/snappy"

	"github.com/cskiraly/wavetank-simulator/internal/consensus"
)

// The gossip encoding, ssz_snappy (specs/phase0/p2p-interface.md, "Encodings"): a message's data
// is its SSZ serialization compressed with snappy's block format. The size limits are the
// specification's "Gossipsub size limits": at most MAX_PAYLOAD_SIZE bytes uncompressed, and at
// most max_compressed_len(MAX_PAYLOAD_SIZE) compressed.

// Marshaler is a container that serializes itself to SSZ.
type Marshaler interface {
	MarshalSSZ() ([]byte, error)
}

// Unmarshaler is a container that sets itself from its SSZ serialization.
type Unmarshaler interface {
	UnmarshalSSZ([]byte) error
}

// ErrTooLarge is returned for a payload past the size limits.
var ErrTooLarge = errors.New("clp2pinterface: payload past the size limit")

// EncodeGossip writes m's gossip encoding to w and returns the bytes written.
func EncodeGossip(w io.Writer, m Marshaler) (int, error) {
	b, err := m.MarshalSSZ()
	if err != nil {
		return 0, err
	}
	if len(b) > consensus.MaxPayloadSize {
		return 0, fmt.Errorf("%w: %d bytes of SSZ, at most %d", ErrTooLarge, len(b), consensus.MaxPayloadSize)
	}
	return w.Write(snappy.Encode(nil, b))
}

// DecodeGossip sets m from its gossip encoding.
func DecodeGossip(data []byte, m Unmarshaler) error {
	if uint64(len(data)) > MaxCompressedLen(consensus.MaxPayloadSize) {
		return fmt.Errorf("%w: %d compressed bytes, at most %d", ErrTooLarge, len(data), MaxCompressedLen(consensus.MaxPayloadSize))
	}
	b, err := DecodeSnappy(data, consensus.MaxPayloadSize)
	if err != nil {
		return err
	}
	return m.UnmarshalSSZ(b)
}

// DecodeSnappy decompresses snappy block-format data whose decompressed length is at most limit.
// The length is read from the data's header and checked before any buffer is made for it.
func DecodeSnappy(data []byte, limit uint64) ([]byte, error) {
	n, err := snappy.DecodedLen(data)
	if err != nil {
		return nil, fmt.Errorf("clp2pinterface: snappy: %w", err)
	}
	if uint64(n) > limit {
		return nil, fmt.Errorf("%w: %d bytes decompressed, at most %d", ErrTooLarge, n, limit)
	}
	b, err := snappy.Decode(nil, data)
	if err != nil {
		return nil, fmt.Errorf("clp2pinterface: snappy: %w", err)
	}
	return b, nil
}
