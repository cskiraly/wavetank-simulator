// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package consensus

import (
	"crypto/sha256"
	"encoding/binary"

	"github.com/cskiraly/wavetank-simulator/internal/ssz"
)

// ComputeForkVersion returns mainnet's fork version at epoch: compute_fork_version, as
// specs/fulu/p2p-interface.md modifies it.
func ComputeForkVersion(epoch Epoch) Version {
	switch {
	case epoch >= FuluForkEpoch:
		return FuluForkVersion
	case epoch >= ElectraForkEpoch:
		return ElectraForkVersion
	case epoch >= DenebForkEpoch:
		return DenebForkVersion
	case epoch >= CapellaForkEpoch:
		return CapellaForkVersion
	case epoch >= BellatrixForkEpoch:
		return BellatrixForkVersion
	case epoch >= AltairForkEpoch:
		return AltairForkVersion
	}
	return GenesisForkVersion
}

// ComputeForkDataRoot returns compute_fork_data_root (specs/phase0/beacon-chain.md): the hash tree
// root of ForkData{current_version, genesis_validators_root}. A container's root merkleizes its
// fields' roots; a Bytes4's root is its one chunk, a Bytes32's is itself.
func ComputeForkDataRoot(version Version, genesisValidatorsRoot Root) Root {
	return ssz.Merkleize([][ssz.BytesPerChunk]byte{ssz.Chunk(version[:]), genesisValidatorsRoot})
}

// GetBlobParameters returns the blob parameters in force at epoch under mainnet's blob schedule:
// get_blob_parameters (specs/fulu/beacon-chain.md).
func GetBlobParameters(epoch Epoch) BlobParameters {
	var found *BlobParameters
	for i, e := range MainnetBlobSchedule {
		if epoch >= e.Epoch && (found == nil || e.Epoch > found.Epoch) {
			found = &MainnetBlobSchedule[i]
		}
	}
	if found != nil {
		return *found
	}
	return BlobParameters{Epoch: ElectraForkEpoch, MaxBlobsPerBlock: MaxBlobsPerBlockElectra}
}

// ComputeForkDigest returns compute_fork_digest as specs/fulu/beacon-chain.md modifies it: the
// first 4 bytes of the fork data root at epoch's fork version, and from Fulu on, of that root
// XORed with the SHA-256 of the blob parameters in force (their epoch and blob limit, each a
// little-endian uint64).
func ComputeForkDigest(genesisValidatorsRoot Root, epoch Epoch) ForkDigest {
	base := ComputeForkDataRoot(ComputeForkVersion(epoch), genesisValidatorsRoot)
	if epoch < FuluForkEpoch {
		return ForkDigest(base[:4])
	}
	p := GetBlobParameters(epoch)
	var b [16]byte
	binary.LittleEndian.PutUint64(b[:8], uint64(p.Epoch))
	binary.LittleEndian.PutUint64(b[8:], p.MaxBlobsPerBlock)
	h := sha256.Sum256(b[:])
	var d ForkDigest
	for i := range d {
		d[i] = base[i] ^ h[i]
	}
	return d
}
