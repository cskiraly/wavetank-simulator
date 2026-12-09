// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

// Package consensus holds the few parts of Ethereum's consensus layer that Wavetank's scenarios
// use: its types and mainnet's values, the fork digest that every topic name carries, the custody
// of data columns, and the containers that travel as gossip messages. Each is written from the
// consensus specifications (ethereum/consensus-specs at v1.7.0-beta.5, commit 36888ee8), and its
// comment names the place it comes from.
package consensus

import "encoding/hex"

// The custom types, from specs/phase0/beacon-chain.md ("Custom types") and
// specs/phase0/p2p-interface.md (NodeID).
type (
	// Slot is a slot number.
	Slot uint64
	// Epoch is an epoch number.
	Epoch uint64
	// ValidatorIndex is a validator registry index.
	ValidatorIndex uint64
	// Version is a fork version.
	Version [4]byte
	// Root is a Merkle root.
	Root [32]byte
	// ForkDigest is the 4-byte digest of a fork, as topic names carry it.
	ForkDigest [4]byte
	// NodeID is a node's identifier on the discovery network, its 32 bytes as discovery gives them.
	// As a Uint256 it is those bytes read big-endian, the way discovery compares identifiers.
	NodeID [32]byte
)

// Mainnet's fork schedule, from configs/mainnet.yaml.
var (
	GenesisForkVersion   = Version{0x00, 0x00, 0x00, 0x00}
	AltairForkVersion    = Version{0x01, 0x00, 0x00, 0x00}
	BellatrixForkVersion = Version{0x02, 0x00, 0x00, 0x00}
	CapellaForkVersion   = Version{0x03, 0x00, 0x00, 0x00}
	DenebForkVersion     = Version{0x04, 0x00, 0x00, 0x00}
	ElectraForkVersion   = Version{0x05, 0x00, 0x00, 0x00}
	FuluForkVersion      = Version{0x06, 0x00, 0x00, 0x00}
)

// Mainnet's fork epochs, from configs/mainnet.yaml.
const (
	AltairForkEpoch    Epoch = 74240
	BellatrixForkEpoch Epoch = 144896
	CapellaForkEpoch   Epoch = 194048
	DenebForkEpoch     Epoch = 269568
	ElectraForkEpoch   Epoch = 364032
	FuluForkEpoch      Epoch = 411392
)

// MainnetGenesisValidatorsRoot is the hash tree root of the validators in mainnet's genesis state
// (2020-12-01). The specifications do not hold it; it is a fact of the chain, and the fork digests
// in this package's tests confirm it.
var MainnetGenesisValidatorsRoot = mustRoot("4b363db94e286120d76eb905340fdd4e54bfe9f06bf33ff6cf5ad27f511bfe95")

// BlobParameters are the blob parameters in force from an epoch on (specs/fulu/beacon-chain.md).
type BlobParameters struct {
	Epoch            Epoch
	MaxBlobsPerBlock uint64
}

const (
	// MaxBlobsPerBlockElectra is Electra's blob limit, from configs/mainnet.yaml: the blob
	// parameters in force before the first BLOB_SCHEDULE entry.
	MaxBlobsPerBlockElectra = 9
	// MaxPayloadSize is the largest uncompressed gossip or request payload, from
	// configs/mainnet.yaml.
	MaxPayloadSize = 10485760
	// NumberOfCustodyGroups is the number of custody groups, from configs/mainnet.yaml.
	NumberOfCustodyGroups = 128
	// NumberOfColumns is the number of columns of the extended data matrix, from
	// presets/mainnet/fulu.yaml.
	NumberOfColumns = 128
)

// MainnetBlobSchedule is mainnet's BLOB_SCHEDULE, from configs/mainnet.yaml.
var MainnetBlobSchedule = []BlobParameters{
	{Epoch: 412672, MaxBlobsPerBlock: 15},
	{Epoch: 419072, MaxBlobsPerBlock: 21},
}

// The sizes of the containers' fields.
const (
	// BytesPerCell is a cell's size: BYTES_PER_FIELD_ELEMENT (32, specs/deneb/beacon-chain.md) times
	// FIELD_ELEMENTS_PER_CELL (64, presets/mainnet/fulu.yaml), as specs/fulu/das-core.md defines Cell.
	BytesPerCell = 32 * 64
	// MaxBlobCommitmentsPerBlock limits a column's cells, a block's commitments and a column's
	// proofs (presets/mainnet/deneb.yaml).
	MaxBlobCommitmentsPerBlock = 4096
	// KZGCommitmentsInclusionProofDepth is the length of a sidecar's inclusion proof
	// (presets/mainnet/fulu.yaml).
	KZGCommitmentsInclusionProofDepth = 4
	// BytesPerKZG is the size of a KZGCommitment and of a KZGProof, both Bytes48
	// (specs/deneb/beacon-chain.md).
	BytesPerKZG = 48
	// BytesPerSignature is the size of a BLSSignature, Bytes96 (specs/phase0/beacon-chain.md).
	BytesPerSignature = 96
	// BytesPerRoot is the size of a Root, Bytes32.
	BytesPerRoot = 32
)

func mustRoot(s string) Root {
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != len(Root{}) {
		panic("consensus: bad root " + s)
	}
	return Root(b)
}
