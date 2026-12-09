// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

// Package clp2pinterface holds the parts of the consensus layer's p2p interface that Wavetank's
// scenarios use: topic names, message ids, the gossip encoding and its size limits, and the gossipsub
// parameters. Each is written from specs/phase0/p2p-interface.md and specs/altair/p2p-interface.md
// (ethereum/consensus-specs at v1.7.0-beta.5), whose name the package takes, and its comment names
// the place it comes from.
// Where the specifications leave a choice open, the comment says what is chosen and why.
package clp2pinterface

import (
	"fmt"

	"github.com/cskiraly/wavetank-simulator/internal/consensus"
)

// Topic names have the form /eth2/ForkDigestValue/Name/Encoding, ForkDigestValue being the fork
// digest in lowercase hex (specs/phase0/p2p-interface.md, "Topics and messages").
const (
	// GossipProtocolAndDigest is a topic name's start, to be formatted with the fork digest.
	GossipProtocolAndDigest = "/eth2/%x/"
	// EncodingSuffix is the only gossip encoding, SSZ then snappy's block format ("Encodings").
	EncodingSuffix = "/ssz_snappy"

	// BlockSubnetTopicFormat is the beacon_block topic, before its encoding suffix.
	BlockSubnetTopicFormat = GossipProtocolAndDigest + "beacon_block"
	// ExecutionPayloadEnvelopeTopicFormat is the execution_payload topic, before its encoding
	// suffix.
	ExecutionPayloadEnvelopeTopicFormat = GossipProtocolAndDigest + "execution_payload"
	// ExecutionPayloadSegmentTopicFormat is the topic of segment messages, before its encoding
	// suffix. It is not a topic of the specifications.
	ExecutionPayloadSegmentTopicFormat = GossipProtocolAndDigest + "execution_payload_segment"
)

// Topic returns the full name of the topic called name under digest, with the encoding suffix.
func Topic(digest consensus.ForkDigest, name string) string {
	return fmt.Sprintf(GossipProtocolAndDigest, digest[:]) + name + EncodingSuffix
}

// MaxCompressedLen is max_compressed_len (specs/phase0/p2p-interface.md, "Maximum message
// sizes"): the worst-case snappy length of a payload of n bytes.
func MaxCompressedLen(n uint64) uint64 { return 32 + n + n/6 }

// MaxMessageSize is max_message_size(): the largest RPC frame, the worst-case compressed length of
// MAX_PAYLOAD_SIZE plus 1,024 bytes of framing, and at least 1 MiB. On mainnet it is 12,234,442.
var MaxMessageSize = int(max(MaxCompressedLen(consensus.MaxPayloadSize)+1024, 1<<20))
