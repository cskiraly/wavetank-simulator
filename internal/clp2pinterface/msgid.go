// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package clp2pinterface

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"strings"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/cskiraly/wavetank-simulator/internal/consensus"
)

// Message ids. A topic's fork digest chooses the procedure: on the genesis (phase 0) digest, the
// one of specs/phase0/p2p-interface.md, the SHA-256 of a domain and the data; on the digest of
// Altair or a later fork, the one of specs/altair/p2p-interface.md, which adds the topic and its
// length. The domain says whether the data has a valid snappy decompression, and the hash covers the
// decompressed data when it has one, the raw data when not.
//
// The specifications leave open what a topic whose digest is none of the chain's gets. Here, as in
// the client the replacements are checked against, every message on such a topic (or on one with no
// digest at all) gets the same id: "invalid" followed by zero bytes, 20 bytes in all, so that the
// second message on such a topic is a duplicate of the first.

var (
	// MessageDomainInvalidSnappy and MessageDomainValidSnappy are the 4-byte domains of the two
	// cases (specs/phase0/p2p-interface.md, "Configuration").
	MessageDomainInvalidSnappy = [4]byte{0x00, 0x00, 0x00, 0x00}
	MessageDomainValidSnappy   = [4]byte{0x01, 0x00, 0x00, 0x00}
)

// messageIDLength is a message id's length.
const messageIDLength = 20

// unknownDigestID is the id of every message on a topic whose digest is unknown.
var unknownDigestID = string(append([]byte("invalid"), make([]byte, messageIDLength-len("invalid"))...))

// knownDigests maps each fork digest mainnet has had, at each fork's epoch and at each epoch of its
// blob schedule, to whether it is the genesis (phase 0) digest.
var knownDigests = func() map[consensus.ForkDigest]bool {
	epochs := []consensus.Epoch{0, consensus.AltairForkEpoch, consensus.BellatrixForkEpoch, consensus.CapellaForkEpoch,
		consensus.DenebForkEpoch, consensus.ElectraForkEpoch, consensus.FuluForkEpoch}
	for _, p := range consensus.MainnetBlobSchedule {
		epochs = append(epochs, p.Epoch)
	}
	m := make(map[consensus.ForkDigest]bool, len(epochs))
	for _, e := range epochs {
		m[consensus.ComputeForkDigest(consensus.MainnetGenesisValidatorsRoot, e)] = e < consensus.AltairForkEpoch
	}
	return m
}()

// MessageID returns the id of a gossipsub message: a function for pubsub.WithMessageIdFn.
func MessageID(m *pb.Message) string {
	return messageID(m.GetTopic(), m.GetData())
}

func messageID(topic string, data []byte) string {
	digest, ok := topicDigest(topic)
	if !ok {
		return unknownDigestID
	}
	phase0, known := knownDigests[digest]
	if !known {
		return unknownDigestID
	}
	domain, payload := MessageDomainInvalidSnappy, data
	if d, err := DecodeSnappy(data, consensus.MaxPayloadSize); err == nil {
		domain, payload = MessageDomainValidSnappy, d
	}
	h := sha256.New()
	h.Write(domain[:])
	if !phase0 {
		var n [8]byte
		binary.LittleEndian.PutUint64(n[:], uint64(len(topic)))
		h.Write(n[:])
		h.Write([]byte(topic))
	}
	h.Write(payload)
	return string(h.Sum(nil)[:messageIDLength])
}

// topicDigest reads the fork digest from a topic name of the form /eth2/ForkDigestValue/...
func topicDigest(topic string) (consensus.ForkDigest, bool) {
	var d consensus.ForkDigest
	rest, ok := strings.CutPrefix(topic, "/eth2/")
	if !ok {
		return d, false
	}
	value, _, ok := strings.Cut(rest, "/")
	if !ok || len(value) != 2*len(d) {
		return d, false
	}
	if _, err := hex.Decode(d[:], []byte(value)); err != nil {
		return d, false
	}
	return d, true
}
