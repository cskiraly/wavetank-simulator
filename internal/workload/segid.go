// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package workload

// Structured segment message ids.
//
// Today's ids are content hashes, so an announcement does not say which block would authorize
// the message it advertises. That is what stops a receiver from declining to request what it
// cannot yet authenticate. The message-id function is application-installed and both ends here
// are ours, so the convention can be adopted unilaterally in simulation: nothing about measuring
// the gated-pull design needs a spec change first.
//
// The id is a hybrid, not a bare structural key: gossipsub deduplicates by id, so a purely
// structural id would let one bad first arrival poison that id for every later honest copy.
//
//	prefix (81 B) || inherited 20-byte id = 101-byte id
//
// The same 81-byte prefix rides at the front of the opaque segment bytes, so every receiver derives
// the id from the wire rather than from a side table. The digest half is the consensus specs'
// message id (clp2pinterface.MessageID) rather than a fresh hash, which is what keeps the id bound to the
// *decompressed* data and to the topic. A cell uses these ids only when it enables structured ids
// (SEGMENT_STRUCTURED_IDS); otherwise its message id is clp2pinterface.MessageID alone.

import (
	"crypto/sha256"
	"encoding/binary"
	"strings"

	"github.com/cskiraly/wavetank-simulator/internal/clp2pinterface"
	"github.com/cskiraly/wavetank-simulator/internal/consensus"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// Prefix layout, little-endian throughout.
//
// The magic is load-bearing rather than decorative. Without it the version byte alone is not a
// discriminator: an ordinary unprefixed SegmentMessage also begins with 0x01, because that is
// segments.Version at the head of the canonical descriptor -- so every long unprefixed segment
// would be misread as a structural claim with garbage fields. In production the right answer is not
// a magic at all but explicit fields on an outer SSZ container; this prefix is the simulator's
// stand-in, which lets the opaque byte field carry a claim without a proto change.
const (
	segIDMagic      = "SGID"
	PrefixVersion   = 1
	segIDMagicAt    = 0
	PrefixVersionAt = 4
	segIDSlotAt     = 5
	segIDRootAt     = 13
	segIDGroupAt    = 45
	segIDIndexAt    = 77
	PrefixLen       = 81
	DigestLen       = 20 // the inherited id width, kept as the digest half
	IDLen           = PrefixLen + DigestLen
)

// SegKey is the structural half of a segment id: what the message claims to be, as opposed to
// what its bytes hash to.
type SegKey struct {
	Slot      uint64
	BlockRoot [32]byte
	Group     [32]byte
	Index     uint32
}

// structuralKey identifies the (block, group, index) slot a message claims to fill, ignoring its
// content digest. Aggregate caps key on this: without it an attacker announces unlimited
// content-hash variants of one slot and walks past every per-id cap.
func (k SegKey) StructuralKey() SegKey {
	k.Slot = 0
	return k
}

func (k SegKey) Encode() []byte {
	b := make([]byte, PrefixLen)
	copy(b[segIDMagicAt:], segIDMagic)
	b[PrefixVersionAt] = PrefixVersion
	binary.LittleEndian.PutUint64(b[segIDSlotAt:], k.Slot)
	copy(b[segIDRootAt:], k.BlockRoot[:])
	copy(b[segIDGroupAt:], k.Group[:])
	binary.LittleEndian.PutUint32(b[segIDIndexAt:], k.Index)
	return b
}

// ParsePrefix decodes a prefix. The malformed branch is explicit: a wrong version or a short
// buffer is not an error to propagate but a message that simply has no structural claim, and it
// must fall back to a content-hash id rather than being dropped.
func ParsePrefix(b []byte) (SegKey, bool) {
	if len(b) < PrefixLen || string(b[segIDMagicAt:PrefixVersionAt]) != segIDMagic ||
		b[PrefixVersionAt] != PrefixVersion {
		return SegKey{}, false
	}
	var k SegKey
	k.Slot = binary.LittleEndian.Uint64(b[segIDSlotAt:])
	copy(k.BlockRoot[:], b[segIDRootAt:segIDGroupAt])
	copy(k.Group[:], b[segIDGroupAt:segIDIndexAt])
	k.Index = binary.LittleEndian.Uint32(b[segIDIndexAt:])
	return k, true
}

// KeyOfID recovers the structural claim from a message id produced by StructuredMsgID.
func KeyOfID(mid string) (SegKey, bool) {
	if len(mid) != IDLen {
		return SegKey{}, false
	}
	return ParsePrefix([]byte(mid[:PrefixLen]))
}

// PrependPrefix puts the prefix in front of the opaque segment bytes so the id is derivable
// from the wire. Returns a fresh slice; the caller's buffer is untouched.
func PrependPrefix(k SegKey, segment []byte) []byte {
	out := make([]byte, 0, PrefixLen+len(segment))
	out = append(out, k.Encode()...)
	return append(out, segment...)
}

// SSZBytesFieldOffset is the SSZ offset a single variable-size `bytes` field carries: a
// four-byte offset pointing just past itself. ExecutionPayloadSegment is exactly that shape, so
// the prefix sits at a fixed position and the id function can read it without unmarshalling the
// 32 KiB segment body. TestSegmentPrefixAtFixedOffset pins the assumption against a real decode.
const SSZBytesFieldOffset = 4

// PrefixFromGossip extracts the structural prefix from an encoded gossip message body.
func PrefixFromGossip(data []byte) (SegKey, bool) {
	decoded, err := clp2pinterface.DecodeSnappy(data, consensus.MaxPayloadSize)
	if err != nil {
		return SegKey{}, false
	}
	if len(decoded) < SSZBytesFieldOffset+PrefixLen {
		return SegKey{}, false
	}
	if binary.LittleEndian.Uint32(decoded[:SSZBytesFieldOffset]) != SSZBytesFieldOffset {
		return SegKey{}, false
	}
	return ParsePrefix(decoded[SSZBytesFieldOffset:])
}

// StructuredMsgID is the message-id function for a cell running structured ids: a 101-byte
// self-describing id on the segment topics, the 20-byte clp2pinterface.MessageID everywhere else
// (background traffic included, which is why the topic is checked as well as the payload).
func StructuredMsgID() func(*pubsubpb.Message) string {
	segPrefix := Topic()
	return func(pmsg *pubsubpb.Message) string {
		if pmsg == nil || pmsg.Data == nil || pmsg.Topic == nil {
			return clp2pinterface.MessageID(pmsg)
		}
		if !strings.HasPrefix(*pmsg.Topic, segPrefix) {
			return clp2pinterface.MessageID(pmsg)
		}
		k, ok := PrefixFromGossip(pmsg.Data)
		if !ok {
			return clp2pinterface.MessageID(pmsg)
		}
		// The digest half is the inherited id itself, not a hash of the wire bytes. Two things
		// hang on that. It is computed over the *decompressed* data, so the several valid snappy
		// encodings of one object cannot become several ids and slip past deduplication; and it is
		// domain-separated over the topic, so the same bytes replayed on another indexed segment
		// topic get a different id -- otherwise a wrong-topic replay could occupy the seen cache
		// and suppress the correct-topic copy, since seen state and the mcache are keyed by id
		// alone. Cost: pmsg.Data is decompressed twice, once here and once inside MessageID.
		id := make([]byte, 0, IDLen)
		id = append(id, k.Encode()...)
		return string(append(id, clp2pinterface.MessageID(pmsg)...))
	}
}

// CellBlockRoot is the beacon block root a cell's segments claim to be authorized by.
//
// Derived from the slot rather than from a real block, and the two-publisher driver carries this
// value *in* the block it publishes so that authority is granted for exactly the root the segments
// name. That keeps the root real to the experiment -- a node opens the root it received, not "the
// root", which is what makes competing-fork and hostile-root behaviour expressible at all -- while
// keeping the simulator free of block SSZ.
func CellBlockRoot(slot consensus.Slot) [32]byte {
	var b [40]byte
	copy(b[:], "SEGMENT_CELL_BLOCK_ROOT_V1")
	binary.LittleEndian.PutUint64(b[32:], uint64(slot))
	return sha256.Sum256(b[:])
}

// PutPrefixes puts a structural prefix on every segment of a group, in place.
//
// EncodeSegments and EncodeCoded call it when their prefix flag is set. A cell sets the flag when
// it enables structured ids, so a cell without them keeps its exact wire bytes and its measured
// byte totals; the small-message kinds on seacast-go (SMSG_SG_KINDS) set it whatever the ids, since
// seacast-go reads a chunk's group from it, even beside the whole arm, whose messages keep the
// consensus specs' message ids. Each segment grows by the prefix, PrefixLen = 81 B -- 0.25% of a
// 32 KiB segment, but it is real wire cost and lands in the arm's byte accounting.
func PutPrefixes(msgs []*consensus.ExecutionPayloadSegment, slot consensus.Slot, group []byte) {
	root := CellBlockRoot(slot)
	var g [32]byte
	copy(g[:], group)
	for i, m := range msgs {
		k := SegKey{Slot: uint64(slot), BlockRoot: root, Group: g, Index: uint32(i)} // lint:ignore uintcast -- bounded by MaxSegments.
		m.Segment = PrependPrefix(k, m.Segment)
	}
}
