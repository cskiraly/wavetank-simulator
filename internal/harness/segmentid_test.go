// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package harness

// The structured ids' codec is internal/workload's (segid.go), with its design; the cell's switch for them,
// SEGMENT_STRUCTURED_IDS, is internal/cell's (structuredids.go).

import (
	"strings"
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/clp2pinterface"
	"github.com/cskiraly/wavetank-simulator/internal/consensus"
	"github.com/cskiraly/wavetank-simulator/internal/require"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// groupIDFor recomputes a payload's group id, which the arm builders need for the prefix but
// which signedSegments keeps inside the descriptor.
func groupIDFor(t *testing.T, payload []byte, segmentSize int) []byte {
	t.Helper()
	g, err := workload.GroupID(payload, segmentSize)
	require.NoError(t, err)
	return g
}

// haveIndexOf is the HAVE bitmap's view of a structured id: the group root and the index.
func haveIndexOf(mid string) (string, uint32, bool) {
	k, ok := workload.KeyOfID(mid)
	if !ok {
		return "", 0, false
	}
	return string(k.Group[:]), k.Index, true
}

func TestSegmentIDPrefixRoundTrip(t *testing.T) {
	k := workload.SegKey{Slot: 0x0102030405060708, Index: 0xdeadbeef}
	for i := range k.BlockRoot {
		k.BlockRoot[i] = byte(i)
		k.Group[i] = byte(0xa0 + i)
	}

	t.Run("encode then parse", func(t *testing.T) {
		enc := k.Encode()
		require.Equal(t, workload.PrefixLen, len(enc))
		got, ok := workload.ParsePrefix(enc)
		require.Equal(t, true, ok)
		require.DeepEqual(t, k, got)
	})

	t.Run("id carries the prefix verbatim", func(t *testing.T) {
		mid := string(k.Encode()) + strings.Repeat("x", workload.DigestLen)
		got, ok := workload.KeyOfID(mid)
		require.Equal(t, true, ok)
		require.DeepEqual(t, k, got)
	})

	t.Run("wrong version is not a structural claim", func(t *testing.T) {
		enc := k.Encode()
		enc[workload.PrefixVersionAt] = workload.PrefixVersion + 1
		_, ok := workload.ParsePrefix(enc)
		require.Equal(t, false, ok)
	})

	t.Run("short buffer is not a structural claim", func(t *testing.T) {
		_, ok := workload.ParsePrefix(k.Encode()[:workload.PrefixLen-1])
		require.Equal(t, false, ok)
	})

	t.Run("a 20-byte content id has no structural claim", func(t *testing.T) {
		_, ok := workload.KeyOfID(strings.Repeat("z", 20))
		require.Equal(t, false, ok)
	})

	t.Run("structural key drops the slot but nothing else", func(t *testing.T) {
		other := k
		other.Slot++
		require.DeepEqual(t, k.StructuralKey(), other.StructuralKey())
		other.Index++
		require.Equal(t, false, k.StructuralKey() == other.StructuralKey())
	})
}

// TestSegmentPrefixAtFixedOffset pins the fixed-offset read against a real SSZ decode. If the
// wire type ever gains a field the offset shifts and the id function would read garbage, so this
// is the assumption's alarm rather than a restatement of it.
func TestSegmentPrefixAtFixedOffset(t *testing.T) {
	k := workload.SegKey{Slot: 42, Index: 7}
	k.BlockRoot[0] = 0x11
	k.Group[0] = 0x22
	body := workload.PrependPrefix(k, []byte("segment payload bytes"))

	var buf strings.Builder
	_, err := clp2pinterface.EncodeGossip(&buf, &consensus.ExecutionPayloadSegment{Segment: body})
	require.NoError(t, err)
	wire := []byte(buf.String())

	t.Run("fixed-offset read", func(t *testing.T) {
		got, ok := workload.PrefixFromGossip(wire)
		require.Equal(t, true, ok)
		require.DeepEqual(t, k, got)
	})

	t.Run("agrees with a full decode", func(t *testing.T) {
		var msg consensus.ExecutionPayloadSegment
		require.NoError(t, clp2pinterface.DecodeGossip(wire, &msg))
		got, ok := workload.ParsePrefix(msg.Segment)
		require.Equal(t, true, ok)
		require.DeepEqual(t, k, got)
	})

	t.Run("unprefixed bytes fall through", func(t *testing.T) {
		var buf2 strings.Builder
		_, err := clp2pinterface.EncodeGossip(&buf2, &consensus.ExecutionPayloadSegment{Segment: []byte("no prefix here")})
		require.NoError(t, err)
		_, ok := workload.PrefixFromGossip([]byte(buf2.String()))
		require.Equal(t, false, ok)
	})

	// The version byte alone is not a discriminator: segments.Version is also 1 and sits at the
	// head of the canonical descriptor, so a real unprefixed segment starts with the same byte a
	// prefix does. Short synthetic bodies pass a version-only check for the wrong reason, which is
	// how the first version of this test missed it -- so use the genuine article.
	t.Run("a real unprefixed segment is not a structural claim", func(t *testing.T) {
		payload := highEntropyPayload(64<<10, 7)
		for _, tc := range []struct {
			name string
			arm  wireArm
		}{
			{"segmented", segmentedArm(t, payload, 32<<10, consensus.Slot(2048))},
			{"coded", codedArm(t, payload, 32<<10, 2, consensus.Slot(2048))},
			{"whole", wholeArm(t, payload)},
		} {
			t.Run(tc.name, func(t *testing.T) {
				for i, m := range tc.arm.msgs {
					if _, ok := workload.PrefixFromGossip(m); ok {
						t.Fatalf("message %d read as a structural claim it does not carry", i)
					}
				}
			})
		}
	})
}

// TestStructuredMsgIDDispatch checks the id function's three branches: a prefixed segment on a
// segment topic gets a structured id, the same bytes on another topic do not, and an unprefixed
// message on a segment topic falls back rather than being rejected.
func TestStructuredMsgIDDispatch(t *testing.T) {
	idFn := workload.StructuredMsgID()
	wireFor := func(t *testing.T, body []byte) []byte {
		t.Helper()
		var buf strings.Builder
		_, err := clp2pinterface.EncodeGossip(&buf, &consensus.ExecutionPayloadSegment{Segment: body})
		require.NoError(t, err)
		return []byte(buf.String())
	}

	k := workload.SegKey{Slot: 99, Index: 3}
	k.BlockRoot[31] = 0xff
	prefixed := wireFor(t, workload.PrependPrefix(k, []byte("data")))
	plain := wireFor(t, []byte("data"))

	segTopic := workload.Topic()
	idxTopic := workload.TopicIndexed(3)
	otherTopic := "/eth2/00000000/some_other_topic/ssz_snappy"

	t.Run("segment topic, prefixed", func(t *testing.T) {
		mid := idFn(&pubsubpb.Message{Data: prefixed, Topic: &segTopic})
		require.Equal(t, workload.IDLen, len(mid))
		got, ok := workload.KeyOfID(mid)
		require.Equal(t, true, ok)
		require.DeepEqual(t, k, got)
	})

	t.Run("indexed segment topic, prefixed", func(t *testing.T) {
		mid := idFn(&pubsubpb.Message{Data: prefixed, Topic: &idxTopic})
		require.Equal(t, workload.IDLen, len(mid))
	})

	t.Run("other topic keeps the inherited id", func(t *testing.T) {
		mid := idFn(&pubsubpb.Message{Data: prefixed, Topic: &otherTopic})
		require.Equal(t, 20, len(mid))
	})

	t.Run("unprefixed on a segment topic falls back", func(t *testing.T) {
		mid := idFn(&pubsubpb.Message{Data: plain, Topic: &segTopic})
		require.Equal(t, 20, len(mid))
		require.Equal(t, clp2pinterface.MessageID(&pubsubpb.Message{Data: plain, Topic: &segTopic}), mid)
	})

	t.Run("the same bytes on two indexed topics get different ids", func(t *testing.T) {
		// Seen state and the mcache are keyed by id alone, and a message is marked seen before
		// application validation -- so if a wrong-topic replay shared an id with the correct-topic
		// copy it could occupy the cache and suppress it. Topic binding is what forecloses that.
		three := workload.TopicIndexed(3)
		four := workload.TopicIndexed(4)
		a := idFn(&pubsubpb.Message{Data: prefixed, Topic: &three})
		b := idFn(&pubsubpb.Message{Data: prefixed, Topic: &four})
		require.Equal(t, false, a == b)
		ka, okA := workload.KeyOfID(a)
		kb, okB := workload.KeyOfID(b)
		require.Equal(t, true, okA && okB)
		require.DeepEqual(t, ka, kb) // identical structural claim, different digest half
	})

	t.Run("distinct content, same structural slot, distinct ids", func(t *testing.T) {
		a := idFn(&pubsubpb.Message{Data: prefixed, Topic: &segTopic})
		other := wireFor(t, workload.PrependPrefix(k, []byte("different data")))
		b := idFn(&pubsubpb.Message{Data: other, Topic: &segTopic})
		require.Equal(t, false, a == b)
		ka, _ := workload.KeyOfID(a)
		kb, _ := workload.KeyOfID(b)
		require.DeepEqual(t, ka.StructuralKey(), kb.StructuralKey())
	})
}
