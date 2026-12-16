// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package workload_test

// The payload encodings and the structured ids. This test builds every arm's message set for three payloads (one
// segment, several with a short last one, several of equal size), each without and with structured prefixes and,
// for the coded arm, under each Reed-Solomon code, and prints each set's name, count, completion threshold, byte
// totals and every message's length and md5. It prints the topics, the block roots, a group id, the coded chunk
// bounds, and the structured id of one message of each kind with what parses out of it. It compares the result with
// testdata/workload/encodings.golden, byte for byte. It was written before the encodings and the ids moved out of the
// harness, and it pins what they gave before the move.
//
// go test -run '^TestWorkloadGolden' ./internal/workload -update-goldens writes the file afresh.

import (
	"crypto/md5"
	"fmt"
	"strings"
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/consensus"
	"github.com/cskiraly/wavetank-simulator/internal/golden"
	"github.com/cskiraly/wavetank-simulator/internal/segments"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
)

func TestWorkloadGoldenEncodings(t *testing.T) {
	t.Setenv("SEGMENT_STRUCTURED_IDS", "")
	t.Setenv("SEGMENT_RS_CODE", "")
	var b strings.Builder
	arm := func(label string, a cell.WireArm) {
		fmt.Fprintf(&b, "%s: %s, %d messages, complete at %d, total %d, max %d\n",
			label, a.Name, len(a.Msgs), a.CompleteAt(), a.Total, a.Max)
		for i, m := range a.Msgs {
			if a.Known[trace.DigestOf(m)] != i {
				t.Fatalf("%s: message %d is known as %d", label, i, a.Known[trace.DigestOf(m)])
			}
			fmt.Fprintf(&b, "  %d: %d B, md5 %x\n", i, len(m), md5.Sum(m))
		}
	}
	id := func(label, topic string, data []byte) {
		mid := workload.StructuredMsgID()(&pubsubpb.Message{Data: data, Topic: &topic})
		fmt.Fprintf(&b, "%s: id %d B, md5 %x", label, len(mid), md5.Sum([]byte(mid)))
		if k, ok := workload.KeyOfID(mid); ok {
			fmt.Fprintf(&b, "; slot %d, root %x, group %x, index %d", k.Slot, k.BlockRoot[:4], k.Group[:4], k.Index)
		}
		b.WriteString("\n")
	}

	fmt.Fprintf(&b, "topic: %s\n", workload.Topic())
	fmt.Fprintf(&b, "topic 0: %s\ntopic 7: %s\n", workload.TopicIndexed(0), workload.TopicIndexed(7))
	for _, s := range []consensus.Slot{0, 7} {
		fmt.Fprintf(&b, "block root of slot %d: %x\n", s, workload.CellBlockRoot(s))
	}
	for _, c := range []uint8{segments.VersionCoded, segments.VersionCodedLeopard, segments.VersionCodedLeopard8} {
		fmt.Fprintf(&b, "chunk bound of code %d: %d\n", c, workload.RSCodeMaxChunks(c))
	}
	blob, err := workload.RawBlob("abc").MarshalSSZ()
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintf(&b, "raw blob: size %d, bytes %x\n", workload.RawBlob("abc").SizeSSZ(), blob)

	const slot = consensus.Slot(7)
	for _, p := range []struct{ n, size int }{{1000, 16384}, {50000, 16384}, {65536, 16384}} {
		payload := cell.DeterministicPayload(p.n)
		// Parity K, as the check's coded cells take it (SEGMENT_PARITY = K): the Leopard codes take K to 3K.
		parity := (p.n + p.size - 1) / p.size
		fmt.Fprintf(&b, "== payload %d B, segments of %d B, parity %d\n", p.n, p.size, parity)
		fmt.Fprintf(&b, "group id: %x\n", groupIDFor(t, payload, p.size))
		whole := cell.WholeArm(t, payload)
		arm("whole", whole)
		segs := cell.SignedSegments(t, slot, 3, payload, p.size)
		for i, s := range segs {
			fmt.Fprintf(&b, "signed segment %d: %d B, md5 %x\n", i, len(s.Segment), md5.Sum(s.Segment))
		}
		for _, prefix := range []bool{false, true} {
			seg := cell.SegmentedArmPrefixed(t, payload, p.size, slot, prefix)
			arm(fmt.Sprintf("segmented, prefix %v", prefix), seg)
			for _, code := range []string{"", "gf8", "leo8", "leo16"} {
				t.Setenv("SEGMENT_RS_CODE", code)
				arm(fmt.Sprintf("coded %q, prefix %v", code, prefix), cell.CodedArmPrefixed(t, payload, p.size, parity, slot, prefix))
			}
			t.Setenv("SEGMENT_RS_CODE", "")
		}
		for _, ids := range []string{"", "1"} {
			t.Setenv("SEGMENT_STRUCTURED_IDS", ids)
			arm(fmt.Sprintf("segmentedArm, SEGMENT_STRUCTURED_IDS=%q", ids), cell.SegmentedArm(t, payload, p.size, slot))
			arm(fmt.Sprintf("codedArm, SEGMENT_STRUCTURED_IDS=%q", ids), cell.CodedArm(t, payload, p.size, parity, slot))
		}
		t.Setenv("SEGMENT_STRUCTURED_IDS", "")
		pre := cell.SegmentedArmPrefixed(t, payload, p.size, slot, true)
		last := len(pre.Msgs) - 1
		id("structured id, segment topic, prefixed last", workload.Topic(), pre.Msgs[last])
		id("structured id, topic 1, prefixed first", workload.TopicIndexed(1), pre.Msgs[0])
		id("structured id, other topic, prefixed first", "/other", pre.Msgs[0])
		id("structured id, segment topic, unprefixed first", workload.Topic(), cell.SegmentedArmPrefixed(t, payload, p.size, slot, false).Msgs[0])
		id("structured id, segment topic, whole", workload.Topic(), whole.Msgs[0])
		k, ok := workload.PrefixFromGossip(pre.Msgs[last])
		fmt.Fprintf(&b, "prefix from gossip, prefixed last: %v, index %d, structural slot %d\n", ok, k.Index, k.StructuralKey().Slot)
		_, ok = workload.PrefixFromGossip(whole.Msgs[0])
		fmt.Fprintf(&b, "prefix from gossip, whole: %v\n", ok)
	}

	k := workload.SegKey{Slot: 9, BlockRoot: workload.CellBlockRoot(9), Group: [32]byte{1, 2, 3}, Index: 5}
	enc := k.Encode()
	got, ok := workload.ParsePrefix(enc)
	sk := k.StructuralKey()
	fmt.Fprintf(&b, "prefix of slot %d, index %d (structural slot %d, index %d): %d B, md5 %x; parses back %v, equal %v\n",
		k.Slot, k.Index, sk.Slot, sk.Index, len(enc), md5.Sum(enc), ok, got == k)
	_, ok = workload.ParsePrefix(enc[:len(enc)-1])
	fmt.Fprintf(&b, "prefix one byte short parses: %v\n", ok)
	bad := append([]byte(nil), enc...)
	bad[0] = 'X'
	_, ok = workload.ParsePrefix(bad)
	fmt.Fprintf(&b, "prefix with a wrong magic parses: %v\n", ok)
	withBody := workload.PrependPrefix(k, []byte("body"))
	fmt.Fprintf(&b, "prefixed body: %d B, md5 %x\n", len(withBody), md5.Sum(withBody))
	golden.Check(t, "workload", "encodings", b.String())
}
