// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

// These tests check sg.go's code; the helper here serves only them.

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/wire"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/sukunrt/go-waggle/pb"
)

// TestSmallSGRecords is SMSG_SG_KINDS's records on a hand-made workload of two nodes and two messages, a vote (kind 0)
// and a payload of three chunks with K 2 (kind 1), published by node 1:
//   - node 0's EvCompleted of the payload's group writes its arrival once, at the event's time; another event, or a
//     group not of the cell, writes nothing;
//   - pubsub's delivery of a payload frame is counted and writes no arrival, while a vote's frame arrives as before;
//   - a chunk read adds its data to the payload's bytes received, once per read, and a repeat is a duplicate;
//   - the publisher's pushes and answers of its own group are its own sends, a relay's are not, and every write adds
//     its data to the kind's bytes queued;
//   - the type's N, K and slot are the message's, and its decode rebuilds the chunk the node lacks, and fails below K.
func TestSmallSGRecords(t *testing.T) {
	g := seacast.NewGroupID(seacast.TypePayload, [32]byte{7}, 0)
	other := seacast.NewGroupID(seacast.TypePayload, [32]byte{8}, 0)
	cs := make([]seacast.Chunk, 3)
	for i := range cs {
		cs[i] = seacast.Chunk{Group: g, Index: uint32(i), Data: []byte{byte(i), 1, 2}} // lint:ignore uintcast -- i < 3.
	}
	vote, payFrame := []byte("vote frame"), []byte("payload frame 0")
	w := smallWorkload{perSlot: 2, kind: []int{0, 1}, need: []int{1, 2}, pub: []int{0, 1},
		kinds: []smallKind{{spec: smallKindSpec{name: "votes"}}, {spec: smallKindSpec{name: "payload"}, sg: true}},
		index: map[trace.Digest]int32{trace.DigestOf(vote): 0, trace.DigestOf(payFrame): 1}, frameMsg: []int32{0, 1}, frames: 2,
		msgs: [][][]byte{{vote}, {payFrame}}}
	rec := smallRecords{arr: [][]atomic.Int64{make([]atomic.Int64, 2), make([]atomic.Int64, 2)},
		push: make([]atomic.Int32, 2), later: make([]atomic.Int32, 2)}
	own := []*smallTracer{newSmallTracer(&w, rec.arr[0]), newSmallTracer(&w, rec.arr[1])}
	sg := &smallSG{w: &w, rec: &rec, own: own, tracers: []*trace.RecordingTracer{trace.NewRecordingTracer(), trace.NewRecordingTracer()}, n: 2,
		types: []seacast.TypeID{seacast.TypePayload}, chunks: [][]seacast.Chunk{nil, cs}, groupOf: map[seacast.GroupID]int{g: 1},
		seen: []map[cell.SeacastGoChunkKey]bool{{}, {}}, first: [][]atomic.Int64{make([]atomic.Int64, 2), make([]atomic.Int64, 2)}}
	for i := range own {
		own[i].sgRouted = &sg.routerPath
	}

	sg.event(0, seacast.NodeEvent{Kind: seacast.EventGroup, Event: seacast.EvCompleted, Group: other})
	sg.event(0, seacast.NodeEvent{Kind: seacast.EventGroup, Event: seacast.EvCompleted + 1, Group: g})
	if a := rec.arr[0][1].Load(); a != 0 {
		t.Fatalf("an event other than the group's completion wrote an arrival: %d", a)
	}
	sg.event(0, seacast.NodeEvent{Kind: seacast.EventGroup, Event: seacast.EvCompleted, Group: g})
	first := rec.arr[0][1].Load()
	if first == 0 {
		t.Fatal("node 0's completion of the payload's group wrote no arrival")
	}
	rec.arr[0][1].Store(first - 1) // a second completion must not move it
	sg.event(0, seacast.NodeEvent{Kind: seacast.EventGroup, Event: seacast.EvCompleted, Group: g})
	if got := rec.arr[0][1].Load(); got != first-1 {
		t.Errorf("a second completion moved the arrival to %d", got)
	}

	own[1].DeliverMessage(&pubsub.Message{Message: &pubsubpb.Message{Data: payFrame}})
	if rec.arr[1][1].Load() != 0 || sg.routerPath.Load() != 1 {
		t.Errorf("pubsub's delivery of a payload frame: arrival %d, counted %d; want 0 and 1", rec.arr[1][1].Load(), sg.routerPath.Load())
	}
	own[1].DeliverMessage(&pubsub.Message{Message: &pubsubpb.Message{Data: vote}})
	if rec.arr[1][0].Load() == 0 {
		t.Error("a vote's delivery wrote no arrival")
	}

	op := &pb.ObjectPieces{Pieces: cs[0].Data}
	sg.read(0, "", cs[0], op)
	firstRead := sg.first[0][1].Load()
	sg.read(0, "", cs[0], op)
	sg.read(0, "", wire.Want{Group: g}, &pb.ObjectPieces{PiecesMetadata: []byte{5, 1, 2}})
	if firstRead == 0 || sg.first[0][1].Load() != firstRead || sg.first[1][1].Load() != 0 || sg.first[0][0].Load() != 0 {
		t.Errorf("first chunks: node 0's %d, then %d after a second read; node 1's %d, the vote's %d; want one time, kept, and 0, 0",
			firstRead, sg.first[0][1].Load(), sg.first[1][1].Load(), sg.first[0][0].Load())
	}
	if got := own[0].rxKind[1].Load(); got != 6 || sg.dups.Load() != 1 || sg.chunksRead.Load() != 2 || sg.ctrl.Load() != 1 {
		t.Errorf("reads: payload bytes received %d, duplicates %d, chunks %d, control %d; want 6, 1, 2, 1", got, sg.dups.Load(), sg.chunksRead.Load(), sg.ctrl.Load())
	}

	writes := []driver.WrittenChunk{{Group: g, Index: 0, Marks: seacast.MarkPush, Bytes: 3}, {Group: g, Index: 1, Marks: seacast.MarkSolicited, Bytes: 3},
		{Group: g, Index: 2, Marks: seacast.MarkPush | seacast.MarkRepair, Bytes: 3}, {Group: other, Index: 0, Marks: seacast.MarkPush, Bytes: 5}}
	sg.wrote(1, "", writes) // the publisher
	sg.wrote(0, "", writes[:1])
	if p, l := rec.push[1].Load(), rec.later[1].Load(); p != 1 || l != 1 {
		t.Errorf("own sends: pushes %d, answers %d; want 1 and 1 (a repair and a relay's push are not own sends)", p, l)
	}
	if q0, q1 := own[0].txKind[1].Load(), own[1].txKind[1].Load(); q0 != 3 || q1 != 9 || sg.sent.Load() != 17 {
		t.Errorf("bytes queued: node 0 %d, node 1 %d, all %d; want 3, 9 and 17", q0, q1, sg.sent.Load())
	}

	ty := &smallSGType{sg: sg}
	if n, k, s, ok := ty.IndexCount(g), ty.Threshold(g), uint64(0), false; n != 3 || k != 2 {
		t.Errorf("N %d, K %d; want 3 and 2", n, k)
	} else if s, ok = ty.SlotOf(g); !ok || s != 1 {
		t.Errorf("slot %d (%v); want 1", s, ok)
	}
	if _, ok := ty.SlotOf(other); ok {
		t.Error("a group not of the cell has a slot")
	}
	res := ty.Decode(g, []seacast.IndexedChunk{{Index: 0, Chunk: cs[0]}, {Index: 2, Chunk: cs[2]}})()
	if res.Status != seacast.DecodeDone || len(res.Cells) != 1 || res.Cells[0].Index != 1 || res.Payload != 1 {
		t.Errorf("decode at K: status %v, cells %v, payload %v; want done, chunk 1, message 1", res.Status, res.Cells, res.Payload)
	}
	if res := ty.Decode(g, []seacast.IndexedChunk{{Index: 0, Chunk: cs[0]}})(); res.Status != seacast.DecodeFailed {
		t.Errorf("decode below K: status %v, want failed", res.Status)
	}
}

// TestSmallSGPayloadLike is the block's attached type on a chunk of type 16 made by hand, and the payload-timeliness
// votes' on one of type 17:
//   - Write gives no attachment, and as pieces the payload's chunk of the same group key, after its kind byte;
//   - Read of those pieces gives the chunk back, under the group it was read for;
//   - an attachment, pieces that don't decode, and a group of another key are violations;
//   - ChunkID differs from the payload chunk's, and is the same on each call.
func TestSmallSGPayloadLike(t *testing.T) {
	for _, ty := range []seacast.TypeID{smallSGTypeBlock, smallSGTypePTC, smallSGTypeAggregate, smallSGTypeVote} {
		t.Run(fmt.Sprintf("type %d", ty), func(t *testing.T) { testSmallSGPayloadLike(t, ty) })
	}
}

// testSmallSGPayloadLike is TestSmallSGPayloadLike for one payload-like type.
func testSmallSGPayloadLike(t *testing.T, ty seacast.TypeID) {
	a := smallSGPayloadLike{t: ty}
	g := seacast.NewGroupID(ty, [32]byte{0xb1, 7}, 0)
	c := seacast.Chunk{Group: g, Index: 3, Context: bytes.Repeat([]byte{1}, wire.PayloadContextLen),
		Header: bytes.Repeat([]byte{2}, wire.DescriptorLen), Proof: bytes.Repeat([]byte{3}, 64), Data: bytes.Repeat([]byte{4}, 100)}
	att, pieces, ok := a.Write("", c)
	enc, err := wire.Encode(asPayload(c))
	if err != nil {
		t.Fatal(err)
	}
	if !ok || len(att) != 0 || !bytes.Equal(pieces, enc[1:]) || enc[0] != byte(wire.KindPayloadChunk) {
		t.Fatalf("Write: ok %v, attachment %d B, pieces %d B; want the payload chunk's %d B after its kind byte", ok, len(att), len(pieces), len(enc)-1)
	}
	got, admit, err := a.Read("", g, nil, pieces)
	if err != nil || !admit || !reflect.DeepEqual(got, c) {
		t.Errorf("Read: %+v, admit %v, %v; want the chunk written", got, admit, err)
	}
	other := seacast.NewGroupID(ty, [32]byte{0xb1, 8}, 0)
	for name, f := range map[string]func() error{
		"an attachment":          func() error { _, _, err := a.Read("", g, []byte{1}, pieces); return err },
		"pieces cut short":       func() error { _, _, err := a.Read("", g, nil, pieces[:len(pieces)/2]); return err },
		"a group of another key": func() error { _, _, err := a.Read("", other, nil, pieces); return err },
	} {
		if err := f(); !errors.Is(err, wire.ErrViolation) {
			t.Errorf("Read with %s: %v, want a violation", name, err)
		}
	}
	id, err := a.ChunkID(c)
	pid, perr := wire.ChunkID(asPayload(c))
	again, _ := a.ChunkID(c)
	if err != nil || perr != nil || id == pid || id != again {
		t.Errorf("ChunkID %x (%v), again %x; the payload chunk's %x (%v): want one id, not the payload's", id, err, again, pid, perr)
	}
}

// TestSmallSGFirstFill is the known-answer test of the first-chunk record: smallSGFirstFill leaves out the
// publisher's pairs, the pairs with no first chunk, a message not released and the nodes outside in, and gives each
// pair's first chunk from the release and its completion from the first chunk.
func TestSmallSGFirstFill(t *testing.T) {
	first := make([][]atomic.Int64, 3)
	arr := make([][]atomic.Int64, 3)
	for i := range first {
		first[i], arr[i] = make([]atomic.Int64, 2), make([]atomic.Int64, 2)
	}
	pub := make([]atomic.Int64, 2)
	pubOf := []int{0, 1}
	pub[0].Store(1000) // message 0, published by node 0; message 1 never released
	first[0][0].Store(1000)
	arr[0][0].Store(1000) // the publisher's own pair: left out
	first[1][0].Store(1500)
	arr[1][0].Store(2500)   // node 1: first 500 after the release, complete 1000 after its first chunk
	first[2][0].Store(1200) // node 2: first 200 after the release, never complete
	first[2][1].Store(3000) // message 1: not released, left out
	arr[2][1].Store(4000)
	all := func(int) bool { return true }
	firsts, fills := smallSGFirstFill(first, arr, pub, pubOf, []int{0, 1}, all)
	if want := []time.Duration{500, 200}; !reflect.DeepEqual(firsts, want) {
		t.Errorf("firsts %v, want %v", firsts, want)
	}
	if want := []time.Duration{1000}; !reflect.DeepEqual(fills, want) {
		t.Errorf("fills %v, want %v", fills, want)
	}
	firsts, fills = smallSGFirstFill(first, arr, pub, pubOf, []int{0, 1}, func(i int) bool { return i == 2 })
	if want := []time.Duration{200}; !reflect.DeepEqual(firsts, want) || len(fills) != 0 {
		t.Errorf("node 2 only: firsts %v fills %v, want %v and none", firsts, fills, want)
	}
	first[2][0].Store(0)
	firsts, _ = smallSGFirstFill(first, arr, pub, pubOf, []int{0}, func(i int) bool { return i == 2 })
	if len(firsts) != 0 {
		t.Errorf("a node with no first chunk: firsts %v, want none", firsts)
	}
}
