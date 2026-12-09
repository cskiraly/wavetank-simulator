// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

// The tests of the instruments that the move added (the derived push/answer split and its bound B, and the ledger's
// refused asks). In the harness they sat behind the build tag wavetankunit, so that the binary the move's check
// builds carried the simulator's tests and no others; here they are the package's own tests.

package trace

import (
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/require"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/protobuf/proto"
)

// splitFrames is an RPC carrying one frame per id, each frame's data its id.
func splitFrames(ids ...string) *pubsub.RPC {
	topic := "t"
	rpc := &pubsub.RPC{}
	for _, id := range ids {
		rpc.Publish = append(rpc.Publish, &pb.Message{Topic: &topic, Data: []byte(id)})
	}
	return rpc
}

// splitAsk is an RPC carrying one IWANT for ids.
func splitAsk(ids ...string) *pubsub.RPC {
	return &pubsub.RPC{RPC: pb.RPC{Control: &pb.ControlMessage{Iwant: []*pb.ControlIWant{{MessageIDs: ids}}}}}
}

// TestSplitBound drives one node's instruments through the orders the split's bound B tells apart: an answer queued
// while the router handles the IWANT, a push that an IWANT crosses before its write, a push queued in a later step
// than the ask, a write that the writer finishes before SendRPC sees it, and a push to a peer that never asked. The
// IWANTs come through the hooked path (asksLeft), whose state is the unhooked path's (RecvRPC) without the RPC's
// sender, which a test cannot set.
func TestSplitBound(t *testing.T) {
	in := &Instruments{id: func(m *pb.Message) string { return string(m.Data) }, hooked: true}
	p, q := peer.ID("p"), peer.ID("q")
	asks := func(from peer.ID, ids ...string) {
		in.RecvRPC(&pubsub.RPC{}) // a new step
		in.AsksLeft(from, splitAsk(ids...).GetControl().GetIwant())
	}
	stat := func() UploadStat { return in.up.s }

	// An answer: queued while the router handles p's IWANT for a.
	asks(p, "a")
	a := splitFrames("a")
	in.SendRPC(a, p)
	in.SendRPCCompleted(a, p, 0)
	require.Equal(t, int64(1), stat().AnswerFrames)
	require.Equal(t, int64(0), stat().BoundFrames)

	// A crossing push: b queued to p unasked, then p's IWANT for b arrives before the write, and the router answers
	// it too. The push's write counts as an answer and joins B; the answer does not.
	in.Beat()
	b := splitFrames("b")
	in.SendRPC(b, p)
	asks(p, "b")
	b2 := splitFrames("b")
	in.SendRPC(b2, p)
	in.SendRPCCompleted(b, p, 0)
	in.SendRPCCompleted(b2, p, 0)
	require.Equal(t, int64(3), stat().AnswerFrames)
	require.Equal(t, int64(1), stat().BoundFrames)
	require.Equal(t, fieldSize(proto.Size(b.Publish[0])), stat().BoundBytes)

	// A push queued in a later step than the ask, written by the writer before SendRPC saw it: an answer by the
	// derivation, and B's.
	asks(p, "c")
	in.Beat()
	c := splitFrames("c")
	in.SendRPCCompleted(c, p, 0)
	in.SendRPC(c, p)
	require.Equal(t, int64(4), stat().AnswerFrames)
	require.Equal(t, int64(2), stat().BoundFrames)

	// An answer written before SendRPC saw it: not B's.
	asks(p, "d")
	d := splitFrames("d")
	in.SendRPCCompleted(d, p, 0)
	in.SendRPC(d, p)
	require.Equal(t, int64(5), stat().AnswerFrames)
	require.Equal(t, int64(2), stat().BoundFrames)

	// A push to q while p's IWANT for e is being handled: q never asked, so it is a push, and not B's.
	asks(p, "e")
	e := splitFrames("e")
	in.SendRPC(e, q)
	in.SendRPCCompleted(e, q, 0)
	require.Equal(t, int64(1), stat().PushFrames)
	require.Equal(t, int64(2), stat().BoundFrames)

	// Every written RPC left the map.
	require.Equal(t, 0, len(in.queued))
}

// TestDroppedAskThenAskedAgain checks that an ask whose RPC the queue refused is recorded once, as dropped, and that
// a later IWANT for the same id is a second ask: the router never sends a refused RPC's IWANTs again (pushControl).
func TestDroppedAskThenAskedAgain(t *testing.T) {
	in := &Instruments{id: func(m *pb.Message) string { return string(m.Data) }, ledger: map[string]*RequestRecord{}}
	p := peer.ID("p")
	in.DropRPC(splitAsk("x"), p)
	in.SendRPC(splitAsk("x"), p)
	r := in.ledger["x"]
	require.NotNil(t, r)
	require.Equal(t, 2, len(r.Asks))
	require.Equal(t, true, r.Asks[0].Dropped)
	require.Equal(t, false, r.Asks[1].Dropped)
}
