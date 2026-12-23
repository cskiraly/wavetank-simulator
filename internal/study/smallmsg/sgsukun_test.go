// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

// These tests check sgsukun.go's and sgsukunstop.go's code; the helpers here serve only them.

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/report"
	"github.com/cskiraly/wavetank-simulator/internal/thirdparty/woof"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	"github.com/golang/snappy"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	wlibp2p "github.com/sukunrt/go-waggle/libp2p"
	"github.com/sukunrt/go-waggle/pb"
	gw "github.com/sukunrt/go-waggle/waggle"
)

// TestSmallSGSukunCheck: SMSG_WOOF_ENGINE runs only as sukunrt, only in the WOOF arm's cell, and never with a knob that
// sets what only the binding has.
func TestSmallSGSukunCheck(t *testing.T) {
	for _, c := range []struct {
		env  map[string]string
		woof bool
		on   bool
		err  string
	}{
		{env: nil, woof: true},
		{env: nil, woof: false},
		{env: map[string]string{"SMSG_WOOF_ENGINE": "sukunrt"}, woof: true, on: true},
		{env: map[string]string{"SMSG_WOOF_ENGINE": "sukunrt"}, woof: false, err: "needs SMSG_SG_WOOF=1"},
		{env: map[string]string{"SMSG_WOOF_ENGINE": "kamil"}, woof: true, err: "bad SMSG_WOOF_ENGINE"},
		{env: map[string]string{"SMSG_WOOF_ENGINE": "kamil"}, woof: false, err: "bad SMSG_WOOF_ENGINE"},
		{env: map[string]string{"SMSG_WOOF_ENGINE": "sukunrt", "SMSG_SG_SENDQ": "4"}, woof: true, err: "SMSG_SG_SENDQ"},
		{env: map[string]string{"SMSG_WOOF_ENGINE": "sukunrt", "SMSG_SG_GOSSIP_PACE": "16"}, woof: true, err: "SMSG_SG_GOSSIP_PACE"},
		{env: map[string]string{"SMSG_SG_GOSSIP_PACE": "16"}, woof: true},
		{env: map[string]string{"SMSG_WOOF_ENGINE": "sukunrt", "SMSG_SG_KINDS": "aggregates", "SMSG_ORDER": "votes,aggregates"}, woof: true,
			err: "SMSG_ORDER naming aggregates"},
		{env: map[string]string{"SMSG_WOOF_ENGINE": "sukunrt", "SMSG_SG_KINDS": "aggregates", "SMSG_ORDER": "votes"}, woof: true, on: true},
		{env: map[string]string{"SMSG_SG_KINDS": "aggregates", "SMSG_ORDER": "aggregates"}, woof: true},
	} {
		on, err := smallSGSukunCheck(func(k string) string { return c.env[k] }, c.woof)
		switch {
		case c.err == "" && err != nil:
			t.Errorf("%v (woof %v): %v", c.env, c.woof, err)
		case c.err != "" && (err == nil || !strings.Contains(err.Error(), c.err)):
			t.Errorf("%v (woof %v): error %v, want one naming %q", c.env, c.woof, err, c.err)
		case on != c.on:
			t.Errorf("%v (woof %v): on %v, want %v", c.env, c.woof, on, c.on)
		}
	}
}

// TestSmallSGSukunConfig: the timings are EIP-8529's recommended 0/0 unless network 2's knobs set them, and every other
// setting is the package's DefaultConfig, but the slots, which are the cell's from its first.
func TestSmallSGSukunConfig(t *testing.T) {
	genesis := time.Unix(1000, 0)
	for _, times := range []smallSGWoofTimes{{}, {push: 250 * time.Millisecond, delay: 100 * time.Millisecond}} {
		c := smallSGSukunConfig(times, genesis, 4*time.Second)
		if c.PushPhase != times.push || c.RequestDelay != times.delay {
			t.Errorf("%+v: timings %v/%v", times, c.PushPhase, c.RequestDelay)
		}
		if !c.GenesisTime.Equal(genesis) || c.SlotDuration != 4*time.Second {
			t.Errorf("%+v: slots from %v of %v", times, c.GenesisTime, c.SlotDuration)
		}
		d := woof.DefaultConfig()
		c.PushPhase, c.RequestDelay, c.GenesisTime, c.SlotDuration = d.PushPhase, d.RequestDelay, d.GenesisTime, d.SlotDuration
		if fmt.Sprintf("%+v", c) != fmt.Sprintf("%+v", d) {
			t.Errorf("%+v: the rest %+v, want DefaultConfig's %+v", times, c, d)
		}
	}
	if (&smallSGSukun{}).label() != "EIP-8529 at its recommended values (sukunrt's go-waggle woof package)" {
		t.Errorf("the label at 0/0 is %q", (&smallSGSukun{}).label())
	}
}

// smallSGSukunResultsRec records an App's answers.
type smallSGSukunResultsRec struct {
	headers []woof.Result
	roots   []woof.Root
	aggs    []bool
}

func (r *smallSGSukunResultsRec) HeaderResult(_ woof.HeaderRequest, res woof.Result, root woof.Root) {
	r.headers, r.roots = append(r.headers, res), append(r.roots, root)
}

func (r *smallSGSukunResultsRec) AggregateResult(_ woof.AggregateRequest, valid bool) {
	r.aggs = append(r.aggs, valid)
}

func (r *smallSGSukunResultsRec) StopFetching(woof.AggregateID) {}

// TestSmallSGSukunApp: each aggregate is the cell's message, with one aggregator a message and the message's slot; its
// proof is the cut's chunks in order and its root the package's; the App accepts the aggregate's own header and proof,
// rejects others, ignores an id not of the cell, and writes an arrival once, at the first accepted aggregate.
func TestSmallSGSukunApp(t *testing.T) {
	chunk := func(b byte) []byte { return bytes.Repeat([]byte{b}, 100) }
	var cut [][]byte
	for j := range woof.TotalProofChunks {
		cut = append(cut, chunk(byte(j)))
	}
	chunks := [][][]byte{nil, cut, {chunk(7)}} // message 0 of another kind; 2 with one short chunk
	sk := newSmallSGSukun(chunks, 2, 2, smallSGWoofTimes{}, time.Second)
	if sk.proofs[0] != nil || len(sk.msgs) != 2 || sk.sameCut != 1 {
		t.Fatalf("aggregates %v, the package's cut equal to the cell's in %d", sk.msgs, sk.sameCut)
	}
	if id := sk.ids[1]; id.Slot != 0 || id.AggregatorIndex != 1 || sk.ids[2].Slot != 1 || sk.ids[2].AggregatorIndex != 2 {
		t.Errorf("ids %+v and %+v", id, sk.ids[2])
	}
	if !bytes.Equal(sk.proofs[1], bytes.Join(cut, nil)) || len(sk.headers[1]) != smallSGClaimLen {
		t.Errorf("message 1's proof or header")
	}
	if n := len(snappy.Encode(nil, sk.headers[1])); n < smallSGClaimLen || binary.BigEndian.Uint64(sk.headers[2]) != 2 {
		t.Errorf("headers: message 1's compresses to %d B, message 2's starts %d", n, binary.BigEndian.Uint64(sk.headers[2]))
	}
	if _, root := woof.ProofChunks(sk.proofs[1]); root != sk.roots[1] {
		t.Errorf("message 1's root")
	}
	rec := &smallRecords{arr: [][]atomic.Int64{make([]atomic.Int64, 3), make([]atomic.Int64, 3)}}
	res := &smallSGSukunResultsRec{}
	app := &smallSGSukunApp{sk: sk, i: 1, rec: rec, res: res}
	if app.CheckID(sk.ids[1]) != woof.Accept || app.CheckID(woof.AggregateID{Slot: 9}) != woof.Ignore {
		t.Errorf("CheckID")
	}
	app.VerifyHeader(woof.HeaderRequest{ID: sk.ids[1], Header: sk.headers[1]})
	app.VerifyHeader(woof.HeaderRequest{ID: sk.ids[1], Header: sk.headers[2]})
	if len(res.headers) != 2 || res.headers[0] != woof.Accept || res.roots[0] != sk.roots[1] || res.headers[1] != woof.Reject ||
		sk.badHeaders.Load() != 1 {
		t.Errorf("header answers %v %v, bad %d", res.headers, res.roots, sk.badHeaders.Load())
	}
	app.VerifyAggregate(woof.AggregateRequest{ID: sk.ids[1], Header: sk.headers[1], Proof: sk.proofs[2]})
	if rec.arr[1][1].Load() != 0 || sk.badProofs.Load() != 1 {
		t.Errorf("a wrong proof arrived")
	}
	app.VerifyAggregate(woof.AggregateRequest{ID: sk.ids[1], Header: sk.headers[1], Proof: sk.proofs[1]})
	at := rec.arr[1][1].Load()
	app.VerifyAggregate(woof.AggregateRequest{ID: sk.ids[1], Header: sk.headers[1], Proof: sk.proofs[1]})
	if at == 0 || rec.arr[1][1].Load() != at || sk.delivered.Load() != 1 || fmt.Sprint(res.aggs) != "[false true true]" {
		t.Errorf("arrival %d then %d, delivered %d, answers %v", at, rec.arr[1][1].Load(), sk.delivered.Load(), res.aggs)
	}
}

// TestSmallSGSukunPairs: the pairs count every node but the publisher for each aggregate published through the slot,
// not skipped and admitted by the package, and split the undelivered by what the node had received: some chunk, a
// metadata message alone at least stallAfter before the count, one later, or nothing. Slot 1 has messages 0 to 2 and
// slot 2 message 3 (4 is of another kind); message 2's publish was refused.
func TestSmallSGSukunPairs(t *testing.T) {
	cut := [][]byte{{1}}
	sk := newSmallSGSukun([][][]byte{cut, cut, cut, cut, nil}, 4, 3, smallSGWoofTimes{}, time.Second)
	if w := sk.stallAfter(); w != 500*time.Millisecond+time.Duration(woof.MaxProofChunkSize)*16*time.Microsecond {
		t.Errorf("stallAfter at 0/0 %v", w)
	}
	if w := (&smallSGSukun{times: smallSGWoofTimes{push: 250 * time.Millisecond, delay: 100 * time.Millisecond}}).stallAfter(); w != 100*time.Millisecond+sk.stallAfter() {
		t.Errorf("stallAfter at 250/100 %v", w)
	}
	arr, first := make([][]atomic.Int64, 4), make([][]atomic.Int64, 4)
	for i := range 4 {
		arr[i], first[i] = make([]atomic.Int64, 5), make([]atomic.Int64, 5)
	}
	pub := []int{0, 1, 2, 3, 0}
	for _, k := range []int{0, 1, 3} {
		sk.admitted[k].Store(true)
	}
	now := int64(10 * time.Second)
	edge := now - int64(sk.stallAfter())
	arr[1][0].Store(1)               // message 0: node 1 delivered,
	first[2][0].Store(1)             // node 2 some chunks,
	sk.heardAt[3][0].Store(edge)     // node 3 heard stallAfter before the count
	arr[0][1].Store(1)               // message 1: node 0 delivered,
	sk.heardAt[2][1].Store(edge + 1) // node 2 heard later, node 3 nothing
	for i := range 4 {
		arr[i][2].Store(1) // refused: counted in no pair
	}
	all := func(int) bool { return true }
	want := smallSGSukunPairs{pairs: 6, delivered: 2, someChunks: 1, heardNoChunk: 1, heardRecent: 1, unheard: 1}
	if got := sk.pairs(4, 0, 3, all, pub, arr, first, now); got != want {
		t.Errorf("slot 1's pairs %+v, want %+v", got, want)
	}
	want = smallSGSukunPairs{pairs: 6, delivered: 1, someChunks: 1, heardNoChunk: 1, unheard: 3}
	if got := sk.pairs(4, 1, 3, func(k int) bool { return k != 1 }, pub, arr, first, now); got != want {
		t.Errorf("slot 2's pairs with message 1 unpublished %+v, want %+v", got, want)
	}
	if got := sk.pairs(4, 1, 3, all, pub, arr, first, now); got.pairs != 9 || got.unheard != 4 {
		t.Errorf("slot 2's pairs %+v, want 9 with 4 unheard", got)
	}
}

// TestSmallSGSukunTap: a node's messages count as the binding's reads and writes do: a received chunk message as its
// kind's bytes and the tracer's data, and its first chunk; a received metadata message as the tracer's control, and
// when the node heard of the aggregate; neither time moves once set; a sent chunk message as its kind's bytes queued
// and the tracer's data written, and the publisher's alone as its own sends; a sent metadata message in neither; a
// message about an id not of the cell in the tracer and the engine's own counts, not in a kind's. Node 1 publishes
// message 1, node 0 relays it, and node 2 had heard of it and had a chunk before.
func TestSmallSGSukunTap(t *testing.T) {
	cut := [][]byte{{1}}
	sk := newSmallSGSukun([][][]byte{nil, cut}, 3, 2, smallSGWoofTimes{}, time.Second)
	w := smallWorkload{kinds: []smallKind{{}, {}}, msgs: make([][][]byte, 2)}
	later := make([]atomic.Int32, 2)
	taps := make([]smallSGSukunTap, 3)
	for i := range taps {
		taps[i] = smallSGSukunTap{first: make([]atomic.Int64, 2), own: newSmallTracer(&w, make([]atomic.Int64, 2)),
			tracer: trace.NewRecordingTracer(), kind: []int{0, 1}, pub: []int{1, 1}, later: later}
	}
	taps[2].first[1].Store(5)
	sk.heardAt[2][1].Store(7)
	sk.message(0, false, sk.ids[1], woof.KindMetadata, 7, taps[0])
	sk.message(0, false, sk.ids[1], woof.KindHeaderChunk, 30, taps[0])
	sk.message(0, false, sk.ids[1], woof.KindChunk, 20, taps[0])
	sk.message(0, false, woof.AggregateID{Slot: 9}, woof.KindChunk, 11, taps[0])
	sk.message(1, true, sk.ids[1], woof.KindChunk, 20, taps[1])
	sk.message(1, true, sk.ids[1], woof.KindMetadata, 7, taps[1])
	sk.message(0, true, sk.ids[1], woof.KindChunk, 20, taps[0])
	sk.message(0, true, sk.ids[1], woof.KindChunk, 20, taps[0])
	sk.message(2, false, sk.ids[1], woof.KindMetadata, 7, taps[2])
	sk.message(2, false, sk.ids[1], woof.KindChunk, 20, taps[2])
	if sk.heardAt[0][1].Load() == 0 || taps[0].first[1].Load() == 0 || sk.heardAt[1][1].Load() != 0 || taps[1].first[1].Load() != 0 ||
		sk.heardAt[2][1].Load() != 7 || taps[2].first[1].Load() != 5 {
		t.Errorf("heard %d, %d and %d; first chunks %d, %d and %d; want set, 0 and 7; set, 0 and 5", sk.heardAt[0][1].Load(),
			sk.heardAt[1][1].Load(), sk.heardAt[2][1].Load(), taps[0].first[1].Load(), taps[1].first[1].Load(), taps[2].first[1].Load())
	}
	var rx, tx [3]int
	for i := range taps {
		_, _, rx[i], tx[i] = taps[i].tracer.Counts()
	}
	if rx != [3]int{61, 0, 20} || tx != [3]int{40, 20, 0} || taps[0].tracer.ControlSeen().BytesRecv != 7 ||
		taps[2].tracer.ControlSeen().BytesRecv != 7 || taps[1].tracer.ControlSeen().BytesSent != 0 {
		t.Errorf("tracers: data in %v, out %v; control in %d and %d, node 1's out %d", rx, tx, taps[0].tracer.ControlSeen().BytesRecv,
			taps[2].tracer.ControlSeen().BytesRecv, taps[1].tracer.ControlSeen().BytesSent)
	}
	if got := []int64{taps[0].own.rxKind[1].Load(), taps[0].own.txKind[1].Load(), taps[1].own.txKind[1].Load(), taps[0].own.rxKind[0].Load()}; fmt.Sprint(got) != "[50 40 20 0]" {
		t.Errorf("kinds' bytes: node 0 in %d, out %d; node 1 out %d; the other kind %d", got[0], got[1], got[2], got[3])
	}
	if later[1].Load() != 1 || sk.foreign.Load() != 1 || sk.recvMsgs[woof.KindChunk].Load() != 3 || sk.sentBytes[woof.KindChunk].Load() != 60 {
		t.Errorf("own sends %d, foreign %d, chunks received %d, chunk bytes sent %d", later[1].Load(), sk.foreign.Load(),
			sk.recvMsgs[woof.KindChunk].Load(), sk.sentBytes[woof.KindChunk].Load())
	}
}

// TestSmallSGSukunPublish: a publish the package takes marks its aggregate admitted; one it refuses (a header over
// EIP-8529's bound), or a message of another kind, doesn't. The node is never started: Publish only posts to its
// inbox, and New keeps the topic without using it, so none is made.
func TestSmallSGSukunPublish(t *testing.T) {
	cut := [][]byte{{1}}
	sk := newSmallSGSukun([][][]byte{nil, cut, cut}, 1, 3, smallSGWoofTimes{}, time.Second)
	sk.nodes[0] = woof.New(nil, smallSGSukunConfig(sk.times, time.Unix(1000, 0), time.Second), &smallSGSukunApp{sk: sk})
	sk.headers[2] = make([]byte, woof.MaxSignedAggregateHeaderSize+1)
	if err := sk.publish(1, 0); err != nil || !sk.admitted[1].Load() {
		t.Errorf("message 1: %v, admitted %v", err, sk.admitted[1].Load())
	}
	for _, k := range []int{0, 2} {
		if err := sk.publish(k, 0); err == nil || sk.admitted[k].Load() {
			t.Errorf("message %d: %v, admitted %v; want an error and not admitted", k, err, sk.admitted[k].Load())
		}
	}
}

// TestSmallSGSukunWaggleMode: the engine's go-waggle (smallSGWaggle(true)) is in go-waggle's default mode. A node made
// by it and one made as the package's own tests make theirs (gw.NewWaggle()) each get the other's message, over two
// libp2p hosts on loopback. With the outbound mode on the engine's node, both would write on the stream the engine's
// node opened, and neither message would arrive.
func TestSmallSGSukunWaggleMode(t *testing.T) {
	node := func(w *gw.Waggle) (host.Host, *gw.Topic) {
		h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = h.Close() })
		stop, err := wlibp2p.ConfigureHost(w, h)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(stop)
		tp, err := w.NewTopic("mode", woof.SendQueueSize, nil)
		if err != nil {
			t.Fatal(err)
		}
		tp.Subscribe()
		t.Cleanup(tp.Close)
		return h, tp
	}
	ha, ta := node(smallSGWaggle(true))
	hb, tb := node(gw.NewWaggle())
	if err := ha.Connect(context.Background(), peer.AddrInfo{ID: hb.ID(), Addrs: hb.Addrs()}); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(10 * time.Second); len(ta.PeersWithCapacity()) == 0 || len(tb.PeersWithCapacity()) == 0; {
		if time.Now().After(end) {
			t.Fatalf("no link after 10s: the engine's node has %d peers, the default node %d",
				len(ta.PeersWithCapacity()), len(tb.PeersWithCapacity()))
		}
		time.Sleep(10 * time.Millisecond)
	}
	got := func(tp *gw.Topic, from peer.ID, want string) {
		ch := make(chan *pb.ObjectPieces, 1)
		go func() {
			p, m := tp.ReceiveMessage()
			if p == from {
				ch <- m
			}
		}()
		select {
		case m := <-ch:
			if string(m.GetPieces()) != want {
				t.Errorf("got %q, want %q", m.GetPieces(), want)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("no message %q from %s within 5s", want, from)
		}
	}
	ta.SendMessage(hb.ID(), &pb.ObjectPieces{ObjectID: []byte{1}, Pieces: []byte("from the engine's node")})
	tb.SendMessage(ha.ID(), &pb.ObjectPieces{ObjectID: []byte{2}, Pieces: []byte("from the default node")})
	got(tb, ha.ID(), "from the engine's node")
	got(ta, hb.ID(), "from the default node")
}

// TestSmallSGSukunLines: the engine's setup line is the earlier cells' without SMSG_WOOF_STOPFETCH and ends with the
// rule's words with it; the slot line ends with the rule's counts only with it; the own sends' line names the engine;
// and a kind on the engine has no bound in the bytes-by-kind line.
func TestSmallSGSukunLines(t *testing.T) {
	cut := [][]byte{{1}}
	sk := newSmallSGSukun([][][]byte{cut, cut}, 2, 2, smallSGWoofTimes{}, time.Second)
	plain, slot := sk.setupLine(), sk.line(0, 2, 2, 2, 0, 0, smallSGSukunPairs{}, woof.Stats{})
	if strings.Contains(plain, "SMSG_WOOF_STOPFETCH") || strings.Contains(slot, "SMSG_WOOF_STOPFETCH") ||
		!strings.Contains(plain, "seeded by the runtime") {
		t.Errorf("without the rule: setup %q, slot %q", plain, slot)
	}
	rec := &smallRecords{arr: [][]atomic.Int64{make([]atomic.Int64, 2), make([]atomic.Int64, 2)}}
	sk.sf = newSmallSGSukunStop(sk, 2, func(int) int { return 0 }, func(int) *[]uint64 { return nil }, rec.arr)
	if l := sk.setupLine(); !strings.HasPrefix(l, plain+"; SMSG_WOOF_STOPFETCH: ") {
		t.Errorf("with the rule: setup %q", l)
	}
	if l := sk.line(0, 2, 2, 2, 0, 0, smallSGSukunPairs{}, woof.Stats{}); l != slot+sk.sf.line(sk.msgs) {
		t.Errorf("with the rule: slot %q", l)
	}
	if l := report.KindEngineOwnSendsLine("aggregates", 2, 5, 2, 3); l != "kind aggregates, own sends: on sukunrt's woof "+
		"package (SMSG_WOOF_ENGINE), whose hook doesn't tell a push from an answer: 2 messages, chunk messages their "+
		"publishers sent of them 5 (2.50 a message, min 2, max 3)" {
		t.Errorf("own sends %q", l)
	}
	l := report.KindBytesLine("dc", []report.KindBytes{{Kind: "votes", Received: report.MedP99{P50: 1, P99: 2}},
		{Kind: "aggregates", Received: report.MedP99{P50: 3, P99: 4}, Queued: report.MedP99{P50: 5, P99: 6}, Unbounded: true}})
	if !strings.HasSuffix(l, "; aggregates received 3/4 (sukunrt's woof package's chunk messages, no bound against the fork's frames), queued 5/6") ||
		!strings.Contains(l, "votes received 1/2 (nodes with deliveries 0,") {
		t.Errorf("bytes by kind %q", l)
	}
}

// TestSmallSGSukunStopCheck: the knob runs only as 1, and only with the engine.
func TestSmallSGSukunStopCheck(t *testing.T) {
	for _, c := range []struct {
		v      string
		sukun  bool
		on, ok bool
	}{{"", false, false, true}, {"", true, false, true}, {"1", true, true, true}, {"1", false, false, false}, {"yes", true, false, false}} {
		on, err := smallSGSukunStopCheck(func(string) string { return c.v }, c.sukun)
		if on != c.on || (err == nil) != c.ok {
			t.Errorf("%q (engine %v): on %v, error %v", c.v, c.sukun, on, err)
		}
	}
}

// smallSGSukunStopCalls records the StopFetching calls, as a node's woof.Woof would get them.
type smallSGSukunStopCalls []woof.AggregateID

func (c *smallSGSukunStopCalls) StopFetching(id woof.AggregateID) { *c = append(*c, id) }

// TestSmallSGSukunStop: one committee's four aggregates, {0,1}, {0}, {0,1,2} and {3}, at three nodes:
//   - node 0 holds {0,1}, which stops {0} but not {0,1,2} (a superset) or {3}. Then it holds {0,1,2}, which covers
//     {0,1} and {0}: {0,1} is delivered and {0} already stopped, so neither is stopped again, nor at {0}'s header.
//   - node 1 accepts {0}'s header before it holds anything, which stops nothing. Holding {0,1,2} then stops {0,1}
//     and {0}, and a later header of {0} stops nothing again.
//   - node 2 holds {0,1} before {0} is released, so the hold can't stop {0}; {0}'s header then stops it. An
//     aggregate not yet released ({3}) is never stopped, nor one of another committee whose set is covered.
func TestSmallSGSukunStop(t *testing.T) {
	cut := [][]byte{{1}}
	// Messages 0-3 are committee 0's aggregates, 4 is committee 4's, 5 is another kind.
	sk := newSmallSGSukun([][][]byte{cut, cut, cut, cut, cut, nil}, 3, 6, smallSGWoofTimes{}, time.Second)
	sets := map[int]*[]uint64{0: voteSet(0, 1), 1: voteSet(0), 2: voteSet(0, 1, 2), 3: voteSet(3), 4: voteSet(0)}
	released := map[int]bool{0: true, 1: true, 2: true, 3: true, 4: true}
	arr := make([][]atomic.Int64, 3)
	for i := range arr {
		arr[i] = make([]atomic.Int64, 6)
	}
	committee := func(k int) int {
		if k < 4 {
			return 0
		}
		return k
	}
	st := newSmallSGSukunStop(sk, 3, committee, func(k int) *[]uint64 {
		if !released[k] {
			return nil
		}
		return sets[k]
	}, arr)
	var calls [3]smallSGSukunStopCalls
	deliver := func(i, k int) { arr[i][k].Store(1); st.hold(i, k, sk.ids, &calls[i]) }

	deliver(0, 0)
	deliver(0, 2)
	st.header(0, 1, sk.ids, &calls[0])

	st.header(1, 1, sk.ids, &calls[1])
	if len(calls[1]) != 0 {
		t.Errorf("node 1 stopped %v before it held anything", calls[1])
	}
	deliver(1, 2)
	st.header(1, 1, sk.ids, &calls[1])

	released[1], released[3] = false, false
	deliver(2, 0)
	released[1] = true
	st.header(2, 1, sk.ids, &calls[2])
	st.header(2, 3, sk.ids, &calls[2])
	st.header(2, 4, sk.ids, &calls[2])

	want := [3][]woof.AggregateID{{sk.ids[1]}, {sk.ids[0], sk.ids[1]}, {sk.ids[1]}}
	for i := range calls {
		if fmt.Sprint([]woof.AggregateID(calls[i])) != fmt.Sprint(want[i]) {
			t.Errorf("node %d stopped %v, want %v", i, calls[i], want[i])
		}
	}
	if st.atHold.Load() != 3 || st.atHeader.Load() != 1 {
		t.Errorf("stopped at a hold %d, at a header %d; want 3 and 1", st.atHold.Load(), st.atHeader.Load())
	}
	arr[1][0].Store(1) // node 1's stopped {0,1} arrives all the same
	if got := st.line(sk.msgs); got != "; StopFetching on a covered aggregate (SMSG_WOOF_STOPFETCH): (node, aggregate) pairs stopped 4 "+
		"(when the node came to hold a covering aggregate 3, at the covered one's header 1), of them delivered all the same 1" {
		t.Errorf("line %q", got)
	}
}

// TestSmallSGSukunStopHooks: under the rule, the App's accepted aggregate holds it and its accepted header asks the rule,
// and a publish holds the publisher's own aggregate; a rejected header or proof reaches no rule. Messages 0 and 1 are
// one committee's, {0,1} and {0}.
func TestSmallSGSukunStopHooks(t *testing.T) {
	cut := [][]byte{{1}}
	sk := newSmallSGSukun([][][]byte{cut, cut}, 2, 2, smallSGWoofTimes{}, time.Second)
	rec := &smallRecords{arr: [][]atomic.Int64{make([]atomic.Int64, 2), make([]atomic.Int64, 2)}}
	sets := []*[]uint64{voteSet(0, 1), voteSet(0)}
	sk.sf = newSmallSGSukunStop(sk, 2, func(int) int { return 0 }, func(k int) *[]uint64 { return sets[k] }, rec.arr)
	res := &smallSGSukunStopRec{}
	app := &smallSGSukunApp{sk: sk, i: 1, rec: rec, res: res}
	app.VerifyAggregate(woof.AggregateRequest{ID: sk.ids[0], Proof: sk.proofs[0][:0]}) // a wrong proof: no hold
	app.VerifyHeader(woof.HeaderRequest{ID: sk.ids[1], Header: sk.headers[0]})         // a wrong header: no ask
	if len(res.stopped) != 0 || sk.sf.held[1][0].Load() {
		t.Fatalf("a rejected message reached the rule: stopped %v", res.stopped)
	}
	app.VerifyHeader(woof.HeaderRequest{ID: sk.ids[1], Header: sk.headers[1]}) // nothing held yet
	app.VerifyAggregate(woof.AggregateRequest{ID: sk.ids[0], Proof: sk.proofs[0]})
	if fmt.Sprint(res.stopped) != fmt.Sprint([]woof.AggregateID{sk.ids[1]}) || !sk.sf.held[1][0].Load() {
		t.Errorf("node 1: stopped %v, holds {0,1} %v", res.stopped, sk.sf.held[1][0].Load())
	}
	sk.nodes[0] = woof.New(nil, smallSGSukunConfig(sk.times, time.Unix(1000, 0), time.Second), &smallSGSukunApp{sk: sk})
	if err := sk.publish(0, 0); err != nil || !sk.sf.held[0][0].Load() || sk.sf.atHold.Load() != 2 {
		t.Errorf("publish at node 0: %v, holds %v, stopped at a hold %d", err, sk.sf.held[0][0].Load(), sk.sf.atHold.Load())
	}
}

// smallSGSukunStopRec records an App's answers' StopFetching calls.
type smallSGSukunStopRec struct {
	smallSGSukunResultsRec
	stopped []woof.AggregateID
}

func (r *smallSGSukunStopRec) StopFetching(id woof.AggregateID) { r.stopped = append(r.stopped, id) }
