// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package trace

// The routers' instruments: what each node wrote, by class (upload); the bytes of the RPCs it read whole (wire); the
// announce rate per (peer, heartbeat); the request ledger; and the outbound queues. The simulator's earlier pubsub
// fork counted these inside its router. Here one RawTracer on every node counts them from the events the router
// reports, and the router's heartbeat hook closes the per-heartbeat counts. They record and decide nothing.
//
// Where a figure is derived rather than counted as the earlier fork counted it, the type that holds it says so:
//   - the split of written frames into pushes and IWANT answers (UploadStat);
//   - the bytes queued to a peer (OutboundStat.QueuedBytes), which include the RPC being written.
//
// The earlier fork's counts of the frames that gossipsub's per-heartbeat limits made it ignore (IHAVEs past
// MaxIHaveMessages, IDONTWANTs past MaxIDontWantMessages, IDONTWANT ids past MaxIDontWantLength) are not here: the
// limits act inside the router's handlers, which no tracer sees.

import (
	"sync"
	"sync/atomic"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// ObserveRequests turns the request ledger on (the harness's requestObservation).
func (in *Instruments) ObserveRequests() {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.ledger = make(map[string]*RequestRecord)
	in.seen = make(map[string]uint8)
}

// Instruments is one node's tracer. The router calls it on its event loop, but for SendRPCCompleted (on the
// peer's writer) and the validation events (on the validation workers), so its state is under mu.
type Instruments struct {
	id   func(*pb.Message) string
	rate *AnnounceRate // the announce rate that each heartbeat's counts go to

	mu sync.Mutex

	// hooked: the router runs hooks that take the frames and control of the topics they claim (claims), so the
	// IHAVEs and IWANTs the router handles are those the hooks hand back (OffersLeft, AsksLeft).
	hooked bool
	claims func(topic string) bool

	// The announce rate: the control-bearing RPCs from each peer since the router's last heartbeat, and of those
	// the ones whose IHAVEs reached the router's handler.
	annAll, annIHave map[peer.ID]int
	beats            int

	up uploadCounter
	// askedBy is the ids each peer asked by an IWANT the router handled: the derived split's basis (UploadStat).
	askedBy map[peer.ID]map[string]struct{}
	mesh    map[string]map[peer.ID]struct{} // the router's mesh, from its Graft and Prune events

	whole int64 // the bytes of the RPCs read whole, each with its length prefix

	// The request ledger (ObserveRequests; nil when off), the ids received (idReceived) or settled by the
	// router's seen cache (idSettled), and the ids each peer offered in IHAVEs the router handled.
	ledger  map[string]*RequestRecord
	unasked int
	seen    map[string]uint8
	offered map[peer.ID]map[string]struct{}

	// The split's bound B (UploadStat). answering is the peer whose IWANT the router is handling, and answerIDs the
	// ids it asked there that no frame has answered yet: the router answers an IWANT in the step that handles it
	// (HandleRPC), so a frame queued to that peer for one of those ids is an answer. queued holds, for each
	// frame-bearing RPC the queue took and the writer has not yet written, its frames and bytes that were not
	// queued so; an RPC the writer finished before SendRPC saw it waits there with its class (split).
	answering peer.ID
	answerIDs map[string]struct{}
	queued    map[*pubsub.RPC]*queuedFrames

	out map[peer.ID]*OutboundStat
}

// NewInstruments is a node's instruments, which name a message by id and close each heartbeat's announce counts
// into rate.
func NewInstruments(id func(*pb.Message) string, rate *AnnounceRate) *Instruments {
	return &Instruments{id: id, rate: rate}
}

// rpcBytes is what the writer writes for rpc: its length prefix and its bytes.
func rpcBytes(rpc *pubsub.RPC) int64 {
	n := proto.Size(&rpc.RPC)
	return int64(protowire.SizeVarint(uint64(n)) + n) // lint:ignore uintcast -- a message size.
}

func addTo(m map[peer.ID]map[string]struct{}, p peer.ID, id string) map[peer.ID]map[string]struct{} {
	if m == nil {
		m = make(map[peer.ID]map[string]struct{})
	}
	s := m[p]
	if s == nil {
		s = make(map[string]struct{})
		m[p] = s
	}
	s[id] = struct{}{}
	return m
}

func has(m map[peer.ID]map[string]struct{}, p peer.ID, id string) bool {
	_, ok := m[p][id]
	return ok
}

func (in *Instruments) OnNewOutboundStream(p peer.ID, _ protocol.ID) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.out == nil {
		in.out = make(map[peer.ID]*OutboundStat)
	}
	in.out[p] = &OutboundStat{}
}

func (in *Instruments) OnClosedOutboundStream(p peer.ID) {
	in.mu.Lock()
	defer in.mu.Unlock()
	delete(in.out, p)
}

func (*Instruments) Join(string)  {}
func (*Instruments) Leave(string) {}

func (in *Instruments) Graft(p peer.ID, topic string) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.mesh == nil {
		in.mesh = make(map[string]map[peer.ID]struct{})
	}
	if in.mesh[topic] == nil {
		in.mesh[topic] = make(map[peer.ID]struct{})
	}
	in.mesh[topic][p] = struct{}{}
}

func (in *Instruments) Prune(p peer.ID, topic string) {
	in.mu.Lock()
	defer in.mu.Unlock()
	delete(in.mesh[topic], p)
}

func (in *Instruments) inMesh(p peer.ID) bool {
	for _, peers := range in.mesh {
		if _, ok := peers[p]; ok {
			return true
		}
	}
	return false
}

// The states of an id in the ledger's seen map. An id the router has marked seen (ValidateMessage,
// DeliverMessage, DuplicateMessage, or a rejection after the mark) is settled, and a later copy of it is a
// duplicate. A copy that arrives while the first is in validation is an arrival again, as the router's checks before
// validation let it through.
const (
	idReceived uint8 = 1
	idSettled  uint8 = 2
)

func (in *Instruments) ValidateMessage(msg *pubsub.Message)  { in.settled(msg) }
func (in *Instruments) DeliverMessage(msg *pubsub.Message)   { in.settled(msg) }
func (in *Instruments) DuplicateMessage(msg *pubsub.Message) { in.settled(msg) }

// RejectMessage settles the id when the router rejected it after marking it seen: in validation, or throttled there.
func (in *Instruments) RejectMessage(msg *pubsub.Message, reason string) {
	switch reason {
	case pubsub.RejectValidationFailed, pubsub.RejectValidationIgnored, pubsub.RejectValidationThrottled:
		in.settled(msg)
	}
}

// settled marks the id seen. A message the node itself published reaches the tracer first here, so its first
// arrival is noted here.
func (in *Instruments) settled(msg *pubsub.Message) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.ledger == nil || (in.claims != nil && in.claims(msg.GetTopic())) {
		return
	}
	id := in.id(msg.Message)
	if in.seen[id] == 0 {
		in.arrived(id, msg.ReceivedFrom)
	}
	in.seen[id] = idSettled
}
func (*Instruments) ThrottlePeer(peer.ID)                 {}
func (*Instruments) UndeliverableMessage(*pubsub.Message) {}

// RecvRPC counts the RPC read whole and its announce, records its IWANTs as asks received, and notes each of its
// frames as the router's checks before validation take them: a frame whose id is not yet seen is an arrival, and a
// frame whose id is seen is a duplicate.
func (in *Instruments) RecvRPC(rpc *pubsub.RPC) {
	from := rpc.From()
	in.mu.Lock()
	defer in.mu.Unlock()
	in.answering, in.answerIDs = "", nil // a new step: the IWANT handled before is answered (split)
	in.whole += rpcBytes(rpc)
	if c := rpc.GetControl(); c != nil {
		if in.annAll == nil {
			in.annAll, in.annIHave = make(map[peer.ID]int), make(map[peer.ID]int)
		}
		in.annAll[from]++
		if !in.hooked {
			if len(c.GetIhave()) > 0 {
				in.annIHave[from]++
			}
			in.noteOffers(from, c.GetIhave())
			in.noteAsks(from, c.GetIwant())
		}
	}
	if in.ledger == nil {
		return
	}
	for _, m := range rpc.GetPublish() {
		if in.claims != nil && in.claims(m.GetTopic()) {
			continue
		}
		id := in.id(m)
		if in.seen[id] == idSettled {
			in.duplicate(id, from)
			continue
		}
		in.seen[id] = idReceived
		in.arrived(id, from)
	}
}

// OffersLeft and AsksLeft are the IHAVEs and IWANTs that a hooked router's hooks handed back to it.
func (in *Instruments) OffersLeft(from peer.ID, ihave []*pb.ControlIHave) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if len(ihave) > 0 {
		if in.annIHave == nil {
			in.annIHave = make(map[peer.ID]int)
		}
		in.annIHave[from]++
	}
	in.noteOffers(from, ihave)
}

func (in *Instruments) AsksLeft(from peer.ID, iwant []*pb.ControlIWant) {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.noteAsks(from, iwant)
}

func (in *Instruments) noteOffers(from peer.ID, ihave []*pb.ControlIHave) {
	if in.ledger == nil || !in.hooked {
		return
	}
	for _, ih := range ihave {
		for _, id := range ih.GetMessageIDs() {
			if in.seen[id] == 0 {
				in.offered = addTo(in.offered, from, id)
			}
		}
	}
}

func (in *Instruments) noteAsks(from peer.ID, iwant []*pb.ControlIWant) {
	var n int64
	in.answering, in.answerIDs = from, nil
	for _, iw := range iwant {
		for _, id := range iw.GetMessageIDs() {
			n++
			in.askedBy = addTo(in.askedBy, from, id)
			if in.answerIDs == nil {
				in.answerIDs = make(map[string]struct{})
			}
			in.answerIDs[id] = struct{}{}
		}
	}
	if n > 0 {
		var mesh int64
		if in.inMesh(from) {
			mesh = n
		}
		in.up.asksIn += n
		in.up.asksInMesh += mesh
	}
}

// Beat closes the heartbeat's announce counts: one sample per (peer, heartbeat) pair.
func (in *Instruments) Beat() {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.answering, in.answerIDs = "", nil
	in.beats++
	for p, n := range in.annAll {
		in.rate.Observe(n, in.annIHave[p])
	}
	if len(in.annAll) > 0 {
		in.annAll, in.annIHave = make(map[peer.ID]int), make(map[peer.ID]int)
	}
}

// routerAsks is the ids of rpc's IWANTs that the router asked: every one, unless the router's hooks claim topics,
// and then those the peer offered in IHAVEs that the router handled.
func (in *Instruments) routerAsks(rpc *pubsub.RPC, p peer.ID) []string {
	var ids []string
	for _, iw := range rpc.GetControl().GetIwant() {
		for _, id := range iw.GetMessageIDs() {
			if !in.hooked || has(in.offered, p, id) {
				ids = append(ids, id)
			}
		}
	}
	return ids
}

// SendRPC is an RPC the peer's queue took: its bytes join the queued ones, its frames that answer no IWANT are
// noted for the split's bound, and its IWANTs are asks.
func (in *Instruments) SendRPC(rpc *pubsub.RPC, p peer.ID) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if o := in.out[p]; o != nil {
		o.QueuedBytes += rpcBytes(rpc)
		o.PeakQueuedBytes = max(o.PeakQueuedBytes, o.QueuedBytes)
	}
	in.noteQueued(rpc, p)
	if in.ledger == nil {
		return
	}
	now := time.Now()
	for _, id := range in.routerAsks(rpc, p) {
		in.ask(id, RequestAsk{Peer: p, At: now})
	}
}

// DropRPC is an RPC the peer's queue refused. Its asks are recorded as dropped: the router does not send a refused
// RPC's IWANTs again (pushControl keeps only its GRAFTs and PRUNEs), and the earlier fork's ledger recorded such an
// ask once, as dropped, too.
func (in *Instruments) DropRPC(rpc *pubsub.RPC, p peer.ID) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.ledger == nil {
		return
	}
	now := time.Now()
	for _, id := range in.routerAsks(rpc, p) {
		in.ask(id, RequestAsk{Peer: p, At: now, Dropped: true})
	}
}

// queuedFrames is a frame-bearing RPC between the queue and the writer (Instruments.queued): the frames and
// bytes of it not queued as IWANT answers, or, when the writer finished it first, the split's class of the write.
type queuedFrames struct {
	frames, bytes   int64
	written, answer bool
}

// noteQueued notes rpc's frames to p that answer no IWANT the router is handling. On the router's event loop,
// right after the queue took rpc, so the IWANT state is the one the router queued it under.
func (in *Instruments) noteQueued(rpc *pubsub.RPC, p peer.ID) {
	if len(rpc.GetPublish()) == 0 {
		return
	}
	var frames, bytes int64
	for _, m := range rpc.GetPublish() {
		if p == in.answering {
			if _, ok := in.answerIDs[in.id(m)]; ok {
				delete(in.answerIDs, in.id(m))
				continue
			}
		}
		frames++
		bytes += fieldSize(proto.Size(m))
	}
	if q, ok := in.queued[rpc]; ok && q.written {
		delete(in.queued, rpc)
		if q.answer {
			in.up.bound(frames, bytes)
		}
		return
	}
	if in.queued == nil {
		in.queued = make(map[*pubsub.RPC]*queuedFrames)
	}
	in.queued[rpc] = &queuedFrames{frames: frames, bytes: bytes}
}

// noteWritten closes rpc's entry once the writer wrote it as an answer or a push (answer); a frame counted as an
// answer that was not queued as one joins the bound.
func (in *Instruments) noteWritten(rpc *pubsub.RPC, answer bool) {
	if len(rpc.GetPublish()) == 0 {
		return
	}
	q, ok := in.queued[rpc]
	if !ok {
		if in.queued == nil {
			in.queued = make(map[*pubsub.RPC]*queuedFrames)
		}
		in.queued[rpc] = &queuedFrames{written: true, answer: answer}
		return
	}
	delete(in.queued, rpc)
	if answer {
		in.up.bound(q.frames, q.bytes)
	}
}

// SendRPCCompleted is the RPC written: its bytes leave the queued ones and join the upload by class.
func (in *Instruments) SendRPCCompleted(rpc *pubsub.RPC, p peer.ID, d time.Duration) {
	in.mu.Lock()
	defer in.mu.Unlock()
	n := rpcBytes(rpc)
	if o := in.out[p]; o != nil {
		o.QueuedBytes -= n
		o.Writes++
		o.WriteBlocked += d
		o.MaxWrite = max(o.MaxWrite, d)
	}
	answer := len(rpc.GetPublish()) > 0
	for _, m := range rpc.GetPublish() {
		if !has(in.askedBy, p, in.id(m)) {
			answer = false
			break
		}
	}
	in.up.note(rpc, n, p, answer, in.id)
	in.noteWritten(rpc, answer)
}

// ask, arrived and duplicate keep the ledger, under mu.
func (in *Instruments) ask(id string, a RequestAsk) {
	r := in.ledger[id]
	if r == nil {
		r = &RequestRecord{ID: id}
		in.ledger[id] = r
	}
	r.Asks = append(r.Asks, a)
}

func (in *Instruments) arrived(id string, from peer.ID) {
	if in.offered != nil {
		for _, s := range in.offered {
			delete(s, id)
		}
	}
	r := in.ledger[id]
	if r == nil {
		in.unasked++
		return
	}
	if !r.Arrived.IsZero() {
		return
	}
	r.Arrived, r.From = time.Now(), from
	for _, a := range r.Asks {
		if a.Peer == from {
			r.Solicited = true
			break
		}
	}
}

func (in *Instruments) duplicate(id string, from peer.ID) {
	r := in.ledger[id]
	if r == nil {
		return
	}
	for _, a := range r.Asks {
		if a.Peer == from {
			r.Dups++
			return
		}
	}
}

// RequestAsk is one IWANT for an id: the peer asked and when the request entered the peer's queue.
type RequestAsk struct {
	Peer peer.ID
	At   time.Time
	// Dropped: the peer's full queue refused the RPC that carried the ask, so the ask never left (DropRPC).
	Dropped bool
}

// RequestRecord is one requested id: its asks in order and how it was resolved. Arrived is the first arrival of the
// id, from From; zero while outstanding. Solicited says whether From had been asked: whether the arrival answered a
// request or a push overtook it. Dups counts the later arrivals from peers that were asked.
type RequestRecord struct {
	ID        string
	Asks      []RequestAsk
	Arrived   time.Time
	From      peer.ID
	Solicited bool
	Dups      int
}

// RequestLedger is a node's request history as of the snapshot. Unasked counts the first arrivals of ids the node
// never requested: plain pushes.
type RequestLedger struct {
	Records []RequestRecord
	Unasked int
}

// Requests snapshots the request ledger; nil when request observation is off.
func (in *Instruments) Requests() *RequestLedger {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.ledger == nil {
		return nil
	}
	l := &RequestLedger{Records: make([]RequestRecord, 0, len(in.ledger)), Unasked: in.unasked}
	for _, r := range in.ledger {
		c := *r
		c.Asks = append([]RequestAsk(nil), r.Asks...)
		l.Records = append(l.Records, c)
	}
	return l
}

// OutboundStat is one peer's outbound queue as observed: the bytes queued and not yet written at the snapshot
// (derived: the earlier fork counted the bytes not yet handed to the writer, so this one also holds the RPC being
// written), their peak, and the writer's time blocked in the stream write (under synctest, virtual time: the
// transport's back-pressure, not CPU). RepairFrames and RepairBytes are the rebuilt chunks written to the peer and
// their data bytes, which the horizon adds from seacast-go's writer (cell.Horizon's RepairExtra).
type OutboundStat struct {
	QueuedBytes     int64
	PeakQueuedBytes int64
	WriteBlocked    time.Duration
	Writes          int64
	MaxWrite        time.Duration
	RepairFrames    int64
	RepairBytes     int64
}

// Outbound snapshots every peer's outbound queue.
func (in *Instruments) Outbound() map[peer.ID]OutboundStat {
	in.mu.Lock()
	defer in.mu.Unlock()
	m := make(map[peer.ID]OutboundStat, len(in.out))
	for p, o := range in.out {
		m[p] = *o
	}
	return m
}

// WholeBytes is the bytes of the RPCs read whole since the start, each with its length prefix.
func (in *Instruments) WholeBytes() int64 {
	in.mu.Lock()
	defer in.mu.Unlock()
	return in.whole
}

// UploadStat is one node's written bytes since the last reset, counted at the stream write: a frame a queue never
// wrote never counts. A field's bytes include its protobuf tag and length; Other is the rest of the write: the
// length prefix, subscriptions and the RPC's own control framing.
//
// The split into pushes and answers is derived: a write to a peer is an answer when that peer had asked, by an IWANT
// the router handled, for every frame it carries, and a push otherwise. (The earlier fork marked the RPCs that its
// IWANT handler made.) Plain gossipsub pushes a message to a peer only as it first delivers or publishes it, and
// announces it only after that, so a peer cannot have asked for a frame before the push of it; the derivation can
// count a push as an answer only where that order breaks, never an answer as a push. The lines that print the split
// say "derived".
//
// BoundFrames and BoundBytes are the split's bound B: the frames (and their bytes) counted as answers that the router
// did not queue while handling an IWANT from that peer for them. Gossipsub answers an IWANT in the step that handles
// it, so a frame queued then is an IWANT answer, and B is the derivation's whole excess over the true answers. By the
// order above it is 0 on plain gossipsub; a B above 0 is a finding.
//
// IHaveBitmaps, IWantAsks and IDontWantBitmaps stay zero: they counted the earlier fork's HAVE bitmaps and asks by
// index, which no router here sends; the lines that print them keep their form for the move's comparison.
type UploadStat struct {
	PushBytes, AnswerBytes                        int64 // frames sent unasked, and IWANT answers
	PushFrames, AnswerFrames                      int64
	PushRPCs, AnswerRPCs                          int64 // writes carrying at least one frame of the class
	MaxPushFrames, MaxAnswerFrames                int   // the most frames of the class in one write
	IHaveBytes, IWantBytes, IDontWantBytes        int64
	GraftPruneBytes, OtherBytes, Writes, AllBytes int64
	// The ids written in each control kind.
	IHaveIDs, IHaveBitmaps, IWantIDs, IWantAsks, IDontWantIDs, IDontWantBitmaps int64
	BoundFrames, BoundBytes                                                     int64 // B, the split's bound
}

type uploadCounter struct {
	s UploadStat
	// pushTo is the pushed frames written to each peer, so the harness can tell who drew the pushes.
	pushTo map[peer.ID]int64
	// pushPerFrame is how many writes pushed each frame (by message id), unasked: the push budget the harness checks
	// against the spec's (xcheck_test.go).
	pushPerFrame map[string]int32
	// When the writes left, for a node's timeline of its sends: the writes that carried IHAVE ids, pushed frames and
	// answers, each list capped at uploadTimesCap.
	ihaveAt, pushAt, answerAt []time.Time
	// asksIn and asksInMesh count the ask ids the node received, all and from its mesh peers.
	asksIn, asksInMesh int64
}

const uploadTimesCap = 1 << 14

func appendCapped(ts []time.Time, t time.Time) []time.Time {
	if len(ts) >= uploadTimesCap {
		return ts
	}
	return append(ts, t)
}

// fieldSize is a length-delimited field of n bytes with a one-byte tag.
func fieldSize(n int) int64 {
	return int64(1 + protowire.SizeVarint(uint64(n)) + n) // lint:ignore uintcast -- a message size.
}

func (u *uploadCounter) note(rpc *pubsub.RPC, written int64, to peer.ID, answer bool, id func(*pb.Message) string) {
	var frames, fbytes int64
	for _, m := range rpc.Publish {
		frames++
		fbytes += fieldSize(proto.Size(m))
	}
	var ihave, iwant, idw, gp int64
	var ihaveIDs, iwantIDs, idwIDs int64
	if c := rpc.Control; c != nil {
		for _, x := range c.Ihave {
			ihave += fieldSize(proto.Size(x))
			ihaveIDs += int64(len(x.GetMessageIDs()))
		}
		for _, x := range c.Iwant {
			iwant += fieldSize(proto.Size(x))
			iwantIDs += int64(len(x.GetMessageIDs()))
		}
		for _, x := range c.Idontwant {
			idw += fieldSize(proto.Size(x))
			idwIDs += int64(len(x.GetMessageIDs()))
		}
		for _, x := range c.Graft {
			gp += fieldSize(proto.Size(x))
		}
		for _, x := range c.Prune {
			gp += fieldSize(proto.Size(x))
		}
	}
	now := time.Now()
	if ihaveIDs > 0 {
		u.ihaveAt = appendCapped(u.ihaveAt, now)
	}
	if frames > 0 {
		if answer {
			u.answerAt = appendCapped(u.answerAt, now)
		} else {
			u.pushAt = appendCapped(u.pushAt, now)
		}
	}
	s := &u.s
	s.Writes++
	s.AllBytes += written
	if frames > 0 {
		if answer {
			s.AnswerBytes, s.AnswerFrames, s.AnswerRPCs = s.AnswerBytes+fbytes, s.AnswerFrames+frames, s.AnswerRPCs+1
			s.MaxAnswerFrames = max(s.MaxAnswerFrames, len(rpc.Publish))
		} else {
			s.PushBytes, s.PushFrames, s.PushRPCs = s.PushBytes+fbytes, s.PushFrames+frames, s.PushRPCs+1
			s.MaxPushFrames = max(s.MaxPushFrames, len(rpc.Publish))
			if u.pushTo == nil {
				u.pushTo = make(map[peer.ID]int64)
			}
			u.pushTo[to] += frames
			if u.pushPerFrame == nil {
				u.pushPerFrame = make(map[string]int32)
			}
			for _, m := range rpc.Publish {
				u.pushPerFrame[id(m)]++
			}
		}
	}
	s.IHaveIDs += ihaveIDs
	s.IWantIDs += iwantIDs
	s.IDontWantIDs += idwIDs
	s.IHaveBytes += ihave
	s.IWantBytes += iwant
	s.IDontWantBytes += idw
	s.GraftPruneBytes += gp
	s.OtherBytes += written - fbytes - ihave - iwant - idw - gp
}

// bound adds frames counted as answers that were not queued as answers to B.
func (u *uploadCounter) bound(frames, bytes int64) {
	u.s.BoundFrames += frames
	u.s.BoundBytes += bytes
}

// Upload is the written bytes by class since the last ResetUpload.
func (in *Instruments) Upload() UploadStat {
	in.mu.Lock()
	defer in.mu.Unlock()
	return in.up.s
}

// PushFramesTo is the pushed frames written to each peer since the last ResetUpload.
func (in *Instruments) PushFramesTo() map[peer.ID]int64 {
	in.mu.Lock()
	defer in.mu.Unlock()
	out := make(map[peer.ID]int64, len(in.up.pushTo))
	for k, v := range in.up.pushTo {
		out[k] = v
	}
	return out
}

// PushPerFrame is, per frame id, how many writes pushed it unasked since the last ResetUpload.
func (in *Instruments) PushPerFrame() map[string]int32 {
	in.mu.Lock()
	defer in.mu.Unlock()
	out := make(map[string]int32, len(in.up.pushPerFrame))
	for k, v := range in.up.pushPerFrame {
		out[k] = v
	}
	return out
}

// UploadTimes is when the writes carrying IHAVE ids, pushed frames and answers left, since the last ResetUpload (each
// list capped).
func (in *Instruments) UploadTimes() (ihave, push, answer []time.Time) {
	in.mu.Lock()
	defer in.mu.Unlock()
	return append([]time.Time(nil), in.up.ihaveAt...), append([]time.Time(nil), in.up.pushAt...),
		append([]time.Time(nil), in.up.answerAt...)
}

// AsksReceived is the ask ids received since the last ResetUpload, all and from mesh peers.
func (in *Instruments) AsksReceived() (all, fromMesh int64) {
	in.mu.Lock()
	defer in.mu.Unlock()
	return in.up.asksIn, in.up.asksInMesh
}

// ResetUpload starts the upload count afresh.
func (in *Instruments) ResetUpload() {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.up = uploadCounter{}
}

// ihaveBuckets is the histogram width; the last bucket is "that many or more".
const ihaveBuckets = 256

// AnnounceRate is the announce rate, a histogram over (peer, heartbeat) pairs: how many RPCs bearing any control a
// node received from the peer within one of its heartbeats, which is the count gossipsub compares with
// MaxIHaveMessages, and how many of those carried IHAVEs to the router's handler. Shared by every node of a cell, so
// one snapshot describes the whole population.
type AnnounceRate struct {
	all    [ihaveBuckets]atomic.Int64 // RPCs bearing any control
	ihave  [ihaveBuckets]atomic.Int64 // of those, the ones that carried an IHAVE
	pairs  atomic.Int64
	rpcs   atomic.Int64
	ihaves atomic.Int64
	maxAll atomic.Int64
	maxIH  atomic.Int64

	mu    sync.Mutex
	nodes map[int]*Instruments // the instruments by node index, for the hooks that replace InstrumentHooks
}

// Register keeps node i's instruments for the hooks that run in place of InstrumentHooks (seacast-go's binding's).
func (s *AnnounceRate) Register(i int, in *Instruments) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.nodes == nil {
		s.nodes = make(map[int]*Instruments)
	}
	s.nodes[i] = in
}

// Node is node i's instruments, as the harness last installed them; nil if it installed none.
func (s *AnnounceRate) Node(i int) *Instruments {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.nodes[i]
}

// Reset drops everything recorded so far. The harness calls it at publish, so the histogram describes the measured
// diffusion rather than the mesh-settle heartbeats before it.
func (s *AnnounceRate) Reset() {
	for i := range s.all {
		s.all[i].Store(0)
		s.ihave[i].Store(0)
	}
	s.pairs.Store(0)
	s.rpcs.Store(0)
	s.ihaves.Store(0)
	s.maxAll.Store(0)
	s.maxIH.Store(0)
}

func (s *AnnounceRate) Observe(all, ihave int) {
	if all <= 0 {
		return
	}
	s.pairs.Add(1)
	s.rpcs.Add(int64(all))
	s.ihaves.Add(int64(ihave))
	s.all[min(all, ihaveBuckets-1)].Add(1)
	s.ihave[min(ihave, ihaveBuckets-1)].Add(1)
	for cur := s.maxAll.Load(); int64(all) > cur && !s.maxAll.CompareAndSwap(cur, int64(all)); cur = s.maxAll.Load() {
	}
	for cur := s.maxIH.Load(); int64(ihave) > cur && !s.maxIH.CompareAndSwap(cur, int64(ihave)); cur = s.maxIH.Load() {
	}
}

// Quantile is the q-th quantile of the per-(peer, heartbeat) RPC count; ihaveOnly restricts it to the RPCs that
// carried an IHAVE.
func (s *AnnounceRate) Quantile(q float64, ihaveOnly bool) int {
	b := &s.all
	if ihaveOnly {
		b = &s.ihave
	}
	total := int64(0)
	for i := range b {
		total += b[i].Load()
	}
	if total == 0 {
		return 0
	}
	want, seen := int64(float64(total)*q), int64(0)
	for i := range b {
		seen += b[i].Load()
		if seen > want {
			return i
		}
	}
	return ihaveBuckets - 1
}

// Over is the share of (peer, heartbeat) pairs whose count exceeded n: the share the limit would have cut at
// MaxIHaveMessages = n.
func (s *AnnounceRate) Over(n int, ihaveOnly bool) float64 {
	b := &s.all
	if ihaveOnly {
		b = &s.ihave
	}
	total, over := int64(0), int64(0)
	for i := range b {
		c := b[i].Load()
		total += c
		if i > n {
			over += c
		}
	}
	if total == 0 {
		return 0
	}
	return float64(over) / float64(total)
}

// Counts is the pairs observed, the control RPCs and the IHAVE-bearing ones they hold, and the largest count of each
// in one pair.
func (s *AnnounceRate) Counts() (pairs, rpcs, ihaves, maxAll, maxIHave int64) {
	return s.pairs.Load(), s.rpcs.Load(), s.ihaves.Load(), s.maxAll.Load(), s.maxIH.Load()
}

// HookedBy tells the instruments that the router runs hooks that claim the topics claims names, in place of
// InstrumentHooks: those hooks call Beat, OffersLeft and AsksLeft.
func (in *Instruments) HookedBy(claims func(topic string) bool) {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.hooked, in.claims = true, claims
}
