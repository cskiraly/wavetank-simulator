// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package diag

// The ask tracer (SEGMENT_ASK_TRACE=1): every IWANT id a node receives, classed against the
// message in flight. Built to find why the publisher of a multi-message cell's later messages is
// asked more and more: whether the asks name the current group at all (a scoping fault
// would ask for an earlier group's frames), whether the asker asks again for what it already
// asked, whether the frame was already queued to the asker, and whether the asker had completed.

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/report"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
)

type askEvent struct {
	From    peer.ID
	At      time.Time
	ByIndex bool // named by HAVE index, not by message id
	Current bool // the id is a frame of the message in flight
	Repeat  bool // the asker had asked this node for the same frame already
	Queued  bool // this node had queued the frame to the asker before the ask
}

// AskTracer is one node's ask log; a RawTracer next to the recording one.
type AskTracer struct {
	trace.Noop // the RawTracer events it doesn't read
	Mu         sync.Mutex
	group      string
	known      map[trace.Digest]int
	sent       map[peer.ID]map[uint32]bool
	asked      map[peer.ID]map[string]bool
	Asks       []askEvent
}

func NewAskTracer() *AskTracer { return &AskTracer{} }

// SetMessage starts the log for the message whose frames are arm, in group root.
func (a *AskTracer) SetMessage(known map[trace.Digest]int, ids []string) {
	a.Mu.Lock()
	defer a.Mu.Unlock()
	a.group, a.known = "", known
	if len(ids) > 0 {
		if k, ok := workload.KeyOfID(ids[0]); ok {
			a.group = string(k.Group[:])
		}
	}
	a.sent = make(map[peer.ID]map[uint32]bool)
	a.asked = make(map[peer.ID]map[string]bool)
	a.Asks = nil
}

func (a *AskTracer) RecvRPC(rpc *pubsub.RPC) {
	if rpc == nil || rpc.GetControl() == nil || len(rpc.GetControl().GetIwant()) == 0 {
		return
	}
	from := rpc.From()
	now := time.Now()
	a.Mu.Lock()
	defer a.Mu.Unlock()
	if a.asked == nil {
		return
	}
	for _, iw := range rpc.GetControl().GetIwant() {
		for _, mid := range iw.GetMessageIDs() {
			e := askEvent{From: from, At: now}
			var root string
			var idx uint32
			// The old pubsub fork's asks by HAVE index (e.ByIndex) don't exist in Wavetank: its
			// HAVE bitmaps aren't there, so ByIndex stays false and the line's figure reads 0.
			if k, ok := workload.KeyOfID(mid); ok {
				root, idx = string(k.Group[:]), k.Index
			} else {
				continue
			}
			e.Current = root == a.group
			key := fmt.Sprintf("%x/%d", root, idx)
			if a.asked[from] == nil {
				a.asked[from] = make(map[string]bool)
			}
			e.Repeat = a.asked[from][key]
			a.asked[from][key] = true
			e.Queued = e.Current && a.sent[from][idx]
			a.Asks = append(a.Asks, e)
		}
	}
}

func (a *AskTracer) SendRPC(rpc *pubsub.RPC, p peer.ID) {
	if rpc == nil || len(rpc.GetPublish()) == 0 {
		return
	}
	a.Mu.Lock()
	defer a.Mu.Unlock()
	if a.sent == nil {
		return
	}
	for _, m := range rpc.GetPublish() {
		if idx, ok := a.known[trace.DigestOf(m.GetData())]; ok {
			if a.sent[p] == nil {
				a.sent[p] = make(map[uint32]bool)
			}
			a.sent[p][uint32(idx)] = true // lint:ignore uintcast -- a frame index, bounded by the arm.
		}
	}
}

// AskLine summarises the asks the nodes in set received: how many name the current message,
// by index or by id, repeats, frames already queued to the asker, asks from askers that had
// completed (compAt, relative to start), askers in the node's mesh, and the ask's age.
func AskLine(name string, set []int, ats []*AskTracer, tracers []*trace.RecordingTracer, idx map[peer.ID]int, compAt []time.Duration, start time.Time) string {
	var n, byIndex, stale, repeat, queued, done, inMesh int
	var ages []float64
	askers := map[peer.ID]bool{}
	for _, i := range set {
		a := ats[i]
		if a == nil {
			continue
		}
		mesh := map[peer.ID]bool{}
		for _, p := range tracers[i].MeshPeerIDs() {
			mesh[p] = true
		}
		a.Mu.Lock()
		for _, e := range a.Asks {
			n++
			if e.ByIndex {
				byIndex++
			}
			if !e.Current {
				stale++
			}
			if e.Repeat {
				repeat++
			}
			if e.Queued {
				queued++
			}
			if j, ok := idx[e.From]; ok && compAt[j] > 0 && e.At.Sub(start) >= compAt[j] {
				done++
			}
			if mesh[e.From] {
				inMesh++
			}
			askers[e.From] = true
			ages = append(ages, float64(e.At.Sub(start)))
		}
		a.Mu.Unlock()
	}
	sort.Float64s(ages)
	pct := func(c int) string {
		if n == 0 {
			return "-"
		}
		return fmt.Sprintf("%.0f%%", 100*float64(c)/float64(n))
	}
	var b strings.Builder
	fmt.Fprintf(&b, "asks [%s %d]: ids %d from %d askers; by index %s; other group %s; repeat %s; already queued to the asker %s; asker complete %s; asker in mesh %s; age p50 %s p90 %s",
		name, len(set), n, len(askers), pct(byIndex), pct(stale), pct(repeat), pct(queued), pct(done), pct(inMesh),
		msOf(quantile(ages, 0.5)), msOf(quantile(ages, 0.9)))
	return b.String()
}

// quantile is report.Quantile: the nearest-rank quantile of a sorted slice.
func quantile(sorted []float64, p float64) float64 { return report.Quantile(sorted, p) }

// msOf is report.Ms: nanoseconds as a float, in whole milliseconds.
func msOf(v float64) string { return report.Ms(v) }

// The pull tracer (SEGMENT_PULL_TRACE=<node>[,<node>...], its events written to
// SEGMENT_PULL_TRACE_OUT=<file.tsv>): one node's pulls of the payload, event by event. It records
// the offers the node receives, the asks it sends and to whom, the copies that arrive and from
// whom, and the asks it receives. (The old pubsub fork also gave it the HAVE bitmaps' holdings and
// claims, and the router's commitment events through WithPullObserver; neither is in Wavetank, so
// their kinds never occur.) Built to find out why some nodes stop at about 40 of 128 segments
// beside the columns while their mesh peers complete.

type pullEvent struct {
	at      time.Time
	kind    string
	peer    peer.ID
	indices []uint32
}

// PullTracer is one node's pull log; a RawTracer, and the router's pull observer.
type PullTracer struct {
	trace.Noop // the RawTracer events it doesn't read
	mu         sync.Mutex
	group      string
	known      map[trace.Digest]int
	events     []pullEvent
}

// PullTraceNodes parses SEGMENT_PULL_TRACE: the traced nodes' indices, nil when unset.
func PullTraceNodes(t TB) map[int]bool {
	v := scenario.Getenv("SEGMENT_PULL_TRACE")
	if v == "" {
		return nil
	}
	out := map[int]bool{}
	for _, f := range strings.Split(v, ",") {
		i, err := strconv.Atoi(f)
		if err != nil || i < 0 {
			t.Fatalf("bad SEGMENT_PULL_TRACE %q (want node indices, comma-separated)", v)
		}
		out[i] = true
	}
	if scenario.Getenv("SEGMENT_PULL_TRACE_OUT") == "" {
		t.Fatal("SEGMENT_PULL_TRACE needs SEGMENT_PULL_TRACE_OUT, the events' file")
	}
	return out
}

// SetMessage starts the log for the payload whose frames are arm.
func (pt *PullTracer) SetMessage(known map[trace.Digest]int, ids []string) {
	pt.mu.Lock()
	defer pt.mu.Unlock()
	pt.group, pt.known, pt.events = "", known, nil
	if len(ids) > 0 {
		if k, ok := workload.KeyOfID(ids[0]); ok {
			pt.group = string(k.Group[:])
		}
	}
}

// indexOf is the payload index an id names, by structured id. (The old pubsub fork's asks by HAVE
// index and its HAVE bitmaps aren't in Wavetank.)
func (pt *PullTracer) indexOf(mid string) (uint32, bool) {
	if k, ok := workload.KeyOfID(mid); ok && string(k.Group[:]) == pt.group {
		return k.Index, true
	}
	return 0, false
}

func (pt *PullTracer) addLocked(kind string, p peer.ID, idx []uint32) {
	pt.events = append(pt.events, pullEvent{at: time.Now(), kind: kind, peer: p, indices: idx})
}

func (pt *PullTracer) RecvRPC(rpc *pubsub.RPC) {
	if rpc == nil {
		return
	}
	from := rpc.From()
	pt.mu.Lock()
	defer pt.mu.Unlock()
	if pt.group == "" {
		return
	}
	for _, ih := range rpc.GetControl().GetIhave() {
		for _, mid := range ih.GetMessageIDs() {
			if i, ok := pt.indexOf(mid); ok {
				pt.addLocked("offer", from, []uint32{i})
			}
		}
	}
	for _, iw := range rpc.GetControl().GetIwant() {
		for _, mid := range iw.GetMessageIDs() {
			if i, ok := pt.indexOf(mid); ok {
				pt.addLocked("asked-by", from, []uint32{i})
			}
		}
	}
	for _, m := range rpc.GetPublish() {
		if i, ok := pt.known[trace.DigestOf(m.GetData())]; ok {
			pt.addLocked("data", from, []uint32{uint32(i)}) // lint:ignore uintcast -- a frame index, bounded by the arm.
		}
	}
}

func (pt *PullTracer) SendRPC(rpc *pubsub.RPC, p peer.ID) {
	if rpc == nil {
		return
	}
	pt.mu.Lock()
	defer pt.mu.Unlock()
	if pt.group == "" {
		return
	}
	for _, iw := range rpc.GetControl().GetIwant() {
		for _, mid := range iw.GetMessageIDs() {
			if i, ok := pt.indexOf(mid); ok {
				pt.addLocked("ask", p, []uint32{i})
			}
		}
	}
	for _, m := range rpc.GetPublish() {
		if i, ok := pt.known[trace.DigestOf(m.GetData())]; ok {
			pt.addLocked("data-out", p, []uint32{uint32(i)}) // lint:ignore uintcast -- a frame index, bounded by the arm.
		}
	}
}

// PullTraceReport writes each traced node's events to SEGMENT_PULL_TRACE_OUT (node, ms since the
// publish, kind, peer's node index, indices) and returns its summary line: what it received, from
// whom and until when; the indices offered to it never received, how many of those it asked for and
// how many it never asked; its asks unanswered; and the commitment events, with the last of each.
func PullTraceReport(t TB, tracers map[int]*PullTracer, hosts []peer.ID, start time.Time, need int) []string {
	idx := make(map[peer.ID]int, len(hosts))
	for i, h := range hosts {
		idx[h] = i
	}
	pi := func(p peer.ID) int {
		if i, ok := idx[p]; ok {
			return i
		}
		return -1
	}
	f, err := os.OpenFile(scenario.Getenv("SEGMENT_PULL_TRACE_OUT"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("SEGMENT_PULL_TRACE_OUT: %v", err)
	}
	defer func() { _ = f.Close() }()
	var lines []string
	nodes := make([]int, 0, len(tracers))
	for n := range tracers {
		nodes = append(nodes, n)
	}
	sort.Ints(nodes)
	for _, n := range nodes {
		pt := tracers[n]
		pt.mu.Lock()
		evs := append([]pullEvent(nil), pt.events...)
		pt.mu.Unlock()
		sort.SliceStable(evs, func(a, b int) bool { return evs[a].at.Before(evs[b].at) })
		held := map[uint32]time.Duration{}
		offered := map[uint32]bool{}
		asked := map[uint32]int{}
		answered := map[uint32]bool{}
		dataFrom := map[int]int{}
		kinds := map[string]int{}
		last := map[string]time.Duration{}
		for _, e := range evs {
			at := e.at.Sub(start)
			idxs := make([]string, len(e.indices))
			for k, x := range e.indices {
				idxs[k] = strconv.Itoa(int(x))
			}
			if _, err := fmt.Fprintf(f, "%d\t%.1f\t%s\t%d\t%s\n", n, float64(at)/float64(time.Millisecond), e.kind, pi(e.peer), strings.Join(idxs, ",")); err != nil {
				t.Fatalf("SEGMENT_PULL_TRACE_OUT: %v", err)
			}
			kinds[e.kind]++
			last[e.kind] = at
			for _, x := range e.indices {
				switch e.kind {
				case "data":
					if _, ok := held[x]; !ok {
						held[x] = at
					}
					answered[x] = true
					dataFrom[pi(e.peer)]++
				case "have", "offer":
					offered[x] = true
				case "ask", "lrask":
					asked[x]++
				}
			}
		}
		var missOffered, missAsked, missNeverAsked, askedUnanswered int
		for x := range offered {
			if _, ok := held[x]; ok {
				continue
			}
			missOffered++
			if asked[x] > 0 {
				missAsked++
			} else {
				missNeverAsked++
			}
		}
		for x := range asked {
			if !answered[x] {
				askedUnanswered++
			}
		}
		var lastData time.Duration
		for _, at := range held {
			lastData = max(lastData, at)
		}
		from := make([]string, 0, len(dataFrom))
		for p, c := range dataFrom {
			from = append(from, fmt.Sprintf("%d:%d", p, c))
		}
		sort.Strings(from)
		ks := make([]string, 0, len(kinds))
		for k := range kinds {
			ks = append(ks, k)
		}
		sort.Strings(ks)
		counts := make([]string, len(ks))
		for i, k := range ks {
			counts[i] = fmt.Sprintf("%s %d (last %s)", k, kinds[k], last[k].Round(time.Millisecond))
		}
		lines = append(lines, fmt.Sprintf("pull trace node %d: held %d of %d needed, the last at %s; copies from (peer:count) %s; offered and never held %d (asked %d, never asked %d); asked and never answered %d indices; events: %s",
			n, len(held), need, lastData.Round(time.Millisecond), strings.Join(from, " "), missOffered, missAsked, missNeverAsked, askedUnanswered, strings.Join(counts, "; ")))
	}
	return lines
}
