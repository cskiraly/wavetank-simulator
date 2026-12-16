// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

// Pair cells: each slot publishes two payloads of the configured size at once, a and b,
// in one batch, a's frames first. SEGMENT_PAIR=one puts both on the segment topic (two groups on
// one mesh); SEGMENT_PAIR=topics puts b on a second topic every node joins (two meshes over one
// connection graph, one rpcQueue per peer). SEGMENT_PAIR_PRIO=1 gives a's frames the lower
// priority class at every writer's pop (the fork's WithFrameClass); SEGMENT_PAIR_PRIO=hose also
// grants each freed hose slot to the waiting writer with the lowest class (WithFrameClassGrants).
// SEGMENT_PAIR_RELEASE=<m> makes the class completion-aware per peer: a's frames lose their
// priority toward a peer the dispatch projection takes to within m frames of completing a
// (WithFrameClassRelease); it needs the priority and SEGMENT_HAVE_PROJECT. (In Wavetank the three
// priority knobs, SEGMENT_PAIR_PRIO, SEGMENT_PAIR_RELEASE and SEGMENT_PAIR_PRIO_SCOPE, are refused:
// the frame classes were the old pubsub fork's.)
//
// SEGMENT_PAIR=joint codes the pair as one group (Config.buildJoint): a's systematic frames, then
// b's, then parity. SEGMENT_PAIR_UEP=u takes the first u parity frames as a's own (unequal
// protection: an expanding-window code, a's window inside the whole's); the rest stay over both.
// The harness counts frames rather than decoding, so the code is taken generic per window: a
// decodes from Ka of its window (its systematic frames and its own parity), or once it holds every
// systematic frame of a, or with the whole; the whole decodes once it holds K in all, Ka of a's
// window and the joint parity together, and Kb of b's. The priority class is a's window: frames
// 0 in it, 1 outside. SEGMENT_PAIR_PRIO_SCOPE=pull applies it to pull answers alone;
// SEGMENT_PAIR_PRIO_SCOPE=source installs it at the publisher alone, relays neutral.
// SEGMENT_PAIR_ORDER=window publishes a joint group window-first: a's systematic frames and a's own
// parity, then b's systematic frames and the joint parity (index order otherwise). A node's completion, as the
// driver counts it, is the later of its two groups; each group's own completion is reported in
// the pair line.

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
)

// Pair is a pair cell's per-variant state.
type Pair struct {
	Mode       string // "one" or "topics"
	Prio       bool
	Grants     bool
	PullOnly   bool
	SourceOnly bool
	// WindowFirst publishes a joint group's a-window (systematic and own parity) before anything else.
	WindowFirst bool
	Release     int
	// Uep is the parity frames that are a's own under SEGMENT_PAIR=joint; Ka and K are a's
	// systematic count and the group's K there.
	Uep, Ka, K int
	// AtSys is each node's instant of holding every systematic frame of a (joint only).
	AtSys map[int]time.Time
	// Split is a's frame count: arm indices below it are a's; Need is one group's completion.
	Split, Need int
	// RootB is b's group root this message, which the one-topic class reads.
	RootB atomic.Pointer[string]
	mu    sync.Mutex
	// At is each node's completion of a and of b this message, absolute; zero when not reached.
	At [2]map[int]time.Time
}

func PairTopicB() string { return workload.Topic() + "/b" }

// PairFromEnv reads SEGMENT_PAIR and its knobs; nil when the cell is not a pair.
func PairFromEnv(t TB) *Pair {
	t.Helper()
	mode := scenario.Getenv("SEGMENT_PAIR")
	// The priority classes are the old pubsub fork's (WithFrameClass, WithFrameClassGrants,
	// WithFrameClassPullOnly, WithFrameClassRelease), which aren't in Wavetank; so a pair cell runs
	// without them, and its line's priority fields stay empty.
	for _, k := range []string{"SEGMENT_PAIR_PRIO", "SEGMENT_PAIR_RELEASE", "SEGMENT_PAIR_PRIO_SCOPE"} {
		if scenario.Getenv(k) != "" {
			t.Fatalf("%s is not in Wavetank: the old pubsub fork's frame classes aren't", k)
		}
	}
	if mode == "" {
		return nil
	}
	if mode != "one" && mode != "topics" && mode != "joint" {
		t.Fatalf("bad SEGMENT_PAIR %q (want one, topics or joint)", mode)
	}
	for _, k := range []string{"SEGMENT_WARMUP", "SEGMENT_HAVE_PREDICT_MS", "SEGMENT_HAVE_PREDICT_PEER", "SEGMENT_TAIL_HEDGE_K",
		"SEGMENT_STOP_PULL_H", "SEGMENT_FAIL_PUBLISH_NARROW", "SEGMENT_FAIL_PUBLISH_WITHHOLD", "SEGMENT_PUBLISH_MODE", "SEGMENT_GROUP_PUSH"} {
		if scenario.Getenv(k) != "" {
			t.Fatalf("SEGMENT_PAIR does not run with %s", k)
		}
	}
	p := &Pair{Mode: mode}
	if v := scenario.Getenv("SEGMENT_PAIR_UEP"); v != "" {
		u, err := strconv.Atoi(v)
		if err != nil || u < 1 || mode != "joint" {
			t.Fatalf("bad SEGMENT_PAIR_UEP %q (want >= 1, with SEGMENT_PAIR=joint)", v)
		}
		p.Uep = u
	}
	switch v := scenario.Getenv("SEGMENT_PAIR_ORDER"); v {
	case "":
	case "window":
		if mode != "joint" {
			t.Fatal("SEGMENT_PAIR_ORDER=window needs SEGMENT_PAIR=joint")
		}
		p.WindowFirst = true
	default:
		t.Fatalf("bad SEGMENT_PAIR_ORDER %q (want window)", v)
	}
	return p
}

// PairArm is a and b as one arm: b's indices follow a's.
func PairArm(a, b WireArm) WireArm {
	u := WireArm{Name: a.Name + "+pair", Total: a.Total + b.Total, Max: max(a.Max, b.Max), Need: a.CompleteAt() + b.CompleteAt()}
	u.Msgs = append(append(u.Msgs, a.Msgs...), b.Msgs...)
	u.Known = make(map[trace.Digest]int, len(u.Msgs))
	for d, i := range a.Known {
		u.Known[d] = i
	}
	for d, i := range b.Known {
		u.Known[d] = len(a.Msgs) + i
	}
	return u
}

// set installs message m's pair as the variant's arm: a is the cell's message m, b the same
// build at m+100 (its own content and slot).
func (p *Pair) set(t TB, v *MeshVariant, a WireArm, m int) {
	if p.Mode == "joint" {
		arm, ka := v.buildJoint(t, m)
		if p.Uep > len(arm.Msgs)-arm.CompleteAt() {
			t.Fatalf("SEGMENT_PAIR_UEP %d exceeds the group's %d parity frames", p.Uep, len(arm.Msgs)-arm.CompleteAt())
		}
		v.Arm = arm
		p.Ka, p.K, p.Split, p.Need = ka, arm.CompleteAt(), ka, arm.CompleteAt()
		p.mu.Lock()
		p.At = [2]map[int]time.Time{{}, {}}
		p.AtSys = map[int]time.Time{}
		p.mu.Unlock()
		return
	}
	wb, b, _ := v.build(t, m+100)
	if v.ArmName == "whole" {
		b = wb
	}
	if a.CompleteAt() != b.CompleteAt() || len(a.Msgs) != len(b.Msgs) {
		t.Fatalf("pair halves differ: %d/%d vs %d/%d frames", a.CompleteAt(), len(a.Msgs), b.CompleteAt(), len(b.Msgs))
	}
	v.Arm = PairArm(a, b)
	p.Split, p.Need = len(a.Msgs), a.CompleteAt()
	if ids := b.IDs(); len(ids) > 0 {
		if root, _, ok := haveIndexOf(ids[0]); ok {
			p.RootB.Store(&root)
		}
	}
	p.mu.Lock()
	p.At = [2]map[int]time.Time{{}, {}}
	p.mu.Unlock()
}

// InWindowA says whether joint frame i is in a's window: a systematic frame of a, or a's own parity.
func (p *Pair) InWindowA(i int) bool {
	return i < p.Ka || (i >= p.K && i < p.K+p.Uep)
}

// JointDone reads the counting rule: a's completion (by its systematic frames, its window, or the
// whole) and the whole's, from the frames held in each part.
func (p *Pair) JointDone(sa, sb, pa, pj int) (sys, a, whole bool) {
	kb := p.K - p.Ka
	whole = sa+pa+sb+pj >= p.K && sa+pa+pj >= p.Ka && sb+pj >= kb
	sys = sa == p.Ka
	return sys, sys || sa+pa >= p.Ka || whole, whole
}

// watchJoint is watchNode for a joint pair: one subscription, one group.
func (p *Pair) watchJoint(ctx context.Context, v *MeshVariant, idx int, ps *pubsub.PubSub, sub *pubsub.Subscription) bool {
	arm := v.Arm
	seen := make(map[trace.Digest]bool, len(arm.Msgs))
	var sa, sb, pa, pj int
	var sysDone, aDone bool
	for {
		msg, err := sub.Next(ctx)
		if err != nil {
			return false
		}
		d := trace.DigestOf(msg.Data)
		i, ok := arm.Known[d]
		if !ok || seen[d] {
			continue
		}
		seen[d] = true
		switch {
		case i < p.Ka:
			sa++
		case i < p.K:
			sb++
		case i < p.K+p.Uep:
			pa++
		default:
			pj++
		}
		if v.StopPull {
			v.Gate(idx).Delivered(msg.ID, len(seen))
		}
		sys, a, whole := p.JointDone(sa, sb, pa, pj)
		now := time.Now()
		p.mu.Lock()
		if sys && !sysDone {
			sysDone = true
			p.AtSys[idx] = now
		}
		if a && !aDone {
			aDone = true
			p.At[0][idx] = now
		}
		if whole {
			p.At[1][idx] = now
		}
		p.mu.Unlock()
		if whole {
			break
		}
	}
	if v.StopPull {
		v.Gate(idx).Done.Store(true)
	}
	return true
}

// joinB joins and subscribes every node to the second topic.
func (p *Pair) joinB(t TB, nw *network.Network) ([]*pubsub.Topic, []*pubsub.Subscription, func()) {
	return network.JoinAndSubscribe(t, nw, PairTopicB(), false)
}

// watchNode reads one node's subscriptions until both groups complete. The stop-pull gate files
// each group as past when it completes, so the node declines its late announcements while the
// other group is still pulled; the completed group's HAVE of every index goes out at once.
func (p *Pair) watchNode(ctx context.Context, v *MeshVariant, idx int, ps *pubsub.PubSub, subs []*pubsub.Subscription) bool {
	arm := v.Arm
	type got struct {
		msg   *pubsub.Message
		topic string
	}
	ch := make(chan got, 64)
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	for _, sub := range subs {
		go func(sub *pubsub.Subscription) {
			for {
				msg, err := sub.Next(rctx)
				if err != nil {
					return
				}
				select {
				case ch <- got{msg, sub.Topic()}:
				case <-rctx.Done():
					return
				}
			}
		}(sub)
	}
	seen := make(map[trace.Digest]bool, len(arm.Msgs))
	var count [2]int
	var done [2]bool
	for !done[0] || !done[1] {
		var g got
		select {
		case g = <-ch:
		case <-ctx.Done():
			return false
		}
		d := trace.DigestOf(g.msg.Data)
		i, ok := arm.Known[d]
		if !ok || seen[d] {
			continue
		}
		seen[d] = true
		h := 0
		if i >= p.Split {
			h = 1
		}
		count[h]++
		if v.StopPull {
			v.Gate(idx).Delivered(g.msg.ID, len(seen))
		}
		if done[h] || count[h] < p.Need {
			continue
		}
		done[h] = true
		p.mu.Lock()
		p.At[h][idx] = time.Now()
		p.mu.Unlock()
		root, _, rok := haveIndexOf(g.msg.ID)
		if v.StopPull && rok {
			v.Gate(idx).CompleteGroup(root)
		}
	}
	if v.StopPull {
		v.Gate(idx).Done.Store(true)
	}
	return true
}

// publish sends a and b from the publisher in one batch, a first; b on the second topic under
// SEGMENT_PAIR=topics.
func (p *Pair) publish(ctx context.Context, v *MeshVariant, topicA, topicB *pubsub.Topic, ps *pubsub.PubSub) error {
	var batch pubsub.MessageBatch
	if p.WindowFirst {
		var order []int
		for i := range v.Arm.Msgs {
			if p.InWindowA(i) {
				order = append(order, i)
			}
		}
		for i := range v.Arm.Msgs {
			if !p.InWindowA(i) {
				order = append(order, i)
			}
		}
		for _, i := range order {
			if err := topicA.AddToBatch(ctx, &batch, v.Arm.Msgs[i]); err != nil {
				return err
			}
		}
		return ps.PublishBatch(&batch)
	}
	for mi, m := range v.Arm.Msgs {
		topic := topicA
		if mi >= p.Split && p.Mode == "topics" {
			topic = topicB
		}
		if err := topic.AddToBatch(ctx, &batch, m); err != nil {
			return err
		}
	}
	return ps.PublishBatch(&batch)
}

// Line is the pair's report: each group's p50/p99 over the receivers, and the gap b - a.
func (p *Pair) Line(start time.Time, pub, n int) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	q := func(h int) string {
		var xs []time.Duration
		for i := range n {
			if i == pub {
				continue
			}
			if at, ok := p.At[h][i]; ok {
				xs = append(xs, at.Sub(start))
			} else {
				xs = append(xs, time.Duration(1<<62))
			}
		}
		sort.Slice(xs, func(a, b int) bool { return xs[a] < xs[b] })
		pick := func(f float64) string {
			x := xs[int(f*float64(len(xs)-1))]
			if x == time.Duration(1<<62) {
				return "cens"
			}
			return fmt.Sprint(x.Milliseconds())
		}
		return fmt.Sprintf("p50 %s p90 %s p99 %s", pick(0.5), pick(0.9), pick(0.99))
	}
	sysLine := ""
	if p.Mode == "joint" {
		var xs []time.Duration
		for i := range n {
			if i == pub {
				continue
			}
			if at, ok := p.AtSys[i]; ok {
				xs = append(xs, at.Sub(start))
			} else {
				xs = append(xs, time.Duration(1<<62))
			}
		}
		sort.Slice(xs, func(a, b int) bool { return xs[a] < xs[b] })
		pick := func(f float64) string {
			x := xs[int(f*float64(len(xs)-1))]
			if x == time.Duration(1<<62) {
				return "cens"
			}
			return fmt.Sprint(x.Milliseconds())
		}
		sysLine = fmt.Sprintf("; a by its systematic frames p50 %s p90 %s p99 %s ms (uep %d)", pick(0.5), pick(0.9), pick(0.99), p.Uep)
	}
	prio := ""
	if p.Grants {
		prio = " prio+grants"
	} else if p.Prio {
		prio = " prio"
	}
	if p.PullOnly {
		prio += "-pull"
	}
	if p.SourceOnly {
		prio += "-source"
	}
	if p.WindowFirst {
		prio += " window-first"
	}
	if p.Release > 0 {
		prio += fmt.Sprintf("+release%d", p.Release)
	}
	return fmt.Sprintf("pair %s%s: a %s ms; b %s ms%s", p.Mode, prio, q(0), q(1), sysLine)
}

// haveIndexOf is the HAVE bitmap's view of a structured id: the group root and the index.
func haveIndexOf(mid string) (string, uint32, bool) {
	k, ok := workload.KeyOfID(mid)
	if !ok {
		return "", 0, false
	}
	return string(k.Group[:]), k.Index, true
}
