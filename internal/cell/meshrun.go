// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

// The payload cell's run: settle, warm-up, pre-publish, watch and publish.

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/diag"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
)

// MeshRun is the shared-topic variant's live cell state.
type MeshRun struct {
	v          *MeshVariant
	nw         *network.Network
	Topics     []*pubsub.Topic
	Subs       []*pubsub.Subscription
	cancelSubs func()
	n          int
	// topicsB and subsB are the second topic of a SEGMENT_PAIR=topics cell.
	topicsB []*pubsub.Topic
	subsB   []*pubsub.Subscription
}

func (r *MeshRun) Settle(t TB, tracers []*trace.RecordingTracer) string {
	// Assert the mesh rather than trusting the sleep inside the join, and record the sizes: they
	// are the evidence that connectivity degree and mesh degree now differ, which is what makes
	// non-mesh peers exist.
	if r.v.das != nil {
		r.v.tracers = tracers
		return r.v.das.Settle(t, tracers)
	}
	if r.subsB != nil {
		return network.SummariseMesh(awaitMeshMany(t, tracers, 2, false))
	}
	// On the run's network, so that a partitioned cell's partitions check the mesh together.
	sum := network.SummariseMesh(awaitMeshOn(t, r.nw, tracers, false))
	r.v.tracers = tracers
	if r.v.payGo != nil && r.v.payGo.Waggle {
		// SEGMENT_SEACASTGO_WAGGLE: the binding's observers feed the tracers from here on.
		r.v.payGo.SettleWaggle(tracers)
	}
	if out := diag.TopoDumpOut(); out != "" {
		line, err := diag.WriteTopoDump(out, r.nw, r.v.Uplinks, r.v.geo)
		if err != nil {
			t.Fatalf("writing the topology dump: %v", err)
		}
		t.Logf("      %s", line)
	}
	if out := MeshDumpOut(); out != "" {
		lines, err := diag.WriteMeshDump(out, r.nw, tracers, r.v.geo)
		if err != nil {
			t.Fatalf("writing the mesh dump: %v", err)
		}
		for _, line := range lines {
			t.Logf("      %s", line)
		}
	}
	return sum
}

func (r *MeshRun) Cancel() { r.cancelSubs() }

// warmUp diffuses the warm arm and drains it from every subscription.
//
// Draining matters: the driver's watch goroutines read the same subscriptions afterwards, so a
// warm-up message left queued would be counted as the measured payload arriving instantly.
func (r *MeshRun) warmUp(t TB, ctx context.Context) {
	t.Helper()
	want := len(r.v.Warm.Msgs)
	var batch pubsub.MessageBatch
	for _, m := range r.v.Warm.Msgs {
		if err := r.Topics[0].AddToBatch(ctx, &batch, m); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if err := r.nw.Pubsubs[0].PublishBatch(&batch); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for i := 1; i < r.n; i++ {
		seen := make(map[trace.Digest]struct{}, want)
		for len(seen) < want {
			msg, err := r.Subs[i].Next(ctx)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			d := trace.DigestOf(msg.Data)
			if _, ok := r.v.Warm.Known[d]; !ok {
				t.Fatalf("node %d received a non-warm-up message during warm-up", i)
			}
			seen[d] = struct{}{}
		}
	}
	network.Settle(false)
}

// PrePublish starts the shared-topic variant's own co-resident background load: it competes for uplinks
// and queues during the whole diffusion. Cancelled with the run context via the driver's
// deferred cancel, which drains its goroutines before wg.Wait.
func (r *MeshRun) PrePublish(t TB, ctx context.Context, wg *sync.WaitGroup) {
	if len(r.v.Warm.Msgs) > 0 {
		r.warmUp(t, ctx)
	}
	bgSent, bgStop := startBackgroundTraffic(t, r.nw, ctx, wg)
	_ = bgStop // the run context's deferred cancel stops the goroutines; wg.Wait drains them.
	if bgSent != nil {
		t.Cleanup(func() {
			t.Logf("background traffic: %d B published/node-avg", bgSent.Load()/int64(r.n))
		})
		// Lead-in: let the background process reach steady state before the measured
		// publish, so the payload meets loaded queues rather than a cold start. Virtual
		// time, so the wait is free; without it, calibrated per-node intervals longer
		// than the diffusion window round the whole load down to zero.
		if d := scenario.Millis("SEGMENT_BG_LEADIN_MS", 0); d > 0 {
			time.Sleep(d)
		}
	}
}

// WatchNode reads one node's subscription until the arm's completion count of distinct known
// messages has arrived, driving the node's stop-pull gate and tail hedge on the way. False means
// the context ended first. MeshRun.Watch runs it for every receiver in-process; the Shadow node
// runs it once, for itself.
func (v *MeshVariant) WatchNode(ctx context.Context, idx int, ps *pubsub.PubSub, sub *pubsub.Subscription) bool {
	// (The old pubsub fork's signals from here are not in Wavetank: the HAVE bitmaps' claims ahead of
	// decode and at completion, the tail hedge's entry and progress, the predictive gate's replay and
	// the rebuilt frames' hand-over.)
	arm := v.Arm
	seen := make(map[trace.Digest]bool, len(arm.Msgs))
	for len(seen) < arm.CompleteAt() {
		msg, err := sub.Next(ctx)
		if err != nil {
			return false
		}
		if _, ok := arm.Known[trace.DigestOf(msg.Data)]; ok {
			seen[trace.DigestOf(msg.Data)] = true
			if v.StopPull {
				v.Gate(idx).Delivered(msg.ID, len(seen))
			}
		}
	}
	if v.StopPull {
		v.Gate(idx).Done.Store(true)
	}
	return true
}

func (r *MeshRun) Watch(ctx context.Context, wg *sync.WaitGroup, start time.Time, signal func(int, time.Duration)) {
	if r.v.payGo != nil {
		// SEGMENT_SEACASTGO_PAYLOAD: a node completes when its node completes the group (seacast-go's EvCompleted).
		r.v.payGo.Watch(ctx, wg, r.v.msgNum, r.v.pub, start, signal)
		return
	}
	// (The source privacy cards' stem, routes and stagger stay in the simulator's Prysm checkout.)
	if r.v.das != nil {
		r.v.das.Arm(wg, start)
	}
	// SEGMENT_TEST_SILENT_FAULTY (the honest-only gate's smoke, test only): the lowest-numbered faulty node
	// under a DAS fault never signals its completion, so the gate's wait ends on the honest nodes at the
	// horizon and cancels that node's watcher.
	silent := -1
	if scenario.Getenv("SEGMENT_TEST_SILENT_FAULTY") != "" {
		for i := range r.v.CompletionFaulty() {
			if i != r.v.pub && (silent < 0 || i < silent) {
				silent = i
			}
		}
		// SEGMENT_TEST_SILENT_NODE picks the node instead (any class), to split a smoke's effect by node.
		if n, err := strconv.Atoi(scenario.Getenv("SEGMENT_TEST_SILENT_NODE")); err == nil {
			silent = n
		}
	}
	for i := range r.n {
		if i == r.v.pub {
			continue
		}
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ok := false
			if r.v.das != nil {
				ok = r.v.das.WatchNode(ctx, idx, r.nw.Pubsubs[idx], r.nw.Hosts[idx].ID())
			} else if r.v.Pair != nil && r.v.Pair.Mode == "joint" {
				ok = r.v.Pair.watchJoint(ctx, r.v, idx, r.nw.Pubsubs[idx], r.Subs[idx])
			} else if r.v.Pair != nil {
				subs := []*pubsub.Subscription{r.Subs[idx]}
				if r.subsB != nil {
					subs = append(subs, r.subsB[idx])
				}
				ok = r.v.Pair.watchNode(ctx, r.v, idx, r.nw.Pubsubs[idx], subs)
			} else {
				ok = r.v.WatchNode(ctx, idx, r.nw.Pubsubs[idx], r.Subs[idx])
			}
			if ok && idx == silent {
				// The gate's smoke: this faulty node's completion is held back and (hold) its watcher
				// kept until its context ends, as a faulty node that never completes keeps it.
				if scenario.Getenv("SEGMENT_TEST_SILENT_FAULTY") == "hold" {
					<-ctx.Done()
				}
				return
			}
			if ok {
				signal(idx, time.Since(start))
			}
		}(i)
	}
}

func (r *MeshRun) Publish(ctx context.Context, t TB) error {
	if r.v.payGo != nil {
		// SEGMENT_SEACASTGO_PAYLOAD: the publisher's node publishes the group through its driver.
		return r.v.payGo.Publish(ctx, r.v.msgNum, r.v.pub)
	}
	arm := r.v.Arm
	if r.v.das != nil {
		return r.v.das.Publish(ctx, r.nw)
	}
	if r.v.Pair != nil {
		var topicB *pubsub.Topic
		if r.topicsB != nil {
			topicB = r.topicsB[r.v.pub]
		}
		return r.v.Pair.publish(ctx, r.v, r.Topics[r.v.pub], topicB, r.nw.Pubsubs[r.v.pub])
	}
	omit := FailPublishOmitLogged(t, len(arm.Msgs))
	if perPeer := SrcPerPeer(t); perPeer > 0 {
		if omit != nil {
			t.Fatal("SEGMENT_SRC_PER_PEER excludes SEGMENT_FAIL_PUBLISH_WITHHOLD")
		}
		omit = SrcPerPeerOmitLogged(t, len(arm.Msgs), perPeer*len(r.v.tracers[r.v.pub].MeshPeerIDs()))
	}
	// The last-piece screen's placement: the last w ids leave from h placed holders, not from
	// the publisher; they are published right after the batch, so the placed copies exist from
	// the start and only the source differs.
	narrowW, holders := NarrowHolders(t, r.n)
	narrowFrom := len(arm.Msgs) - narrowW
	if narrowW > 0 {
		if narrowW >= len(arm.Msgs) {
			t.Fatalf("SEGMENT_FAIL_PUBLISH_NARROW: %d of %d ids", narrowW, len(arm.Msgs))
		}
		t.Logf("failure exposure: the last %d ids published by %d placed holders %v, not by the publisher", narrowW, len(holders), holders)
		omitNarrow := make(map[int]bool, len(omit)+narrowW)
		for i := range omit {
			omitNarrow[i] = omit[i]
		}
		for mi := narrowFrom; mi < len(arm.Msgs); mi++ {
			omitNarrow[mi] = true
		}
		omit = omitNarrow
	}
	seedHolders := func() error {
		for mi := narrowFrom; narrowW > 0 && mi < len(arm.Msgs); mi++ {
			for _, h := range holders {
				if err := r.Topics[h].Publish(ctx, arm.Msgs[mi]); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := r.v.PublishFrom(ctx, r.Topics[r.v.pub], r.nw.Pubsubs[r.v.pub], omit); err != nil {
		return err
	}
	return seedHolders()
}

// PublishFrom sends the arm's messages from one node, the ids in omit left out: as one batch, or
// sequentially under SEGMENT_PUBLISH_MODE=fcfs. MeshRun.Publish wraps it with the last-piece
// screen's placed holders; the Shadow node, one process per node, calls it directly.
// SEGMENT_PUBLISH_MODE=fcfs is the batch-publishing counterfactual: segments published
// sequentially in index order, each fanning to the full mesh before the next enters —
// the in-order cut-through pipeline, with none of the batch's first-copy prioritisation
// or peer rotation. Segment k's first copy leaves the source ~D times later than under
// the batch, so this prices the batch's reordering/path-diversity contribution.
func (v *MeshVariant) PublishFrom(ctx context.Context, topic *pubsub.Topic, ps *pubsub.PubSub, omit map[int]bool) error {
	idx := make([]int, len(v.Arm.Msgs))
	for mi := range idx {
		idx[mi] = mi
	}
	return v.publishFrames(ctx, topic, ps, idx, omit)
}

// publishFrames is PublishFrom for the arm's messages at the indices idx, in that order.
func (v *MeshVariant) publishFrames(ctx context.Context, topic *pubsub.Topic, ps *pubsub.PubSub, idx []int, omit map[int]bool) error {
	if scenario.Getenv("SEGMENT_PUBLISH_MODE") == "fcfs" {
		for _, mi := range idx {
			if omit[mi] {
				continue
			}
			if err := topic.Publish(ctx, v.Arm.Msgs[mi]); err != nil {
				return err
			}
		}
		return nil
	}
	var batch pubsub.MessageBatch
	for _, mi := range idx {
		if omit[mi] {
			continue
		}
		if err := topic.AddToBatch(ctx, &batch, v.Arm.Msgs[mi]); err != nil {
			return err
		}
	}
	return ps.PublishBatch(&batch)
}

// pullArm is the payload the pull tracer follows: the cell's own arm. (The payload beside the
// columns, SEGMENT_DAS_PAYLOAD, stays in the simulator's Prysm checkout.)
func (v *MeshVariant) pullArm() WireArm { return v.Arm }
