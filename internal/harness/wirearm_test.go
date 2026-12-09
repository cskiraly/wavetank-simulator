// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package harness

// The helpers the kept cells share with the arms that stayed behind: each comes unchanged from the
// file named above it, but for its imports.

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/consensus"
	"github.com/cskiraly/wavetank-simulator/internal/require"
	"github.com/cskiraly/wavetank-simulator/internal/segments"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/marcopolo/simnet"
)

// wireArm is one encoded message set ready to publish, plus the sizes the model needs.
type wireArm struct {
	name  string
	msgs  [][]byte
	known map[digest]int
	total int // summed encoded bytes actually put on the wire
	max   int // largest single message, the marginal-hop cost
	// need is how many distinct messages complete a node: len(msgs) for plain arms, K for a
	// Reed-Solomon coded arm whose msgs carry K systematic plus parity segments.
	need int
}

// completeAt returns the arm's completion threshold.
func (a wireArm) completeAt() int {
	if a.need > 0 {
		return a.need
	}
	return len(a.msgs)
}

// wholeArm encodes the payload as a single gossip message: the baseline.
func wholeArm(t *testing.T, payload []byte) wireArm {
	t.Helper()
	b, err := workload.EncodeWhole(payload)
	require.NoError(t, err)
	return wireArm{
		name:  "whole",
		msgs:  [][]byte{b},
		known: map[digest]int{digestOf(b): 0},
		total: len(b),
		max:   len(b),
	}
}

// segmentedArm encodes the payload as K authenticated segments, exactly as the publisher would.
func segmentedArm(t *testing.T, payload []byte, segmentSize int, slot consensus.Slot) wireArm {
	t.Helper()
	return segmentedArmPrefixed(t, payload, segmentSize, slot, cell.StructuredIDs())
}

// segmentedArmPrefixed is segmentedArm with each segment's structured prefix if prefix is set, whatever the cell's
// ids (workload.PutPrefixes).
func segmentedArmPrefixed(t *testing.T, payload []byte, segmentSize int, slot consensus.Slot, prefix bool) wireArm {
	t.Helper()
	msgs, err := workload.EncodeSegments(payload, segmentSize, slot, prefix)
	require.NoError(t, err)
	out := wireArm{name: fmt.Sprintf("segmented/K=%d", len(msgs)), known: map[digest]int{}}
	for i, b := range msgs {
		out.msgs = append(out.msgs, b)
		out.known[digestOf(b)] = i
		out.total += len(b)
		if len(b) > out.max {
			out.max = len(b)
		}
	}
	return out
}

// codedArm is segmentedArm with Reed-Solomon parity: K systematic plus parity segments on
// the wire, any K completing a node. Encoded through the same gossip encoder so the wire
// byte basis (snappy-compressed) matches the plain segmented arm.
func codedArm(t *testing.T, payload []byte, segmentSize, parity int, slot consensus.Slot) wireArm {
	t.Helper()
	return codedArmPrefixed(t, payload, segmentSize, parity, slot, cell.StructuredIDs())
}

// codedArmPrefixed is codedArm with each segment's structured prefix if prefix is set, whatever the cell's ids
// (workload.PutPrefixes). A coded segment carries no signature, so it takes no key.
func codedArmPrefixed(t *testing.T, payload []byte, segmentSize, parity int, slot consensus.Slot, prefix bool) wireArm {
	t.Helper()
	code, codeName := rsCodeFromEnv(t)
	msgs, k, err := workload.EncodeCoded(payload, segmentSize, parity, slot, prefix, code)
	require.NoError(t, err)

	name := "rs"
	if code != segments.VersionCoded {
		name = "rs-" + codeName
	}
	out := wireArm{name: fmt.Sprintf("%s/K=%d/N=%d", name, k, len(msgs)), known: map[digest]int{}, need: k}
	for i, b := range msgs {
		out.msgs = append(out.msgs, b)
		out.known[digestOf(b)] = i
		out.total += len(b)
		if len(b) > out.max {
			out.max = len(b)
		}
	}
	return out
}

// runLineAtLatency is runLine with an explicit one-way latency.
func runLineAtLatency(t *testing.T, hops int, arm wireArm, warmup []byte, oneWay time.Duration, wallClock bool) (complete time.Duration, firstForward time.Duration, drops int) {
	t.Helper()
	nodes := hops + 1
	tracers := make([]*recordingTracer, nodes)
	for i := range tracers {
		tracers[i] = newRecordingTracer()
	}
	nw, stop := newSimNetwork(t, networkConfig{
		links:     uniformLinks(nodes, defaultRate),
		edges:     line(nodes),
		latency:   simnet.StaticLatency(oneWay),
		wallClock: wallClock,
		perNodeOpts: func(i int) []pubsub.Option {
			return []pubsub.Option{pubsub.WithRawTracer(tracers[i])}
		},
	})
	topics, subs, cancelSubs := joinAndSubscribeAll(t, nw, wallClock)
	var drainers sync.WaitGroup
	defer stop()
	defer drainers.Wait()
	defer cancelSubs()
	for i := 0; i < nodes-1; i++ {
		drainers.Add(1)
		go func(sub *pubsub.Subscription) {
			defer drainers.Done()
			for {
				if _, err := sub.Next(context.Background()); err != nil {
					return
				}
			}
		}(subs[i])
	}
	settle(wallClock)

	// Every wait is bounded. An unbounded Next on a message that never arrives turns a harness
	// bug into a twenty-minute hang that reports nothing; a deadline names the failure.
	ctx, cancelCtx := context.WithTimeout(context.Background(), networkOpTimeout)
	defer cancelCtx()

	wd := digestOf(warmup)
	require.NoError(t, topics[0].Publish(ctx, warmup))
	for {
		msg, err := subs[nodes-1].Next(ctx)
		require.NoError(t, err, "warm-up never reached the far end: mesh probably did not form")
		if digestOf(msg.Data) == wd {
			break
		}
	}
	settle(wallClock)

	start := time.Now()
	for _, m := range arm.msgs {
		require.NoError(t, topics[0].Publish(ctx, m))
	}
	seen := make(map[digest]bool, len(arm.msgs))
	for len(seen) < len(arm.msgs) {
		msg, err := subs[nodes-1].Next(ctx)
		require.NoError(t, err, fmt.Sprintf("only %d of %d messages arrived", len(seen), len(arm.msgs)))
		if _, ok := arm.known[digestOf(msg.Data)]; ok {
			seen[digestOf(msg.Data)] = true
		}
	}
	complete = time.Since(start)
	settle(wallClock)
	if nodes > 2 {
		if at, _, ok := tracers[1].FirstForward(arm.known); ok {
			firstForward = at.Sub(start)
		}
	}
	for _, tr := range tracers {
		d, u := tr.Losses()
		drops += d + u
	}
	return complete, firstForward, drops
}

// From two_node_test.go.

// signedSegments produces the wire protos for a payload, exactly as the publisher does.
func signedSegments(t *testing.T, _ consensus.Slot, _ uint64, payload []byte, segmentSize int) []*consensus.ExecutionPayloadSegment {
	t.Helper()
	out, err := workload.Segments(payload, segmentSize)
	require.NoError(t, err)
	return out
}

// deterministicPayload builds a reproducible payload so failures are debuggable.
func deterministicPayload(n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = byte(i*31 + 7)
	}
	return out
}

// From variantc_test.go.

// awaitMeshMany is network.AwaitMesh for a node subscribed to T topics: the tracer's mesh count
// is topic-agnostic, so the settled band scales to [T*Dlo, T*Dhi].
func awaitMeshMany(t *testing.T, tracers []*recordingTracer, topicCount int, wallClock bool) []int {
	t.Helper()
	gsp := gossipsub.MeshParams()
	lo, hi := topicCount*gsp.Dlo, topicCount*gsp.Dhi
	// Two properties this wait must have, both learned the hard way at D=4 (see notes: a cell
	// burned 9.7 CPU-hours without reaching diffusion).
	//
	// Tolerate stragglers. Demanding that *every* node sit in [T*Dlo, T*Dhi] gets steadily
	// harsher as D falls: the floor is T*Dlo while the mesh converges on T*D, so the slack is
	// T*(D-Dlo) -- two slots per topic at D=8 but only one at D=4. A single topic transiently
	// one peer short on any one of 500 nodes then blocks the whole wait, which would make the
	// settle criterion, not the network, decide a D sweep.
	//
	// Fail fast. The old deadline was topicCount*meshSettleTimeout: 192 virtual minutes at 64
	// topics, and since every virtual second costs wall-clock proportional to nodes*topics, a
	// mesh that will never settle grinds for hours instead of reporting in minutes. A mesh that
	// has not formed within a few dozen heartbeats is not going to.
	// 1% was too tight at two topics: a 500-node cell failed with 6 stragglers against a
	// tolerance of 5, at 98.8% settled -- the criterion deciding the cell rather than the network.
	// Scale the allowance with the number of meshes each node has to form, since every extra topic
	// is another chance for one node to sit a peer short at the instant we look -- but cap it at a
	// tenth of the nodes. Uncapped, 1% per topic reached 640 of 500 nodes at 128 topics and the
	// wait returned at its first poll with no mesh formed anywhere.
	tolerated := max(1, min(topicCount*len(tracers)/100, len(tracers)/10))
	deadline := time.Now().Add(2 * meshSettleTimeout)
	sizes := make([]int, len(tracers))
	for {
		settled := 0
		for i, tr := range tracers {
			sizes[i] = tr.MeshSlots()
			if sizes[i] >= lo && sizes[i] <= hi {
				settled++
			}
		}
		if settled >= len(tracers)-tolerated {
			if out := len(tracers) - settled; out > 0 {
				t.Logf("mesh settled with %d/%d nodes outside [%d,%d] (tolerated %d)",
					out, len(tracers), lo, hi, tolerated)
			}
			return sizes
		}
		if time.Now().After(deadline) {
			// Publish anyway, as the custody wait always has. A mesh that has not formed within
			// a few dozen heartbeats is not going to, and a deployed network would not wait for
			// it either: the diffusion on the mesh that did form is the measurement, with the
			// shortfall on record. Until 2026-09-08 this was a t.Fatalf; on one 500-node draw at
			// 64 topics (seed 13, 20% datacenter nodes) it left two points of a sweep at nine
			// seeds because ~56 nodes sat under Dlo in their meshes.
			lo6, med, hi6 := meshSpread(sizes)
			t.Logf("mesh unsettled after %v, publishing anyway: %d/%d nodes in [%d,%d] "+
				"(D=%d Dlo=%d Dhi=%d, %d topics); observed slots/node min %d median %d max %d "+
				"= %.2f slots/topic at the median",
				2*meshSettleTimeout, settled, len(tracers), lo, hi,
				gsp.D, gsp.Dlo, gsp.Dhi, topicCount, lo6, med, hi6, float64(med)/float64(topicCount))
			return sizes
		}
		time.Sleep(meshPollInterval)
		settle(wallClock)
	}
}

// meshSpread returns min, median and max of sizes without mutating the caller's slice.
func meshSpread(sizes []int) (int, int, int) {
	if len(sizes) == 0 {
		return 0, 0, 0
	}
	s := append([]int(nil), sizes...)
	sort.Ints(s)
	return s[0], s[len(s)/2], s[len(s)-1]
}
