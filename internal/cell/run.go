// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

// The payload cell: what happens on a realistic mesh, and how large a network can Wavetank drive?
//
// Every other timing arm uses a line, which isolates one mechanism at the cost of a degree far
// below Dlo, so gossipsub never forms a real mesh. This drives a random 8-regular graph -- degree
// equal to Prysm's D -- with a real 1 MiB mainnet-like payload, and measures the time for *every*
// node to hold a complete envelope.
//
// It also answers the second question directly: 150 nodes completes, at about 15 s of wall clock
// per cell, so nothing here is near a ceiling. The earlier TestTopologyScaleCost figure of 30
// nodes for 2677 goroutines was not evidence for this -- it pushed a five-byte message, so it
// showed the topology comes up rather than that a payload can be driven through it.
//
// Caveat: each point runs one seed (SEGMENT_SEED), so only more seeds can tell a point off the
// trend from noise.
//
// The shared cell driver is RunDiffusion, and the strategy it runs is the segment study's
// shared-topic variant (segments on one shared topic), MeshVariant and its run (meshvariant.go
// and meshrun.go): one topic, whole/segmented/coded arms with optional phase forwarding, plus this
// variant's own co-resident background traffic, D-copy floor, and publisher control ledger. This
// file holds their run over the cell's operating points; the memory sampler is memprof.go.

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
)

// PayloadPoint is one operating point of the payload cell: n nodes at a link rate and a one-way delay.
type PayloadPoint struct {
	N       int
	Rate    int
	Latency time.Duration
}

// PayloadPoints is the payload cell's operating points in the order it runs them: each latency, then each rate, then
// each size.
func PayloadPoints(t TB) []PayloadPoint {
	// Small sizes run by default; the large ones cost too much for the package's Bazel budget.
	sizes := []int{30}
	rates := []int{network.DefaultRate}
	if scenario.Getenv("SEGMENT_SLOW_TESTS") != "" {
		// n=500 is the working size: the ratio is established there, a two-arm cell costs about
		// three minutes, and peak RSS stays near 3.5 GiB. n=1000 runs and confirms (4.09x) but
		// costs 26 minutes for the pair and pushes a 16 GiB machine into GC thrash, where the
		// wall-clock scaling exponent jumps from ~1.7 to ~3.4. Diameter grows as log_8(N), so
		// doubling past 500 adds a third of a hop and reveals nothing new.
		sizes = []int{30, 500}
		// Sweep around the default so the publisher's D-copy floor can be separated from the
		// mechanism: at 20 Mbps that floor alone is 2.39 s, which is the entire segmented
		// completion time.
		rates = []int{20 * simlibp2p.OneMbps, network.DefaultRate, 500 * simlibp2p.OneMbps}
	}
	latencies := []time.Duration{network.DefaultLatency}
	if scenario.Getenv("SEGMENT_LATENCY_SWEEP") != "" {
		latencies = []time.Duration{5 * time.Millisecond, network.DefaultLatency}
	}
	if v := scenario.Getenv("SEGMENT_MESH_SIZES"); v != "" {
		sizes = nil
		for _, f := range strings.Split(v, ",") {
			k, err := strconv.Atoi(strings.TrimSpace(f))
			if err != nil {
				t.Fatalf("bad SEGMENT_MESH_SIZES %q: %v", v, err)
			}
			sizes = append(sizes, k)
		}
	}
	if v := scenario.Getenv("SEGMENT_MESH_MBPS"); v != "" {
		rates = nil
		for _, f := range strings.Split(v, ",") {
			k, err := strconv.Atoi(strings.TrimSpace(f))
			if err != nil {
				t.Fatalf("bad SEGMENT_MESH_MBPS %q: %v", v, err)
			}
			rates = append(rates, k*simlibp2p.OneMbps)
		}
	}
	// Asymmetric, upload-bound base: a single run labelled by its uplink (see MeshLinksLogged).
	if EnvMbps("SEGMENT_UP_MBPS", 0) > 0 || EnvMbps("SEGMENT_DOWN_MBPS", 0) > 0 {
		rates = []int{EnvMbps("SEGMENT_UP_MBPS", network.DefaultRate)}
	}
	var points []PayloadPoint
	for _, oneWay := range latencies {
		for _, rate := range rates {
			for _, n := range sizes {
				points = append(points, PayloadPoint{N: n, Rate: rate, Latency: oneWay})
			}
		}
	}
	return points
}

// Run runs the payload cell: each operating point with each of the cell's arms, in bubbles of b.
func Run(t TB, b Bubble) {
	points := PayloadPoints(t)
	qc := ConfigFromEnv(t)
	// The memory savers and the sampler (memprof.go) stay off unless SEGMENT_INTERN,
	// SEGMENT_STREAMED_READ, SEGMENT_CHUNKED_WRITE, SEGMENT_INTERN_EARLY or SEGMENT_MEMPROF is set.
	// The sampler starts outside every bubble, before the first one.
	StartMemProf(t)
	MemKnobs(t)

	run := 0
	for _, p := range points {
		for _, armName := range qc.Arms {
			run++
			MemPhase(fmt.Sprintf("run%d", run))
			RunDiffusion(t, b, DiffusionParams{
				N:        p.N,
				Rate:     p.Rate,
				Latency:  p.Latency,
				Deadline: FailureDeadline(t),
				Seed:     MeshGraphSeed(t),
			}, qc.Variant(t, armName, p.Rate, p.Latency, p.N))
			// MemCheck's lines say "slot"; here each is one run of this loop, in order.
			MemCheck(t, run)
		}
	}
}
