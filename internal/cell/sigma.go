// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

import (
	"math"
	"math/rand"
	"sort"
	"strconv"

	"github.com/cskiraly/wavetank-simulator/internal/report"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
)

// Heterogeneity as a dial: a log-normal uplink population at a fixed mean.
//
// Every bandwidth result in the study so far moves all nodes together -- the uplink sweep sets
// one rate for the whole network -- which cannot distinguish "the network is slow" from "the
// network is uneven", and only the second is something a local mechanism can act on. The three
// class knobs above do not fill the gap either: they give one rate per class, not a
// distribution, so the spread is two or three point masses placed by index.
//
// SEGMENT_UPLINK_SIGMA is the spread of a log-normal uplink about the validator rate, in
// natural-log units. Unset or zero it returns nil and the harness's meshLinks behaves exactly as before, so
// the sigma=0 control is the existing home scenario and not a re-implementation of it. The
// downlink scales with the uplink, so a node's asymmetry ratio is what the class knobs gave it
// and the sweep stays one-dimensional.
//
// WHICH MEAN IS HELD FIXED IS THE WHOLE EXPERIMENT, so it is a knob and both are reported.
// SEGMENT_UPLINK_MEAN=arithmetic (the default) holds the sum of capacity fixed. But completion
// time is closer to 1/rate than to rate, so as sigma grows at fixed arithmetic mean the
// harmonic mean falls, and some of the degradation is less effective capacity rather than
// unevenness -- the confound the sweep exists to avoid. SEGMENT_UPLINK_MEAN=harmonic holds the
// harmonic mean fixed instead, which is the sharper control: a protocol that assigns duty by
// capacity should be roughly flat in sigma, while one that assigns equal duty degrades. Read
// the realised means in the cell's link line before comparing anything across sigma.
//
// Deterministic in SEGMENT_SEED, drawn from a stream of its own so it does not perturb the
// graph: every arm at one seed sees the same population, without which a paired comparison
// across arms measures the draw. Across seeds the population varies, which is the point.
func SigmaUplinks(t TB, n, base int) []int {
	t.Helper()
	v := scenario.Getenv("SEGMENT_UPLINK_SIGMA")
	if v == "" {
		return nil
	}
	sigma, err := strconv.ParseFloat(v, 64)
	if err != nil || sigma < 0 {
		t.Fatalf("bad SEGMENT_UPLINK_SIGMA %q (want a non-negative float)", v)
	}
	if sigma == 0 || n < 2 || base <= 0 {
		return nil
	}
	harmonic := false
	switch m := scenario.Getenv("SEGMENT_UPLINK_MEAN"); m {
	case "", "arithmetic":
	case "harmonic":
		harmonic = true
	default:
		t.Fatalf("bad SEGMENT_UPLINK_MEAN %q (want arithmetic or harmonic)", m)
	}
	// The clamp keeps the tails inside what a home link can be: an unclamped log-normal at
	// sigma 1.1 draws nodes that never finish, which censors the cell rather than slowing it,
	// and nodes faster than the datacenter class, which is a different experiment.
	spread := 20.0
	if s := scenario.Getenv("SEGMENT_UPLINK_CLAMP"); s != "" {
		spread, err = strconv.ParseFloat(s, 64)
		if err != nil || spread < 1 {
			t.Fatalf("bad SEGMENT_UPLINK_CLAMP %q (want a float >= 1)", s)
		}
	}
	target := float64(base)
	lo, hi := target/spread, target*spread

	// mu places the requested mean before clamping; the renormalisation below fixes up what the
	// clamp takes away. Clamping without it silently moves the mean, which is exactly the
	// confound this population exists to remove.
	mu := math.Log(target) - sigma*sigma/2
	if harmonic {
		mu = math.Log(target) + sigma*sigma/2
	}
	rng := rand.New(rand.NewSource(int64(MeshGraphSeed(t)) ^ sigmaUplinkStream)) // #nosec G404 -- a reproducible population, not a secret.
	rest := n - 1
	up := make([]float64, rest)
	for i := range up {
		up[i] = math.Exp(mu + sigma*rng.NormFloat64())
	}
	mean := func() float64 {
		if harmonic {
			var s float64
			for _, x := range up {
				s += 1 / x
			}
			return float64(len(up)) / s
		}
		var s float64
		for _, x := range up {
			s += x
		}
		return s / float64(len(up))
	}
	clamp := func() {
		for i, x := range up {
			up[i] = math.Min(hi, math.Max(lo, x))
		}
	}
	clamp()
	// Alternating rescale and clamp converges quickly and is stopped either way; a population
	// that cannot reach the target within the clamp is reported rather than silently accepted.
	for pass := 0; pass < 16; pass++ {
		m := mean()
		if math.Abs(m-target)/target < 1e-3 {
			break
		}
		for i := range up {
			up[i] *= target / m
		}
		clamp()
	}

	out := make([]int, n)
	out[0] = base // the harness's meshLinks gives node 0 its own class; it is not drawn with the population.
	for i, x := range up {
		out[i+1] = int(x)
	}
	return out
}

// sigmaUplinkStream separates the population draw from the graph draw, so turning the sweep on
// does not change the topology a seed produces.
const sigmaUplinkStream = 0x5347_4d41

// SigmaClasses splits a drawn population into the classes the horizon's report gives: slow
// below half the mean, dc above twice it, other between. Index blocks do not exist here -- every node
// is its own class -- so Populations and the harness's meshLinks must both read the classes off the same draw,
// which is why this takes the draw rather than re-deriving it.
func SigmaClasses(up []int) (slow, dc []int) {
	if len(up) < 2 {
		return nil, nil
	}
	var sum float64
	for _, x := range up[1:] {
		sum += float64(x)
	}
	mean := sum / float64(len(up)-1)
	for i := 1; i < len(up); i++ {
		switch {
		case float64(up[i]) < mean/2:
			slow = append(slow, i)
		case float64(up[i]) > 2*mean:
			dc = append(dc, i)
		}
	}
	return slow, dc
}

// SigmaNodeClasses is the class split without needing to know the cell's base rate.
//
// The draw is scale-invariant: every uplink is the target mean times a factor of (z, sigma,
// clamp) alone, and the classes are defined relative to the realised mean, so any positive base
// gives the same answer. That is what lets the horizon's report (Populations) read the classes back without
// being handed the link rate the driver passed to meshLinks -- the two would otherwise have to
// be kept in step by hand, and a per-class table that does not describe the cell looks exactly
// like a result.
func SigmaNodeClasses(t TB, n int) (slow, dc []int) {
	t.Helper()
	return SigmaClasses(SigmaUplinks(t, n, classBase))
}

// classBase is the arbitrary positive rate SigmaNodeClasses draws at; high enough that the
// truncation to integer bits per second cannot move a node across a class boundary.
const classBase = 1000 * simlibp2p.OneMbps

// SigmaSweepOn reports whether this cell draws a heterogeneous uplink population. A small sigma
// can leave every node inside the class boundaries, so an empty class split does not mean the
// sweep is off -- which is why this asks the generator rather than the environment.
func SigmaSweepOn(t TB, n int) bool {
	t.Helper()
	return SigmaUplinks(t, n, classBase) != nil
}

// SigmaLinkLine describes the realised population, which is what a cell must be read against:
// the requested sigma is a parameter, the drawn mean and spread are the facts (report.UplinkPopulationLine).
func SigmaLinkLine(up []int) string {
	rest := append([]int(nil), up[1:]...)
	sort.Ints(rest)
	var sum, inv float64
	for _, x := range rest {
		sum += float64(x)
		inv += 1 / float64(x)
	}
	mbps := func(bps int) float64 { return float64(bps) / float64(simlibp2p.OneMbps) }
	am := sum / float64(len(rest))
	hm := float64(len(rest)) / inv
	slow, dc := SigmaClasses(up)
	// Nodes sitting on the clamp are a point mass, not a log-normal tail. Past about sigma 1.1
	// they are a tenth of the population and the distribution is no longer the one requested,
	// so the fraction is reported rather than left to be inferred from min == p10.
	pinned := 0
	for _, x := range rest {
		if x == rest[0] || x == rest[len(rest)-1] {
			pinned++
		}
	}
	return report.UplinkPopulationLine(report.UplinkPopulation{Nodes: len(rest), ArithMbps: mbps(int(am)),
		HarmMbps: mbps(int(hm)), MinMbps: mbps(rest[0]), P10Mbps: mbps(rest[len(rest)/10]),
		P50Mbps: mbps(rest[len(rest)/2]), P90Mbps: mbps(rest[9*len(rest)/10]), MaxMbps: mbps(rest[len(rest)-1]),
		Slow: len(slow), DC: len(dc), Pinned: pinned})
}
