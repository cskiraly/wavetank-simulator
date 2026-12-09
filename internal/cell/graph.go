// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

import (
	"strconv"

	"github.com/cskiraly/wavetank-simulator/internal/scenario"
)

// defaultConnectivityDegree is the graph degree these experiments build at.
//
// 20, not 70. It is comfortably above `Dhi = 12`, so every node keeps ~12 non-mesh peers --
// twice `Dlazy`, which is all the gossip and announce paths need to be exercised. 70 is more
// faithful and costs 3.5x the QUIC connections; at n=500 that is 17500 of them against a peak
// RSS that was already over 3 GiB at degree 8. Use SEGMENT_DEGREE for a fidelity check at a
// smaller n rather than paying it everywhere.
const defaultConnectivityDegree = 20

// ConnectivityDegree returns the graph degree to build at, honouring SEGMENT_DEGREE.
//
// Clamped below n so network.RandomRegular can satisfy it, and nudged to keep n*d even, which a
// regular graph requires.
func ConnectivityDegree(t TB, n int) int {
	t.Helper()
	d := defaultConnectivityDegree
	if v := scenario.Getenv("SEGMENT_DEGREE"); v != "" {
		parsed, err := strconv.Atoi(v)
		if err != nil {
			t.Fatalf("bad SEGMENT_DEGREE %q: %v", v, err)
		}
		d = parsed
	}
	if d >= n {
		d = n - 1
	}
	// A regular graph needs n*d even, and an odd degree additionally needs an even n.
	if n*d%2 != 0 {
		d--
	}
	if d < 2 {
		d = 2
	}
	return d
}

// MeshGraphSeed is the seed every mesh experiment uses, 7 unless SEGMENT_SEED overrides it.
// One seed per run is a known limitation; the override is what a
// multi-seed sweep varies, so cells with different seeds differ in topology but nothing else.
func MeshGraphSeed(t TB) uint64 {
	t.Helper()
	v := scenario.Getenv("SEGMENT_SEED")
	if v == "" {
		return 7
	}
	k, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		t.Fatalf("bad SEGMENT_SEED %q: %v", v, err)
	}
	return k
}
