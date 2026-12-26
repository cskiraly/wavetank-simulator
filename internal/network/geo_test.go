// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package network

import (
	"net"
	"testing"
	"time"

	"github.com/marcopolo/simnet"
)

// TestLatencyScale: SEGMENT_LATENCY_SCALE multiplies every pair's latency and every packet's, and the summary says so.
func TestLatencyScale(t *testing.T) {
	addr := func(i int) net.Addr { return &net.UDPAddr{IP: net.IPv4(1, 0, 0, byte(i+1)), Port: 9000} }
	fnPlain, plain, a := GeoLatencyPair(t, 7, 50)
	t.Setenv("SEGMENT_LATENCY_SCALE", "2.65")
	fnScaled, scaled, b := GeoLatencyPair(t, 7, 50)
	for i := range 50 {
		for j := range 50 {
			want := time.Duration(float64(a(i, j)) * 2.65)
			if b(i, j) != want {
				t.Fatalf("nodes %d and %d: %v, want %v", i, j, b(i, j), want)
			}
			p := &simnet.Packet{From: addr(i), To: addr(j)}
			if fnPlain(p) != a(i, j) || fnScaled(p) != want {
				t.Fatalf("a packet from node %d to %d: %v and scaled %v, want %v and %v", i, j, fnPlain(p), fnScaled(p), a(i, j), want)
			}
		}
	}
	if scaled != plain+"; every latency times 2.65" {
		t.Errorf("summary %q", scaled)
	}
}

// scaleTB stops the reader at its first refusal.
type scaleTB struct{ TB }

func (scaleTB) Helper()               {}
func (scaleTB) Fatalf(string, ...any) { panic("refused") }

func TestLatencyScaleRefused(t *testing.T) {
	for v, ok := range map[string]bool{"0.5": true, "10": true, "0": false, "-1": false, "10.1": false, "x": false, "NaN": false} {
		t.Setenv("SEGMENT_LATENCY_SCALE", v)
		refused := func() (r bool) {
			defer func() { r = recover() != nil }()
			GeoLatency(scaleTB{}, 7, 10)
			return
		}()
		if refused == ok {
			t.Errorf("SEGMENT_LATENCY_SCALE=%s: refused %t, want %t", v, refused, !ok)
		}
	}
}
