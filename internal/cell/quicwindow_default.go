// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

//go:build !quicfork

package cell

// The no-fork half of ApplyInitialCWND (warmup.go). Vanilla quic-go cannot set the
// initial congestion window from here, so asking for the sweep without the fork fails loudly --
// silently measuring the default window would be worse than not measuring.

func setInitialCWND(t TB, packets uint32) {
	t.Fatalf("SEGMENT_INITIAL_CWND_PACKETS=%d needs a quic-go fork at v0.64.1 or later that adds "+
		"SetDefaultInitialCongestionWindow: replace quic-go with it in a local go.mod and build with "+
		"-tags quicfork (see internal/cell/quicwindow_fork.go)", packets)
}
