// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

//go:build quicfork

package cell

// The fork half of ApplyInitialCWND (warmup.go). Compiles only against a quic-go fork that
// adds SetDefaultInitialCongestionWindow, at v0.64.1 or later: go.mod requires v0.64.1, and the
// module's other dependencies (go-libp2p's webtransport-go among them) do not build against an
// older quic-go. Run with:
//
//	go mod edit -replace github.com/quic-go/quic-go=/path/to/quic-go-fork
//	go test -tags quicfork ...
//
// The replace stays out of the committed go.mod on purpose: the fork's setter is not
// upstreamable (it mutates a package-level default), so the committed tree must not depend on it.

import "github.com/quic-go/quic-go"

func setInitialCWND(t TB, packets uint32) {
	quic.SetDefaultInitialCongestionWindow(packets)
	t.Cleanup(func() { quic.SetDefaultInitialCongestionWindow(0) })
}
