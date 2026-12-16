// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package network_test

import (
	"bytes"
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/clp2pinterface"
	"github.com/cskiraly/wavetank-simulator/internal/consensus"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/require"
)

// TestPayloadEntropy pins the compression trap that has already produced one wrong conclusion.
// The check runs through the real gossip encoder, because that is where snappy sits.
func TestPayloadEntropy(t *testing.T) {
	const n = 1 << 20
	encoded := func(b []byte) int {
		var buf bytes.Buffer
		_, err := clp2pinterface.EncodeGossip(&buf, &consensus.ExecutionPayloadSegment{Segment: b})
		require.NoError(t, err)
		return buf.Len()
	}

	patterned := encoded(cell.DeterministicPayload(n))
	random := encoded(network.HighEntropyPayload(n, 1))
	t.Logf("1 MiB on the wire: patterned %d B (%.1f:1), high entropy %d B (%.2f:1)",
		patterned, float64(n)/float64(patterned), random, float64(n)/float64(random))

	// The patterned payload is what the existing two-node test uses, so its "1 MiB over a
	// 20 Mbps link" moves an order of magnitude less than it appears to.
	require.Equal(t, true, patterned < n/10, "patterned payload should compress heavily")
	require.Equal(t, true, random > n, "high-entropy payload should not compress at all")
	require.DeepEqual(t, network.HighEntropyPayload(n, 1), network.HighEntropyPayload(n, 1), "must be reproducible")
}
