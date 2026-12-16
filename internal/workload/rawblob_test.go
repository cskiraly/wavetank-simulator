// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package workload_test

import (
	"bytes"
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/clp2pinterface"
	"github.com/cskiraly/wavetank-simulator/internal/consensus"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/require"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
)

// workload.RawBlob must stay wire-identical to the container it replaces at sizes the container
// still accepts, or the sweep's 1 MiB point is not comparable to prior runs.
func TestRawBlobWireIdentical(t *testing.T) {
	for _, n := range []int{1, 1024, 262144, 1 << 20} {
		payload := network.MainnetLikePayload(n, 11)
		var oldBuf, newBuf bytes.Buffer
		_, err := clp2pinterface.EncodeGossip(&oldBuf, &consensus.ExecutionPayloadSegment{Segment: payload})
		require.NoError(t, err)
		_, err = clp2pinterface.EncodeGossip(&newBuf, workload.RawBlob(payload))
		require.NoError(t, err)
		require.DeepEqual(t, oldBuf.Bytes(), newBuf.Bytes())
	}
}
