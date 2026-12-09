// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package segments

import (
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/consensus"
	"github.com/cskiraly/wavetank-simulator/internal/require"
)

// TestMaxSegmentMessageSizeAgrees checks that the segment topic's container (consensus) admits exactly the largest
// message this package makes: consensus states the bound as a number, this package computes it from its format.
func TestMaxSegmentMessageSizeAgrees(t *testing.T) {
	require.Equal(t, uint64(MaxSegmentMessageSize), uint64(consensus.MaxSegmentMessageSize))
}
