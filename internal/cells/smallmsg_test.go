// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cells_test

import (
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/study/smallmsg"
)

// TestSmallMessages runs the small-messages cell under the environment's knobs; TestCell runs it for a scenario file.
func TestSmallMessages(t *testing.T) { runSmallMessages(t) }

// runSmallMessages runs the small-messages cell (internal/study/smallmsg) in synctest bubbles when SMSG_COUNT is
// set.
func runSmallMessages(t *testing.T) {
	if scenario.Getenv("SMSG_COUNT") == "" {
		t.Skip("SMSG_COUNT unset: the small-messages cells run only when asked")
	}
	smallmsg.Run(t, synctestBubble(t))
}
