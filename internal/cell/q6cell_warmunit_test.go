// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell_test

import (
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
)

// TestQ6CellWarmUnit checks that the warm-up's segmented form is cut with the measured payload's unit. Under
// SEGMENT_FIXED_COUNT=K the measured payload is cut into K frames, and so is the warm-up's payload of the same length,
// with or without SEGMENT_STRICT and with SEGMENT_SIZE_BYTES unset. Under SEGMENT_SIZE_BYTES alone both are cut into
// frames of that size, as before the fix.
func TestQ6CellWarmUnit(t *testing.T) {
	const payload = 256 << 10
	for _, tc := range []struct {
		name   string
		env    map[string]string
		frames int // the warm form's frames, which the measured form has too
	}{
		// 256 KiB in 4 frames of 64 KiB. Cut by the default 32 KiB segment, the warm-up would have 8.
		{"fixed count", map[string]string{"SEGMENT_FIXED_COUNT": "4"}, 4},
		// The same under strict mode, which fails a cell whose unit is read from an unset SEGMENT_SIZE_BYTES.
		{"fixed count, strict", map[string]string{"SEGMENT_FIXED_COUNT": "4", "SEGMENT_STRICT": "1"}, 4},
		// 256 KiB in frames of 16 KiB.
		{"segment size", map[string]string{"SEGMENT_SIZE_BYTES": "16384"}, 16},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("SEGMENT_ARMS", "phase")
			t.Setenv("SEGMENT_WARMUP", "1")
			t.Setenv("SEGMENT_PAYLOAD_BYTES", "262144")
			for _, k := range []string{"SEGMENT_FIXED_COUNT", "SEGMENT_SIZE_BYTES", "SEGMENT_STRICT", "SEGMENT_PARITY",
				"SEGMENT_COMPRESS_FIRST"} {
				t.Setenv(k, "")
			}
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			c := cell.ConfigFromEnv(t)
			if c.PayloadLen != payload {
				t.Fatalf("payload %d bytes, want %d", c.PayloadLen, payload)
			}
			if got := len(c.Segs.Msgs); got != tc.frames {
				t.Errorf("measured form: %d frames, want %d", got, tc.frames)
			}
			if got := len(c.WarmSegs.Msgs); got != tc.frames {
				t.Errorf("warm-up's form: %d frames, want %d", got, tc.frames)
			}
		})
	}
}
