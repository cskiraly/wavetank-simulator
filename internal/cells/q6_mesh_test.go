// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cells_test

import (
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
)

// TestQ6RealisticMesh runs the payload cell (cell.Run, internal/cell/run.go) over its operating points.
func TestQ6RealisticMesh(t *testing.T) { cell.Run(t, synctestBubble(t)) }
