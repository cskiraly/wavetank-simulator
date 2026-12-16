// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cells_test

// TestCell is the cell binary's one entry for every cell: it runs the cell the scenario file in force names with its
// key cell (scenario.CellInForce), and wavetank run runs it for every file. The cells' own tests, TestQ6RealisticMesh
// (payload) and TestSmallMessages (small), run the same cells under the environment's knobs alone.

import (
	"maps"
	"slices"
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
)

// cellRuns runs each cell scenario.Cells names, by that name.
var cellRuns = map[string]func(t *testing.T){
	"payload": func(t *testing.T) { cell.Run(t, synctestBubble(t)) },
	"small":   runSmallMessages,
}

// TestCell runs the cell the scenario file in force names. It skips when no file names one, so that a plain go test
// runs no cell twice.
func TestCell(t *testing.T) {
	c := scenario.CellInForce()
	if c == "" {
		t.Skip("no scenario file names a cell: wavetank run FILE, or -scenario FILE")
	}
	run, ok := cellRuns[c]
	if !ok {
		t.Fatalf("TestCell runs no cell %q", c)
	}
	run(t)
}

// TestCellRunsEveryCell: TestCell runs each cell a scenario file can name, and no other.
func TestCellRunsEveryCell(t *testing.T) {
	runs, cells := slices.Sorted(maps.Keys(cellRuns)), slices.Sorted(maps.Keys(scenario.Cells))
	if !slices.Equal(runs, cells) {
		t.Errorf("TestCell runs %v; a scenario file names one of %v", runs, cells)
	}
}

// TestCellSkips: with no scenario file in force, TestCell skips.
func TestCellSkips(t *testing.T) {
	if scenario.CellInForce() != "" {
		t.Skip("a scenario file names a cell: TestCell runs it")
	}
	var sub *testing.T
	t.Run("TestCell", func(t *testing.T) { sub = t; TestCell(t) })
	if !sub.Skipped() {
		t.Error("TestCell did not skip with no scenario file in force")
	}
}
