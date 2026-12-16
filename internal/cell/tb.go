// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

// TB is what cell needs of a test or of a cell: to mark a function as a helper, to print a line of the cell's log,
// to fail the cell, at once (Fatal, Fatalf) or after its report (Errorf), and to run a function when the cell ends
// (Cleanup). A *testing.T is one, and a TB is a network.TB. The network's knob readers call only Helper, Fatal and
// Fatalf, so a reader prints nothing.
type TB interface {
	Helper()
	Logf(format string, args ...any)
	Errorf(format string, args ...any)
	Fatal(args ...any)
	Fatalf(format string, args ...any)
	Cleanup(f func())
}
