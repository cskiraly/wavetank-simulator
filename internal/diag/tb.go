// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package diag

// TB is what the diagnostics need of a test or of a cell: to mark a function as a helper, to print a line of
// the cell's log, and to fail it. A *testing.T and a cell.TB are each one.
type TB interface {
	Helper()
	Logf(format string, args ...any)
	Fatal(args ...any)
	Fatalf(format string, args ...any)
}
