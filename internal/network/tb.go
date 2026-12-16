// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package network

// TB is what the network's setup needs of a test or of a cell: to mark a function as a helper and to fail at once.
// A *testing.T is one, and so is a cell's TB (internal/cell). The setup's assertions (internal/require) take it as
// their own TB.
type TB interface {
	Helper()
	Fatal(args ...any)
	Fatalf(format string, args ...any)
}
