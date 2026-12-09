// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

// Bubble is the bubble of virtual time a cell's network runs in. The cell binary makes it from its *testing.T with
// testing/synctest, so that cell imports neither testing nor testing/synctest. Test runs f in a new bubble, hands it
// the bubble's own TB, and returns when f and every goroutine it started have returned. Wait returns when every other
// goroutine of the caller's bubble is durably blocked, without advancing the clock.
type Bubble struct {
	Test func(f func(t TB))
	Wait func()
}
