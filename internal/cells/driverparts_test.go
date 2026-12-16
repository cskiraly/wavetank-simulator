// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cells_test

import (
	"testing"
	"testing/synctest"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
)

// synctestBubble is the bubble the driver runs a cell's network in, made from the test's *testing.T: Test runs f in a
// synctest bubble and hands it the bubble's own *testing.T, and Wait is synctest.Wait.
func synctestBubble(t *testing.T) cell.Bubble {
	return cell.Bubble{
		Test: func(f func(t cell.TB)) { synctest.Test(t, func(t *testing.T) { f(t) }) },
		Wait: synctest.Wait,
	}
}
