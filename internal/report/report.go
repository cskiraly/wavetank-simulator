// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

// Package report formats the lines a cell prints. The move's check and the readers of the cells' logs parse
// these lines, so each keeps its fields, their order and their wording. The functions here take plain values and
// return the lines; the measurement that produces the values stays with the cells. Their tests compare the lines
// with testdata/*.golden on fixed inputs; network.go's lines are pinned by internal/cell's cell goldens instead.
package report
