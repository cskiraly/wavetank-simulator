// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

// Package cell holds what every cell of the simulator shares: whether its nodes compute structured message
// ids, its wire form, the lines that close a run of several messages, the readers that turn the
// network's knobs into values (the link tiers, rates and classes, the regime rule, the graph's degree and
// seed, the fault sets and the uplink population), the network's translation of the environment (the latency
// model, the pubsub options every node gets, and the check of the network's config), the observation horizon
// with the upload lines (every node read through its instruments at the deadline after publish, and the lines made
// from those reads, the cross-check's among them, in internal/report's format), the per-message result (the
// metrics a run sums from its tracers, a message's summary and the completion gate's line), the repair log's
// lines (each late repair write set against its receiver's completion, and the pops of rebuilt chunks by fate)
// and the diffusion driver (RunDiffusion: a cell's network built, settled, published to and read at completion
// and at the horizon, a variant's strategy behind the Variant interface and its optional hooks, and the
// publishers and gaps of a cell of several messages).
// It reads its knobs through internal/scenario and imports no test package: a reader that refuses a knob's value
// fails the TB it is given, and prints nothing. A reader whose values a cell reports also returns its line, in
// internal/report's format, for the harness to print. The driver prints the cell's lines through its TB, and runs
// the cell in the Bubble it is given (the harness gives testing/synctest's).
package cell
