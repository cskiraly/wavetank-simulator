// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

// Package cell holds the cells of the simulator and what every cell shares.
//
// What every cell shares: whether its nodes compute structured message ids, its wire form, the lines that close a
// run of several messages, the readers that turn the network's knobs into values (the link tiers, rates and classes,
// the regime rule, the graph's degree and seed, the fault sets and the uplink population), the network's translation
// of the environment (the latency model, the pubsub options every node gets, and the check of the network's config),
// the observation horizon with the upload lines (every node read through its instruments at the deadline after
// publish, and the lines made from those reads, the cross-check's among them, in internal/report's format), the
// per-message result (the metrics a run sums from its tracers, a message's summary and the completion gate's line),
// the late-repair log and its lines (the rebuilt chunks the seacast-go arm writes and pops, each late write set
// against its receiver's completion, and the pops by fate), the cross-check's dump (SEGMENT_XC_DUMP: the network a
// cell runs on, for the specification's toy simulator to load), and an arm's encoded messages (WireArm).
//
// The diffusion driver (RunDiffusion) builds a cell's network, lets it settle, publishes to it and reads it at
// completion and at the horizon; a variant's strategy sits behind the Variant interface and its optional hooks, and
// a plan gives the publishers and gaps of a cell of several messages. The network layer it builds on (NetworkSpec,
// NewNetwork, MeshLinksLogged, MeshGraph) puts the instruments' registry (Instruments) on every node, and the
// transport's initial window and link-level warm-up (ApplyInitialCWND, TransportWarmUp) run around it.
//
// The payload cell: its knobs and payload as the environment describes them (Config, ConfigFromEnv), its wire forms
// (the arm builders: WholeArm, SegmentedArm, CodedArm, ShapedArm), its variant and run (MeshVariant, MeshRun), the
// pair cell's two payloads (Pair), and a partition's share of a cell run in partitions (MeshVariant.PartRun). The
// data-availability sampling cell's column proxy (SEGMENT_DAS: its knobs, blocks, custody and graph, verifier,
// tracer, trace file and memory line) runs inside the payload cell's variant.
//
// The package reads its knobs through internal/scenario and imports no test package: a reader that refuses a knob's
// value fails the TB it is given, and prints nothing. A reader whose values a cell reports also returns its line, in
// internal/report's format, for its caller to print. The driver prints the cell's lines through its TB, and runs the
// cell in the Bubble it is given (the cells' tests give testing/synctest's).
package cell
