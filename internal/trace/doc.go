// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

// Package trace records what each node's router does. Its recording tracer keeps the events and counts that a cell
// reads after its run (sends, receipts, duplicates, the control traffic, the mesh), and Noop is the base that other
// tracers embed. Instruments are one node's tracer inside its router (its uploads, queues, request ledger and
// announce counts), and a Registry installs them on every node of a cell, finds a router's, and keeps the announce
// rate they share. It imports no other package of the simulator.
package trace
