// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

// Package diag holds the diagnostics the cells switch on by their knobs, each off by default: the ask and pull
// tracers (SEGMENT_ASK_TRACE, SEGMENT_PULL_TRACE), the per-segment diffusion curves and their matrix
// (SEGMENT_DIFFUSION, SEGMENT_DIFFUSION_OUT), the heap profile (SEGMENT_HEAP_PROFILE, read when the package
// loads), the mesh and topology dumps (SEGMENT_MESH_DUMP, SEGMENT_TOPO_DUMP) and the slot cells' peer traces
// (SMSG_PEER_TRACE). Each file's head says what its diagnostic records.
// The knobs it reads, it reads through internal/scenario. It imports neither internal/cell nor a test package:
// what it needs of a test or a cell is TB, which a *testing.T and a cell.TB both satisfy, so cell may call it.
package diag
