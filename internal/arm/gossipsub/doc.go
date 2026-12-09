// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

// Package gossipsub holds the gossipsub settings that every cell's gossipsub routers take, whichever
// arm runs on them: the mesh parameters with their knobs, the production options, the processing
// cost, the phase arm's per-node parameters and the heartbeat phases. They read their knobs
// through internal/scenario.
package gossipsub
