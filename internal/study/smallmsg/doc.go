// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

// Package smallmsg is the small-messages study: slots of attestation-sized messages (the votes) from many sources at
// once on one network, under each arm, with background kinds beside them (SMSG_BG: aggregates, a block, a payload,
// columns, PTC votes), on gossipsub or, for the kinds SMSG_SG_KINDS names, on seacast-go's Waggle binding. Run runs its
// cell in the bubbles it is given; internal/cells' TestSmallMessages and TestCell call it. smallmsg.go's head describes
// the cell and its knobs, and each other file's head what its part adds: the seacast-go kinds (sg.go, with the
// aggregates' rule in sgagg.go and the WOOF arm in sgwoof.go), the staggered aggregators (stagger.go), the arrivals'
// order (order.go), the timeline (timeline.go), the wire lines (wire.go), the partitions (parts.go), the pairing
// digests (pair.go), the first-open fault (firstopen.go), PQ-Orbit's slot (orbit.go), the cut-off nodes and the slots'
// start on the heartbeats' grid (cutoff.go), the silent nodes and the requests by kind (requests.go), and the networks
// where only some nodes follow the cell's rules (adopt.go). It imports no testing package outside its tests: the cells'
// tests hand it the bubble and the test's handle (cell.TB).
package smallmsg
