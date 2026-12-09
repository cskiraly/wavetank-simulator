// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

// Package seacastgo is the seacast-go arm for one payload: each node runs seacast-go's node, through its gossipsub
// binding attached to the node's router with the router hooks, the binding claiming the payload's topic, or through
// its Waggle binding beside the router (SEGMENT_SEACASTGO_WAGGLE). A cell makes the arm's Path with New, which takes
// what the cell gives through Env and reads the arm's knobs itself (PayloadOn and CheckCell check them first). The
// cell then drives it: Opts makes each node's driver and its router options, Setup starts the nodes, Note and
// Publish carry each message, Watch, TakeHorizon, RepairTo and Lines read what the nodes did, and Stop ends them.
package seacastgo
