// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package report

import "fmt"

// AnnounceDist is one distribution of the announce rate over (peer, heartbeat) pairs: the count's quantiles and
// maximum, and the share of pairs whose count exceeded 10 (from 0 to 1).
type AnnounceDist struct {
	P50, P90, P99 int
	Max           int64
	Over10        float64
}

// Announce is the announce rate of a cell: how many RPCs bearing any control a node received from a peer within
// one of its heartbeats. All counts every such RPC, and IHave only those that carried an IHAVE.
type Announce struct {
	Pairs, RPCs, IHaves int64
	All, IHave          AnnounceDist
}

// AnnounceLine is the announce-rate line.
func AnnounceLine(a Announce) string {
	if a.Pairs == 0 {
		return "announce rate: no (peer, heartbeat) pairs observed"
	}
	return fmt.Sprintf("announce rate: %d (peer, heartbeat) pairs, %d control RPCs (%d carrying IHAVE); "+
		"control RPCs per peer per heartbeat p50 %d p90 %d p99 %d max %d, over 10: %.1f%%; "+
		"IHAVE-bearing p50 %d p90 %d p99 %d max %d, over 10: %.1f%%",
		a.Pairs, a.RPCs, a.IHaves,
		a.All.P50, a.All.P90, a.All.P99, a.All.Max, 100*a.All.Over10,
		a.IHave.P50, a.IHave.P90, a.IHave.P99, a.IHave.Max, 100*a.IHave.Over10)
}
