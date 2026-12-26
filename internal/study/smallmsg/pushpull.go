// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

// Gossipsub-PushPull (gossipsub.PushPull) on chosen kinds of the whole arm's messages:
//
//	SMSG_PP_KINDS=<kind>[,<kind>...]  the kinds, votes among them for the vote topics. Every other rule of the arm (the
//	                                  requests', the pacing's, the limits) acts on every topic as before
//	SMSG_PP_R=<r>                     the mesh peers a router pushes to, less those that have the message (2)
//	SMSG_PP_LIMIT=<n>                 at n announcements sent to a peer within a heartbeat interval, a router pushes the
//	                                  message to it instead (unset: it announces whatever the limit)

import (
	"slices"
	"strconv"
	"strings"

	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
)

// smallPushPull reads the knobs; nil without SMSG_PP_KINDS. kinds are the slot's kinds, topicKind each topic's.
func smallPushPull(t cell.TB, v *cell.MeshVariant, kinds []smallKind, topicKind map[string]int) *gossipsub.PushPull {
	t.Helper()
	names := scenario.Getenv("SMSG_PP_KINDS")
	degree, limit := scenario.Getenv("SMSG_PP_R"), scenario.Getenv("SMSG_PP_LIMIT")
	if names == "" {
		if degree != "" || limit != "" {
			t.Fatalf("SMSG_PP_R and SMSG_PP_LIMIT need SMSG_PP_KINDS")
		}
		return nil
	}
	if v.Plus == nil {
		t.Fatalf("SMSG_PP_KINDS needs SEGMENT_ARMS=whole with Gossipsub-Plus's knobs, whose rules on requests it builds on")
	}
	on := make([]bool, len(kinds))
	for _, name := range strings.Split(names, ",") {
		k := slices.IndexFunc(kinds, func(k smallKind) bool { return k.spec.name == name })
		if k < 0 || on[k] {
			t.Fatalf("SMSG_PP_KINDS names %q: want votes or SMSG_BG's kinds, each once", name)
		}
		on[k] = true
	}
	pp := &gossipsub.PushPull{Kinds: names, R: 2, Match: func(topic string) bool {
		k, ok := topicKind[topic]
		return ok && on[k]
	}}
	if degree != "" {
		r, err := strconv.Atoi(degree)
		if err != nil || r < 0 {
			t.Fatalf("bad SMSG_PP_R %q (want a whole number >= 0)", degree)
		}
		pp.R = r
	}
	if limit != "" {
		n, err := strconv.Atoi(limit)
		if err != nil || n < 1 {
			t.Fatalf("bad SMSG_PP_LIMIT %q (want a whole number >= 1)", limit)
		}
		pp.Limit = n
	}
	t.Logf("      %s", pp.SetupLine())
	return pp
}
