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
//	SMSG_PP_LIMIT_COUNTS=control      every RPC with a control message counts towards SMSG_PP_LIMIT, as gossipsub's routers
//	                                  count (pubsub.WithAnnounceLimitAnyControl; unset: only those with an IHAVE)
//	SMSG_PP_WANT=<class>[,<class>...] the receivers choose: the nodes of these link classes (SEGMENT_TIERS) ask their
//	                                  peers for pushes, and the others only for announcements (pubsub.WithPushChoice).
//	                                  Every node knows its peers' wishes from the start: no message carries them, and
//	                                  none is counted
//	SMSG_PP_WANT_ALL=<class>,...      the classes whose nodes push a message to every mesh peer that asked for pushes and
//	                                  lacks it (unset: every class). A node of another class keeps to SMSG_PP_R pushes
//	SMSG_PP_OTHERS=share              the peers that didn't ask share in SMSG_PP_R's pushes, as without SMSG_PP_WANT
//	                                  (unset: they get announcements only)
//	SMSG_PP_EXTENSION=1               the nodes of Gossipsub-PushPull say so in gossipsub v1.3's Extensions control message,
//	                                  the first on a stream, and use it only towards the peers that said the same
//	                                  (pubsub.WithPushPullExtension); the others get pushes as from gossipsub, on top of
//	                                  SMSG_PP_R's. count: those pushes take SMSG_PP_R's places (pubsub.WithPushesCounted)
//	SMSG_PP_SAY=all|<class>,...       who says so, in place of the nodes of Gossipsub-PushPull: every node, or the nodes of
//	                                  these link classes. One without Gossipsub-PushPull (SMSG_ADOPT_OTHERS) that says so
//	                                  gets the announcements, and has the cell's limits; one with it that doesn't gets the
//	                                  pushes (pubsub.WithPushPullByExtension)

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
)

// smallWishes are the nodes that ask for pushes under SMSG_PP_WANT; nil without it, and onHost takes nil.
type smallWishes struct {
	want []bool
	mu   sync.Mutex
	ids  atomic.Pointer[map[peer.ID]bool] // the asking nodes' peer IDs, copied on each write
}

// onHost notes the asking nodes' peer IDs as the hosts come up, then calls next.
func (s *smallWishes) onHost(next func(int, host.Host)) func(int, host.Host) {
	if s == nil {
		return next
	}
	return func(i int, h host.Host) {
		if s.want[i] {
			s.mu.Lock()
			ids := map[peer.ID]bool{h.ID(): true}
			for p := range *s.ids.Load() {
				ids[p] = true
			}
			s.ids.Store(&ids)
			s.mu.Unlock()
		}
		if next != nil {
			next(i, h)
		}
	}
}

// smallClassesOf reads a knob that names link classes, each once, as the set of them; nil without it.
func smallClassesOf(t cell.TB, knob string, classes []string) map[string]bool {
	t.Helper()
	v := scenario.Getenv(knob)
	if v == "" {
		return nil
	}
	of := make(map[string]bool)
	for _, name := range strings.Split(v, ",") {
		if !slices.Contains(classes, name) || of[name] {
			t.Fatalf("%s names %q: want classes of SEGMENT_TIERS (%s), each once", knob, name, strings.Join(classes, ","))
		}
		of[name] = true
	}
	return of
}

// newSmallWishes reads SMSG_PP_WANT and its two companions into pp; nil without SMSG_PP_WANT.
func newSmallWishes(t cell.TB, pp *gossipsub.PushPull, class, classes []string) *smallWishes {
	t.Helper()
	want, all := smallClassesOf(t, "SMSG_PP_WANT", classes), smallClassesOf(t, "SMSG_PP_WANT_ALL", classes)
	others := scenario.Getenv("SMSG_PP_OTHERS")
	if others != "" && others != "share" {
		t.Fatalf("bad SMSG_PP_OTHERS %q (want share)", others)
	}
	if want == nil {
		if all != nil || others != "" {
			t.Fatalf("SMSG_PP_WANT_ALL and SMSG_PP_OTHERS need SMSG_PP_WANT")
		}
		return nil
	}
	s := &smallWishes{want: make([]bool, len(class))}
	s.ids.Store(&map[peer.ID]bool{})
	asking, pushing := 0, 0
	for i, c := range class {
		if s.want[i] = want[c]; want[c] {
			asking++
		}
		if all == nil || all[c] {
			pushing++
		}
	}
	pp.Choice = func(i int) *pubsub.PushChoice {
		return &pubsub.PushChoice{
			Wants:  func(p peer.ID) bool { return (*s.ids.Load())[p] },
			All:    all == nil || all[class[i]],
			Others: others == "share",
		}
	}
	rest := "announcements only"
	if others == "share" {
		rest = "their share of the pushes"
	}
	pp.Wishes = fmt.Sprintf("; %d nodes ask for pushes (SMSG_PP_WANT), %d push to every mesh peer that asked (SMSG_PP_WANT_ALL), "+
		"and the peers that didn't ask get %s (SMSG_PP_OTHERS)", asking, pushing, rest)
	return s
}

// smallPushPullSays reads SMSG_PP_SAY into pp.
func smallPushPullSays(t cell.TB, pp *gossipsub.PushPull, class, classes []string) {
	t.Helper()
	v := scenario.Getenv("SMSG_PP_SAY")
	if v == "" {
		return
	}
	if !pp.Extension {
		t.Fatalf("SMSG_PP_SAY needs SMSG_PP_EXTENSION")
	}
	if v == "all" {
		pp.Says, pp.Said = func(int) bool { return true }, "; every node says it (SMSG_PP_SAY=all)"
		return
	}
	of, n := smallClassesOf(t, "SMSG_PP_SAY", classes), 0
	for _, c := range class {
		if of[c] {
			n++
		}
	}
	pp.Says, pp.Said = func(i int) bool { return of[class[i]] }, fmt.Sprintf("; the %d nodes of %s say it (SMSG_PP_SAY)", n, v)
}

// smallPushPull reads the knobs; nil without SMSG_PP_KINDS. kinds are the slot's kinds, topicKind each topic's, class
// each node's link class and classes their order.
func smallPushPull(t cell.TB, v *cell.MeshVariant, kinds []smallKind, topicKind map[string]int, class, classes []string) (*gossipsub.PushPull, *smallWishes) {
	t.Helper()
	names := scenario.Getenv("SMSG_PP_KINDS")
	degree, limit := scenario.Getenv("SMSG_PP_R"), scenario.Getenv("SMSG_PP_LIMIT")
	if names == "" {
		if degree != "" || limit != "" {
			t.Fatalf("SMSG_PP_R and SMSG_PP_LIMIT need SMSG_PP_KINDS")
		}
		for _, knob := range []string{"SMSG_PP_WANT", "SMSG_PP_WANT_ALL", "SMSG_PP_OTHERS", "SMSG_PP_EXTENSION", "SMSG_PP_SAY", "SMSG_PP_LIMIT_COUNTS"} {
			if scenario.Getenv(knob) != "" {
				t.Fatalf("%s needs SMSG_PP_KINDS", knob)
			}
		}
		return nil, nil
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
	switch x := scenario.Getenv("SMSG_PP_LIMIT_COUNTS"); {
	case x == "":
	case x == "control" && pp.Limit > 0:
		pp.AnyControl = true
	default:
		t.Fatalf("bad SMSG_PP_LIMIT_COUNTS %q (want control, with SMSG_PP_LIMIT)", x)
	}
	switch x := scenario.Getenv("SMSG_PP_EXTENSION"); x {
	case "":
	case "1", "count":
		pp.Extension, pp.Counted = true, x == "count"
	default:
		t.Fatalf("bad SMSG_PP_EXTENSION %q (want 1 or count)", x)
	}
	smallPushPullSays(t, pp, class, classes)
	wishes := newSmallWishes(t, pp, class, classes)
	t.Logf("      %s", pp.SetupLine())
	return pp, wishes
}
