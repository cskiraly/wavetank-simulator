// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

import (
	"strings"
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/libp2p/go-libp2p/core/peer"
)

// TestSmallWishes: the classes of SMSG_PP_WANT ask for pushes, those of SMSG_PP_WANT_ALL push to all that asked, and
// SMSG_PP_OTHERS lets the others share.
func TestSmallWishes(t *testing.T) {
	class, classes := []string{"pools", "vps", "home", "home"}, []string{"pools", "vps", "home"}
	for _, c := range []struct {
		want, all, others string
		pushes            []bool // by node: it pushes to all that asked
		share             bool
		setup             string
	}{
		{want: "pools,vps", pushes: []bool{true, true, true, true}, setup: "2 nodes ask for pushes (SMSG_PP_WANT), 4 push to every"},
		{want: "pools,vps", all: "pools", pushes: []bool{true, false, false, false}, setup: "1 push to every mesh peer that asked (SMSG_PP_WANT_ALL), and the peers that didn't ask get announcements only"},
		{want: "vps", all: "pools,vps", others: "share", pushes: []bool{true, true, false, false}, share: true, setup: "get their share of the pushes"},
	} {
		t.Setenv("SMSG_PP_WANT", c.want)
		t.Setenv("SMSG_PP_WANT_ALL", c.all)
		t.Setenv("SMSG_PP_OTHERS", c.others)
		pp := &gossipsub.PushPull{Kinds: "votes", R: 2}
		s := newSmallWishes(t, pp, class, classes)
		if setup := pp.SetupLine(); !strings.Contains(setup, c.setup) {
			t.Errorf("%+v: setup line %q lacks %q", c, setup, c.setup)
		}
		s.ids.Store(&map[peer.ID]bool{"asked": true})
		for i := range class {
			if want := strings.Contains(c.want, class[i]); s.want[i] != want {
				t.Errorf("%+v: node %d asks for pushes: %v, want %v", c, i, s.want[i], want)
			}
			got := pp.Choice(i)
			if got.All != c.pushes[i] || got.Others != c.share || !got.Wants("asked") || got.Wants("other") {
				t.Errorf("%+v: node %d pushes to all that asked: %v, the others share: %v", c, i, got.All, got.Others)
			}
		}
	}
}

// TestSmallWishesRefused: the three knobs refuse a class that the cell doesn't have, one named twice, another value, and
// each other's absence.
func TestSmallWishesRefused(t *testing.T) {
	for _, c := range []struct{ want, all, others, says string }{
		{want: "pools,fast", says: "SMSG_PP_WANT names"},
		{want: "pools,pools", says: "SMSG_PP_WANT names"},
		{want: "pools", all: "slow", says: "SMSG_PP_WANT_ALL names"},
		{want: "pools", others: "none", says: "bad SMSG_PP_OTHERS"},
		{all: "pools", says: "need SMSG_PP_WANT"},
		{others: "share", says: "need SMSG_PP_WANT"},
	} {
		t.Setenv("SMSG_PP_WANT", c.want)
		t.Setenv("SMSG_PP_WANT_ALL", c.all)
		t.Setenv("SMSG_PP_OTHERS", c.others)
		if got := slotsRefusal(func(t cell.TB) {
			newSmallWishes(t, &gossipsub.PushPull{}, []string{"pools", "home"}, []string{"pools", "home"})
		}); !strings.Contains(got, c.says) {
			t.Errorf("%+v: failed with %q, want %q", c, got, c.says)
		}
	}
	t.Setenv("SMSG_PP_WANT", "")
	t.Setenv("SMSG_PP_WANT_ALL", "")
	t.Setenv("SMSG_PP_OTHERS", "")
	pp := &gossipsub.PushPull{}
	if s := newSmallWishes(t, pp, []string{"pools"}, []string{"pools"}); s != nil || pp.Choice != nil || pp.Wishes != "" {
		t.Error("a choice without SMSG_PP_WANT")
	}
}

// TestSmallPushPullLimitCounts: SMSG_PP_LIMIT_COUNTS=control changes what counts towards SMSG_PP_LIMIT, says so in the
// setup line, and needs the limit and the kinds.
func TestSmallPushPullLimitCounts(t *testing.T) {
	kinds, topicKind := []smallKind{{spec: smallKindSpec{name: "votes"}}}, map[string]int{"t": 0}
	class, classes := []string{"pools"}, []string{"pools"}
	for _, c := range []struct {
		kinds, limit, counts, says string
		any                        bool
	}{
		{kinds: "votes", limit: "10", counts: "control", any: true},
		{kinds: "votes", limit: "10"},
		{kinds: "votes", counts: "control", says: "bad SMSG_PP_LIMIT_COUNTS"},
		{kinds: "votes", limit: "10", counts: "ihave", says: "bad SMSG_PP_LIMIT_COUNTS"},
		{counts: "control", says: "needs SMSG_PP_KINDS"},
	} {
		t.Setenv("SMSG_PP_KINDS", c.kinds)
		t.Setenv("SMSG_PP_LIMIT", c.limit)
		t.Setenv("SMSG_PP_LIMIT_COUNTS", c.counts)
		var pp *gossipsub.PushPull
		got := slotsRefusal(func(t cell.TB) {
			pp, _ = smallPushPull(t, &cell.MeshVariant{Plus: &gossipsub.Plus{}}, kinds, topicKind, class, classes)
		})
		if !strings.Contains(got, c.says) || (got == "") != (c.says == "") {
			t.Errorf("%+v: failed with %q", c, got)
			continue
		}
		if c.says == "" && (pp.AnyControl != c.any || strings.Contains(pp.SetupLine(), "10 RPCs with a control message") != c.any) {
			t.Errorf("%+v: counts every RPC with a control message %t, setup %q", c, pp.AnyControl, pp.SetupLine())
		}
	}
}
