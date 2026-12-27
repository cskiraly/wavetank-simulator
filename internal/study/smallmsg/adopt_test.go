// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	blankhost "github.com/libp2p/go-libp2p/p2p/host/blank"
	swarmt "github.com/libp2p/go-libp2p/p2p/net/swarm/testing"
)

// TestSmallAdopting: the share holds among each class's cut-off nodes and among its others, a seed always picks the same
// nodes, and a larger share adds to a smaller one's.
func TestSmallAdopting(t *testing.T) {
	var class []string
	for name, n := range map[string]int{"a": 100, "b": 700, "c": 3} {
		for range n {
			class = append(class, name)
		}
	}
	classes := []string{"a", "b", "c", "none"}
	cut := &smallCut{is: smallCutOff(class, classes, 10, 1024)}
	half := smallAdopting(class, classes, 50, 1024, cut)
	got := map[string]int{}
	for i, is := range half {
		if is {
			got[fmt.Sprintf("%s %t", class[i], cut.is[i])]++
		}
	}
	want := map[string]int{"a true": 5, "a false": 45, "b true": 35, "b false": 315, "c true": 1, "c false": 1}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("adopting %v, want %v", got, want)
	}
	tenth, again, other := smallAdopting(class, classes, 10, 1024, cut), smallAdopting(class, classes, 50, 1024, cut), smallAdopting(class, classes, 50, 2048, cut)
	differ := 0
	for i := range half {
		if tenth[i] && !half[i] {
			t.Fatalf("node %d adopts at 10 percent and not at 50", i)
		}
		if half[i] != again[i] {
			t.Fatal("a seed must pick the same nodes every time")
		}
		if half[i] != other[i] {
			differ++
		}
	}
	if differ == 0 {
		t.Fatal("another seed must pick other nodes")
	}
}

// TestSmallAdoptRefused: SMSG_ADOPT takes 1 to 99 and needs Gossipsub-Plus's knobs.
func TestSmallAdoptRefused(t *testing.T) {
	for _, c := range []struct {
		v    string
		plus bool
		ok   bool
	}{{"", false, true}, {"", true, true}, {"10", true, true}, {"99", true, true}, {"0", true, false}, {"100", true, false}, {"x", true, false}, {"10", false, false}} {
		t.Setenv("SMSG_ADOPT", c.v)
		v := &cell.MeshVariant{}
		if c.plus {
			v.Plus = &gossipsub.Plus{Pace: 1}
		}
		w := &smallWorkload{class: []string{"a", "a"}, classes: []string{"a"}}
		if ok := !stopsCell(func(tb cell.TB) { newSmallAdopt(tb, v, w, nil, 7) }); ok != c.ok {
			t.Errorf("%+v: accepted %t", c, ok)
		}
	}
}

// TestSmallAdoptOptions: a node that adopts the rules has their options, another has none, and without SMSG_ADOPT every
// node has them.
func TestSmallAdoptOptions(t *testing.T) {
	class := make([]string, 40)
	for i := range class {
		class[i] = "a"
	}
	for _, pct := range []string{"", "25"} {
		t.Setenv("SMSG_ADOPT", pct)
		v := &cell.MeshVariant{Plus: &gossipsub.Plus{Pace: 1}}
		w := &smallWorkload{class: class, classes: []string{"a"}}
		a := newSmallAdopt(t, v, w, nil, 7)
		with := 0
		for i := range class {
			has := len(v.Plus.Opts(i)) > 0
			if a != nil && has != a.is[i] {
				t.Errorf("node %d: options %t, adopting %t", i, has, a.is[i])
			}
			if has {
				with++
			}
		}
		if want := map[string]int{"": 40, "25": 10}[pct]; with != want {
			t.Errorf("SMSG_ADOPT=%q: %d nodes have the rules, want %d", pct, with, want)
		}
	}
}

// TestSmallAdoptRouters: the report reads the routers, and fails the cell when one runs a part of the rules, or none of
// them, against what its node was picked for.
func TestSmallAdoptRouters(t *testing.T) {
	a := &smallAdopt{is: []bool{true, false}}
	for _, c := range []struct {
		wrong [2][]string
		of    int
		errs  int
		line  string
	}{
		{[2][]string{}, 4, 0, "2 of 2 routers read, 0 of them not as picked"},
		{[2][]string{{"the pace"}}, 4, 1, "2 of 2 routers read, 1 of them not as picked"},
		{[2][]string{{"the pace", "push-pull"}, {"push-pull"}}, 4, 2, "2 of 2 routers read, 2 of them not as picked"},
		{[2][]string{}, 0, 0, "0 of 2 routers read, 0 of them not as picked"},
	} {
		l := &lineTB{TB: t}
		a.report(l, smallWorkload{}, make([]*smallTracer, 2), nil, nil, 0, time.Time{}, 0, nil, func(i int) ([]string, int) { return c.wrong[i], c.of })
		if len(l.errs) != c.errs || len(l.lines) != 1 || !strings.Contains(l.lines[0], c.line) {
			t.Errorf("%+v: errors %q, lines %q", c, l.errs, l.lines)
		}
	}
}

// TestSmallAdoptOthersPlus: under SMSG_ADOPT_OTHERS=plus the others' routers run Gossipsub-Plus's pieces and not push-pull,
// at gossipsub's own limits, and the setting needs both SMSG_ADOPT and SMSG_PP_KINDS.
func TestSmallAdoptOthersPlus(t *testing.T) {
	for _, c := range []struct {
		others, adopt string
		pull, ok      bool
	}{{"plus", "50", true, true}, {"plus-limits", "50", true, true}, {"plus-limits", "50", false, false}, {"", "50", true, true}, {"plus", "", true, false}, {"plus", "50", false, false}, {"stock", "50", true, false}} {
		t.Setenv("SMSG_ADOPT", c.adopt)
		t.Setenv("SMSG_ADOPT_OTHERS", c.others)
		v := &cell.MeshVariant{Plus: &gossipsub.Plus{Pace: 1}}
		if c.pull {
			v.Plus.Pull = &gossipsub.PushPull{}
		}
		w := &smallWorkload{class: []string{"a", "a"}, classes: []string{"a"}}
		if ok := !stopsCell(func(tb cell.TB) { newSmallAdopt(tb, v, w, nil, 7) }); ok != c.ok || ok && (v.Plus.OthersPlus != (c.others != "") || v.Plus.OthersLimits != (c.others == "plus-limits")) {
			t.Errorf("%+v: accepted %t, the others follow Gossipsub-Plus %t, at the cell's limits %t", c, ok, v.Plus.OthersPlus, v.Plus.OthersLimits)
		}
	}
	for knob, value := range map[string]string{"SEGMENT_GOSSIP_PACE": "16", "SEGMENT_IWANT_DISCIPLINE_MS": "200", "SEGMENT_OFFER_TABLE": "1",
		"SEGMENT_IHAVE_PARK": "1", "SEGMENT_MAX_IHAVE_MESSAGES": "512", "SEGMENT_IHAVE_COUNT": "ihave", "SEGMENT_REQUEST_RULES": "checks"} {
		t.Setenv(knob, value)
	}
	for _, othersPlus := range []bool{false, true} {
		p := gossipsub.PlusFromEnv(t)
		p.Pull = &gossipsub.PushPull{Match: func(string) bool { return true }, R: 2, Limit: 512, Extension: true}
		p.Adopts, p.OthersPlus = func(i int) bool { return i == 0 }, othersPlus
		for i := range 2 {
			ps, err := pubsub.NewGossipSub(t.Context(), blankhost.NewBlankHost(swarmt.GenSwarm(t)), p.Opts(i)...)
			if err != nil {
				t.Fatal(err)
			}
			if wrong, of := p.Runs(i, ps); len(wrong) > 0 || of != 5 {
				t.Errorf("the others follow Gossipsub-Plus %t, node %d: wrong in %q, of %d pieces, want none of 5", othersPlus, i, wrong, of)
			}
			// The same router against what the other node was picked for.
			want := []string{"push-pull", "the extension", "a limit of"}
			if !othersPlus {
				want = append([]string{"the pace", "the rules on requests"}, want...)
			}
			if wrong, _ := p.Runs(1-i, ps); !slices.EqualFunc(wrong, want, strings.HasPrefix) {
				t.Errorf("the others follow Gossipsub-Plus %t, node %d's router as the other node's: wrong in %q, want %q", othersPlus, i, wrong, want)
			}
			if _, ok := ps.PushPullPeers(); ok != (i == 0) {
				t.Errorf("node %d: uses the extension %t", i, ok)
			}
		}
	}
}

// TestSmallPushPullSays: SMSG_PP_SAY names who says the extension, apart from who runs Gossipsub-PushPull. Each router has
// the pieces and the limits that follow, and refuses the setting without the extension, with a class that the cell doesn't
// have, and beside nodes of stock gossipsub.
func TestSmallPushPullSays(t *testing.T) {
	for knob, value := range map[string]string{"SEGMENT_IWANT_DISCIPLINE_MS": "200", "SEGMENT_OFFER_TABLE": "1", "SEGMENT_MAX_IHAVE_MESSAGES": "512",
		"SEGMENT_IHAVE_COUNT": "ihave", "SMSG_PP_KINDS": "votes", "SMSG_PP_LIMIT": "512"} {
		t.Setenv(knob, value)
	}
	kinds, topicKind := []smallKind{{spec: smallKindSpec{name: "votes"}}}, map[string]int{"t": 0}
	w := &smallWorkload{class: []string{"pools", "pools", "home", "home"}, classes: []string{"pools", "home"}} // one of each class runs push-pull
	for _, c := range []struct {
		say, extension, others string
		says                   func(i int, pulls bool) bool
		limits                 bool // of the nodes that neither run push-pull nor say it
		setup, refused         string
	}{
		{extension: "1", others: "plus", says: func(_ int, pulls bool) bool { return pulls }, setup: "on top (SMSG_PP_EXTENSION=1)"},
		{extension: "1", others: "plus-limits", says: func(_ int, pulls bool) bool { return pulls }, limits: true, setup: "on top (SMSG_PP_EXTENSION=1)"},
		{say: "all", extension: "1", others: "plus", says: func(int, bool) bool { return true }, setup: "every node says it (SMSG_PP_SAY=all)"},
		{say: "home", extension: "count", others: "plus", says: func(i int, _ bool) bool { return i >= 2 }, setup: "the 2 nodes of home say it (SMSG_PP_SAY)"},
		{say: "all", others: "plus", refused: "SMSG_PP_SAY needs SMSG_PP_EXTENSION"},
		{say: "slow", extension: "1", others: "plus", refused: "SMSG_PP_SAY names"},
		{say: "all", extension: "1", refused: "SMSG_PP_SAY needs SMSG_ADOPT_OTHERS"},
	} {
		t.Setenv("SMSG_PP_SAY", c.say)
		t.Setenv("SMSG_PP_EXTENSION", c.extension)
		t.Setenv("SMSG_ADOPT", "50")
		t.Setenv("SMSG_ADOPT_OTHERS", c.others)
		v := &cell.MeshVariant{Plus: gossipsub.PlusFromEnv(t)}
		var a *smallAdopt
		got := slotsRefusal(func(t cell.TB) {
			v.Plus.Pull, _ = smallPushPull(t, v, kinds, topicKind, w.class, w.classes)
			a = newSmallAdopt(t, v, w, nil, 7)
		})
		if !strings.Contains(got, c.refused) || (got == "") != (c.refused == "") {
			t.Errorf("%+v: refused with %q", c, got)
		}
		if got != "" || c.refused != "" {
			continue
		}
		if setup := v.Plus.Pull.SetupLine(); !strings.HasSuffix(setup, c.setup) {
			t.Errorf("%+v: setup line %q, want it to end with %q", c, setup, c.setup)
		}
		for i := range w.class {
			ps, err := pubsub.NewGossipSub(t.Context(), blankhost.NewBlankHost(swarmt.GenSwarm(t)), v.Plus.Opts(i)...)
			if err != nil {
				t.Fatal(err)
			}
			if wrong, _ := v.Plus.Runs(i, ps); len(wrong) > 0 {
				t.Errorf("%+v: node %d is wrong in %q", c, i, wrong)
			}
			pulls, says := a.is[i], c.says(i, a.is[i])
			if _, heeds := ps.PushPullPeers(); heeds != (pulls || says) {
				t.Errorf("%+v: node %d heeds its peers' extension %t, runs push-pull %t, says it %t", c, i, heeds, pulls, says)
			}
			want := gossipsub.MeshParams().MaxIHaveMessages
			if pulls || says || c.limits {
				want = 512
			}
			if n, only, _ := ps.IHaveLimit(); n != want || only != (want == 512) {
				t.Errorf("%+v: node %d has a limit of %d announcements (IHAVEs alone %t), want %d", c, i, n, only, want)
			}
		}
	}
}

// TestSmallAdoptRow: the row has the picked nodes in their order.
func TestSmallAdoptRow(t *testing.T) {
	a := &smallAdopt{is: []bool{true, false, false, true, true}}
	if got := a.row(func(i int) bool { return i != 1 }); got != "1011" {
		t.Errorf("row %q, want 1011", got)
	}
}

// TestSmallAdoptExtension: the check passes when each adopting node knows the adopting peers it is connected to, and finds
// a peer missing, one too many, one that left, and a node that uses the extension without being picked, or the reverse.
func TestSmallAdoptExtension(t *testing.T) {
	ids := []peer.ID{"a", "b", "c", "d"} // a, b and c adopt
	type told struct {
		peers []peer.ID
		ok    bool
	}
	good := []told{{[]peer.ID{"b", "c"}, true}, {[]peer.ID{"a", "c"}, true}, {[]peer.ID{"a", "b"}, true}, {nil, false}}
	for name, c := range map[string]struct {
		node int
		told told
		errs int
	}{
		"as it is":             {0, good[0], 0},
		"one missing":          {0, told{[]peer.ID{"b"}, true}, 1},
		"one too many":         {1, told{[]peer.ID{"a", "c", "d"}, true}, 1},
		"one that left":        {2, told{[]peer.ID{"a", "b", "x"}, true}, 1},
		"used, but not picked": {3, told{nil, true}, 1},
		"picked, but not used": {0, told{nil, false}, 1},
	} {
		known := slices.Clone(good)
		known[c.node] = c.told
		a := &smallAdopt{is: []bool{true, true, true, false}}
		l := &lineTB{TB: t}
		a.extension(l, &gossipsub.PushPull{Extension: true}, 4, func(i int) peer.ID { return ids[i] },
			func(i int) []peer.ID {
				return slices.DeleteFunc(slices.Clone(ids), func(p peer.ID) bool { return p == ids[i] })
			},
			func(i int) ([]peer.ID, bool) { return known[i].peers, known[i].ok })
		if len(l.errs) != c.errs || len(l.lines) != 1 {
			t.Errorf("%s: errors %q, lines %q", name, l.errs, l.lines)
		}
	}
	// Only b and d say it, and d doesn't adopt: a and c heed it, and d, which says it, does too.
	apart := []told{{[]peer.ID{"b", "d"}, true}, {[]peer.ID{"d"}, true}, {[]peer.ID{"b", "d"}, true}, {[]peer.ID{"b"}, true}}
	for name, c := range map[string]struct {
		node int
		told told
		errs int
	}{
		"said apart, as it is":       {0, apart[0], 0},
		"said apart, an adopter too": {0, told{[]peer.ID{"b", "c", "d"}, true}, 1},
		"said apart, one missing":    {2, told{[]peer.ID{"b"}, true}, 1},
		"said, but not heeded":       {3, told{nil, false}, 1},
	} {
		known := slices.Clone(apart)
		known[c.node] = c.told
		l := &lineTB{TB: t}
		(&smallAdopt{is: []bool{true, true, true, false}}).extension(l, &gossipsub.PushPull{Extension: true, Says: func(i int) bool { return i%2 == 1 }}, 4,
			func(i int) peer.ID { return ids[i] },
			func(i int) []peer.ID {
				return slices.DeleteFunc(slices.Clone(ids), func(p peer.ID) bool { return p == ids[i] })
			},
			func(i int) ([]peer.ID, bool) { return known[i].peers, known[i].ok })
		if len(l.errs) != c.errs || len(l.lines) != 1 || !strings.Contains(l.lines[0], "2 of 4 nodes have it") {
			t.Errorf("%s: errors %q, lines %q", name, l.errs, l.lines)
		}
	}
	// Where all adopt, every node has to know it of every peer: here node 3 doesn't use it, and the others don't know it of node 3.
	l := &lineTB{TB: t}
	(*smallAdopt)(nil).extension(l, &gossipsub.PushPull{Extension: true}, 4, func(i int) peer.ID { return ids[i] },
		func(i int) []peer.ID {
			return slices.DeleteFunc(slices.Clone(ids), func(p peer.ID) bool { return p == ids[i] })
		},
		func(i int) ([]peer.ID, bool) { return good[i].peers, good[i].ok })
	if len(l.errs) != 4 {
		t.Errorf("all adopt: errors %q", l.errs)
	}
}
