// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/arm/gossipsub"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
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
		on, of [2]int
		errs   int
		line   string
	}{
		{[2]int{4, 0}, [2]int{4, 4}, 0, "2 of 2 routers read, 0 of them not as picked"},
		{[2]int{3, 0}, [2]int{4, 4}, 1, "2 of 2 routers read, 1 of them not as picked"},
		{[2]int{4, 1}, [2]int{4, 4}, 1, "2 of 2 routers read, 1 of them not as picked"},
		{[2]int{0, 4}, [2]int{4, 4}, 2, "2 of 2 routers read, 2 of them not as picked"},
		{[2]int{0, 0}, [2]int{0, 0}, 0, "0 of 2 routers read, 0 of them not as picked"},
	} {
		l := &lineTB{TB: t}
		a.report(l, smallWorkload{}, make([]*smallTracer, 2), nil, nil, 0, time.Time{}, 0, nil, func(i int) (int, int) { return c.on[i], c.of[i] })
		if len(l.errs) != c.errs || len(l.lines) != 1 || !strings.Contains(l.lines[0], c.line) {
			t.Errorf("%+v: errors %q, lines %q", c, l.errs, l.lines)
		}
	}
}
