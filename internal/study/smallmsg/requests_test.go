// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

// These tests check requests.go: the requests by kind, and which nodes are silent.

import (
	"slices"
	"strings"
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
)

func TestSmallSilentNodes(t *testing.T) {
	var class []string
	for _, c := range []struct {
		name string
		n    int
	}{{"pools", 10}, {"home", 40}} {
		for range c.n {
			class = append(class, c.name)
		}
	}
	classes := []string{"pools", "home"}
	cut := &smallCut{is: smallCutOff(class, classes, 10, 7)}
	a := smallSilentNodes(class, classes, 10, 7, cut)
	if !slices.Equal(a, smallSilentNodes(class, classes, 10, 7, cut)) {
		t.Error("two draws of one seed differ")
	}
	if slices.Equal(a, smallSilentNodes(class, classes, 10, 8, cut)) {
		t.Error("two seeds draw the same nodes")
	}
	got := map[string]int{}
	for i, is := range a {
		if is {
			got[class[i]]++
			if cut.is[i] {
				t.Errorf("node %d is cut off and silent", i)
			}
		}
	}
	if got["pools"] != 1 || got["home"] != 4 {
		t.Errorf("silent nodes %v, want 1 of 10 and 4 of 40", got)
	}
}

// TestSmallWindows: a slot's lines give the requests since the last slot's end, by kind and group; nodes that don't
// count print nothing; and a request on a topic of no kind is an error.
func TestSmallWindows(t *testing.T) {
	w := &smallWorkload{class: []string{"home", "home", "home"}, classes: []string{"home"}, topicKind: map[string]int{"v": 0, "b": 1},
		kinds: []smallKind{{spec: smallKindSpec{name: "votes"}}, {spec: smallKindSpec{name: "block"}}}}
	cut := &smallCut{is: []bool{true, false, false}}
	// Node i has made requests[i] by topic, all in the first window's bin but the block's, in the last.
	last := len(pubsub.RequestWindowBounds)
	requests := []map[string]int64{{"v": 3}, {"v": 2, "b": 1}, nil}
	read := func(i int) (all pubsub.RequestRulesStat, by map[string]pubsub.RequestWindowStat, ok bool) {
		if requests[i] == nil {
			return all, nil, false
		}
		by = map[string]pubsub.RequestWindowStat{}
		for topic, n := range requests[i] {
			bin := 0
			if topic == "b" {
				bin = last
			}
			x := pubsub.RequestWindowStat{Requests: n, Again: n - 1}
			x.Windows[bin] = n
			all.Windows[bin] += n
			by[topic] = x
		}
		return all, by, true
	}
	sw := newSmallWindows()
	slot := func(want ...string) {
		t.Helper()
		l := &lineTB{TB: t}
		if got := sw.lines(l, w, cut, read); len(l.errs) != 0 || !slices.Equal(got, want) {
			t.Errorf("errors %q, lines\n%s\nwant\n%s", l.errs, strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	}
	const none = " 0 requests, 0 asked again, 0 by the peer's own estimate, windows in ms"
	slot("requests by kind [cut-off home] in the slot: votes 3 requests, 2 asked again, 0 by the peer's own estimate, windows in ms <=200:3; block"+none,
		"requests by kind [other home] in the slot: votes 2 requests, 1 asked again, 0 by the peer's own estimate, windows in ms <=200:2; block 1 requests, 0 asked again, 0 by the peer's own estimate, windows in ms above:1")
	requests[1]["v"] = 6
	slot("requests by kind [cut-off home] in the slot: votes"+none+"; block"+none,
		"requests by kind [other home] in the slot: votes 4 requests, 4 asked again, 0 by the peer's own estimate, windows in ms <=200:4; block"+none)
	requests[0]["another"] = 1
	l := &lineTB{TB: t}
	if sw.lines(l, w, cut, read); len(l.errs) != 1 {
		t.Errorf("a topic of no kind: errors %q, want one", l.errs)
	}
	requests = make([]map[string]int64, 3)
	slot()
}

// TestSmallSilentRefused: the silent nodes take the cut-off nodes' percentages, and need every kind on gossipsub.
func TestSmallSilentRefused(t *testing.T) {
	for _, c := range []struct {
		v  string
		sg bool
		ok bool
	}{{"", false, true}, {"", true, true}, {"0", false, false}, {"51", false, false}, {"10", true, false}} {
		t.Setenv("SMSG_SILENT_PCT", c.v)
		w := &smallWorkload{kinds: []smallKind{{sg: c.sg}}}
		if ok := !stopsCell(func(tb cell.TB) { newSmallSilent(tb, w, nil, 7) }); ok != c.ok {
			t.Errorf("%+v: accepted %t", c, ok)
		}
	}
}
