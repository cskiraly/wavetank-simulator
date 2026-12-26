// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

// This test checks choices.go's sums on choices made by hand.

import (
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

func TestSmallChoices(t *testing.T) {
	const mbps = 1_000_000
	w := &smallWorkload{class: []string{"vps", "vps", "home", "home"}, classes: []string{"vps", "home"}, topicKind: map[string]int{"v": 0, "p": 1},
		kinds: []smallKind{{spec: smallKindSpec{name: "votes"}}, {spec: smallKindSpec{name: "payload"}}}}
	c := &smallChoices{w: w, index: map[peer.ID]int{"a": 0, "b": 1, "c": 2, "d": 3}, silent: &smallSilent{is: []bool{false, true, false, false}},
		up: []int{500 * mbps, 500 * mbps, 25 * mbps, 25 * mbps}, down: []int{500 * mbps, 500 * mbps, 50 * mbps, 50 * mbps},
		oneWay: func(i, j int) time.Duration { return time.Duration(10*(j+1)) * time.Millisecond },
		bytes:  []int{0, 1_000_000}, kinds: make([]smallChoice, 2), asked: make([]atomic.Int64, 4), retried: make([]atomic.Int64, 4)}
	d := c.trace(3)
	d.Asked("a", "p", false)
	d.Asked("c", "p", true)
	// To d, with 50 Mbps down, 1 MB takes 160 ms from a and b and 320 ms from c, after round trips of 20, 40 and 60 ms.
	d.Chosen("p", []peer.ID{"a", "b", "c"}, "c")
	d.Asked("b", "p", true)
	d.Chosen("p", []peer.ID{"a", "b"}, "b")
	// The two choices have announcers a, b and c, then a and b: a random one takes (180+200+380)/3 and (180+200)/2 ms.
	want := []string{"choices of retries in the slot: votes 0 requests, 0 retries, 0 choices among 0.0, to a peer that leaves requests unanswered 0 (at random 0.0), " +
		"alone ms chosen 0.0 random 0.0 best 0.0; payload 3 requests, 2 retries, 2 choices among 2.5, to a peer that leaves requests unanswered 1 (at random 0.8), " +
		"alone ms chosen 290.0 random 221.7 best 180.0",
		"retries received (cell so far): vps 1 of 2 requests, a node p50 1 max 1; home 1 of 1 requests, a node p50 1 max 1"}
	if got := c.lines(); !slices.Equal(got, want) {
		t.Errorf("lines\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if got := c.lines()[0]; strings.Count(got, " 0 choices") != 2 {
		t.Errorf("the next slot's line %q still has choices", got)
	}
	if (*smallChoices)(nil).lines() != nil {
		t.Error("lines without SEGMENT_ASK_ORDER")
	}
}
