// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cells_test

// The known answers' items: what a seed fixes in a check cell's printed lines, and its outcomes, read the way the
// check against v0.1.0 read them (docs/scenarios.md, "Known answers"). The quantities that vary from run to run of
// one binary (latencies, bytes, duplicates, announce counts) are no item: the check judged them by bands drawn from
// many runs. Neither are five things that varied, or may vary, between runs of one binary at one seed:
//   - the payload by the cutoff on the stock-gossipsub small-messages cells: its last delivery can land past the
//     cutoff (98 of 99 nodes in one run of 288);
//   - the aggregates by the cutoff on the seacast-go small-messages cell: an aggregator that publishes against its
//     skip adds aggregates that not every member gets (one run of 150);
//   - the horizon's dups and cancel lines on the whole arm, which print only when a node has completed by the
//     horizon: wanted at most once, and when present they must match their pattern;
//   - which publishes, and how many, a node admitted to no peer: only whether there were any (an earlier build's
//     release failed on each, and this build's counts them on each slot's seacast-go line);
//   - on the stock-gossipsub small-messages cells, the delivered pairs of the aggregates, the PTC votes and the
//     aggregates' votes, and the aggregates' wanted pairs: only whether each reached every member by the cutoff.

import (
	"fmt"
	"regexp"
	"strings"
)

// profile is how a check cell is read.
type profile int

const (
	payloadWhole  profile = iota // the payload cell on stock gossipsub (the whole arm)
	payloadGossip                // the payload cell with seacast-go on its gossipsub binding
	payloadWaggle                // the payload cell with seacast-go on its Waggle binding
	smallGossip                  // the small-messages cell, every message on stock gossipsub
	smallSeacast                 // the small-messages cell, every kind on seacast-go's Waggle binding
)

// knownItem is one thing a seed fixes, by name.
type knownItem struct{ name, value string }

// knownRead is what knownItems reads from a run: its items, the lines it wants and does not find as it wants them,
// and the indexes of the lines it read (a fixture keeps those).
type knownRead struct {
	items    []knownItem
	problems []string
	used     map[int]bool
}

func (r *knownRead) add(name, value string) { r.items = append(r.items, knownItem{name, value}) }

func (r *knownRead) problem(format string, args ...any) {
	r.problems = append(r.problems, fmt.Sprintf(format, args...))
}

// prefix is t.Logf's "file.go:line: ", which changes with the code around a line.
var prefix = regexp.MustCompile(`^[A-Za-z0-9_]+\.go:\d+: ?`)

// knownLines returns a run's printed lines without their indentation and t.Logf's prefix.
func knownLines(out string) []string {
	ls := strings.Split(strings.ReplaceAll(out, "\r\n", "\n"), "\n")
	for i, x := range ls {
		ls[i] = strings.TrimSpace(prefix.ReplaceAllString(strings.TrimSpace(x), ""))
	}
	return ls
}

// finalStatus is go test's last line, PASS or FAIL.
var finalStatus = regexp.MustCompile(`^(PASS|FAIL)$`)

// knownItems reads a run's lines as the profile p says.
func knownItems(p profile, ls []string) knownRead {
	r := knownRead{used: map[int]bool{}}
	if p >= smallGossip {
		smallItems(&r, p, ls)
	} else {
		payloadItems(&r, p, ls)
	}
	status := ""
	for i, x := range ls {
		if finalStatus.MatchString(x) {
			status, r.used[i] = x, true
		}
	}
	if status == "" {
		r.problem("no final PASS or FAIL line")
	}
	r.add("status", status)
	return r
}

// matches returns the submatches of each line rx matches, and marks those lines used.
func (r *knownRead) matches(rx *regexp.Regexp, ls []string, from, to int) [][]string {
	var out [][]string
	for i := from; i < to; i++ {
		if m := rx.FindStringSubmatch(ls[i]); m != nil {
			out = append(out, m)
			r.used[i] = true
		}
	}
	return out
}

// one returns the submatches of the one line rx matches in ls[from:to], or nil and a problem.
func (r *knownRead) one(what string, rx *regexp.Regexp, ls []string, from, to int) []string {
	ms := r.matches(rx, ls, from, to)
	if len(ms) != 1 {
		r.problem("wants one %s line, finds %d", what, len(ms))
		return nil
	}
	return ms[0]
}

// joined is a match's groups from the first, joined by spaces; "missing" when the match is nil.
func joined(m []string) string {
	if m == nil {
		return "missing"
	}
	return strings.Join(m[1:], " ")
}

// labelled is a match's groups from the first in format, as the line prints them; "missing" when the match is nil.
func labelled(m []string, format string) string {
	if m == nil {
		return "missing"
	}
	args := make([]any, len(m)-1)
	for i, g := range m[1:] {
		args[i] = g
	}
	return fmt.Sprintf(format, args...)
}

// The payload cell's lines, as the check read them.
var (
	phaseLine   = regexp.MustCompile(`^\S+ L=\S+\s+n=(\d+)\s+(\S+)\s+(\d+)/(\d+)\s+virtual\s+\S+ .*?rate@\S+ (\d+)/(\d+)\s`)
	latencyLine = regexp.MustCompile(`^latency model (.*)$`)
	wireLine    = regexp.MustCompile(`^wire: msgs=(\d+) need=(\d+) unit=(\d+) total=(\d+)`)
	bindingLine = regexp.MustCompile(`^seacast-go's binding: (.*)$`)
	payloadWire = regexp.MustCompile(`^payload wire on seacast-go's path: chunks=(\d+) need=(\d+) data total=(\d+) ` +
		`.*?frames total=(\d+)`)
)

// payloadCounted are the payload cell's lines the check wanted once each, by name: their counts are items.
var payloadCounted = []struct {
	name string
	rx   *regexp.Regexp
}{
	{"announce", regexp.MustCompile(`^announce rate: \d+ \(peer, heartbeat\) pairs, \d+ control RPCs \(\d+ carrying IHAVE\)`)},
	{"announce none", regexp.MustCompile(`^announce rate: no \(peer, heartbeat\) pairs observed$`)},
	{"publisher control", regexp.MustCompile(`^publisher control: IHAVE sent \d+, IWANT recv \d+ carrying \d+ ids, ` +
		`IDONTWANT recv \d+`)},
	{"upload publisher", regexp.MustCompile(`^upload \[publisher \d+\] `)},
	{"upload honest", regexp.MustCompile(`^upload \[honest \d+\] `)},
	{"link rx", regexp.MustCompile(`^link rx/node \d+B`)},
	{"horizon bytes", regexp.MustCompile(`^bytes@\d+ms \[honest \d+\]: completed \d+/\d+ rx/node \d+B ctrl rx/node \d+B ` +
		`dups \d+ post-completion rx/node \d+B`)},
	{"horizon requests", regexp.MustCompile(`^requests@\d+ms \[honest \d+\]: ids asked \d+ answered \d+ overtaken \d+`)},
	{"horizon dups", horizonDups},
	{"cancel", horizonCancel},
}

// The horizon's dups and cancel lines print only when a node has completed by the horizon. On the whole arm that
// varies from run to run, so they are wanted at most once there, and each line that starts as one must match it.
var (
	horizonDups   = regexp.MustCompile(`^dups@\d+ms \[honest \d+\]: events \d+ \(counter \d+\) copies/frame \S+ over K=\d+; `)
	horizonCancel = regexp.MustCompile(`^cancel@\d+ms \[honest \d+\]: dups \d+ joined \S+: failed \S+ blind \S+ ` +
		`signal \S+ pull \S+; `)
	horizonStart = map[string]*regexp.Regexp{
		"horizon dups": regexp.MustCompile(`^dups@\d+ms \[`),
		"cancel":       regexp.MustCompile(`^cancel@\d+ms \[`),
	}
)

func payloadItems(r *knownRead, p profile, ls []string) {
	n := len(ls)
	if m := r.one("latency model", latencyLine, ls, 0, n); m != nil {
		r.add("latency model", m[1])
	}
	r.add("wire", labelled(r.one("wire", wireLine, ls, 0, n), "msgs=%s need=%s unit=%s total=%s"))
	if p != payloadWhole {
		if m := r.one("seacast-go's binding", bindingLine, ls, 0, n); m != nil {
			r.add("binding", m[1])
		}
		r.add("payload wire", labelled(r.one("payload wire", payloadWire, ls, 0, n),
			"chunks=%s need=%s data total=%s frames total=%s"))
	}
	if m := r.one("phase", phaseLine, ls, 0, n); m != nil {
		v := fmt.Sprintf("n=%s %s %s/%s", m[1], m[2], m[3], m[4])
		if p != payloadWhole {
			// On seacast-go the count by the deadline is an outcome too; on the whole arm it depends on the
			// router's timing.
			v += fmt.Sprintf(" by the deadline %s/%s", m[5], m[6])
		}
		r.add("completion", v)
	} else {
		r.add("completion", "missing")
	}
	for _, c := range payloadCounted {
		got := len(r.matches(c.rx, ls, 0, n))
		start, varies := horizonStart[c.name]
		if !varies || p != payloadWhole {
			r.add("lines: "+c.name, fmt.Sprint(got))
			continue
		}
		if started := len(r.matches(start, ls, 0, n)); started != got || got > 1 {
			r.problem("%d %s lines start as one, %d match it; wants at most one, matching", started, c.name, got)
		}
	}
}

// The small-messages cell's lines, as the check read them.
var (
	slotHeader = regexp.MustCompile(`^=== slot (\d+)/(\d+): `)
	votesLine  = regexp.MustCompile(`^all nodes \(\d+\): (\d+) pairs; from release .*?; by the cutoff \([^)]*\) (\d+)/(\d+)`)
	kindLine   = regexp.MustCompile(`^kind (\w+), all members: (\d+) messages from (\d+) publishers \(by tier: ([^)]*)\), ` +
		`whose publisher is a member of its topic (\d+); (\d+) pairs; from release .*?; by the cutoff \([^)]*\) (\d+)/(\d+)`)
	aggVotesLine = regexp.MustCompile(`^kind aggregates, votes, all members: \d+ votes in the sent aggregates, \d+ ` +
		`\(node, vote\) pairs; .*?by the cutoff (\d+)/(\d+)`)
	// An earlier build's line has no "admitted to no peer" field: its release failed on such a publish (noPeer).
	sgCounts = regexp.MustCompile(`^seacast-go on Waggle, slot (\d+) \(counts since setup\): .*?violations (\d+); ` +
		`publishes \d+, admitted \d+, (?:admitted to no peer (\d+) \[[\d ]*\], )?refused \d+; .*?` +
		`delivered on the kinds' gossipsub topics (\d+);`)
	sgRefused = regexp.MustCompile(`^seacast-go refusals, slot (\d+) \(counts since setup\): .*?every node: [^;]*` +
		`OfferUnadmitted (\d+);`)
	sgCustody = regexp.MustCompile(`^seacast-go vote custody, slot (\d+) \(type 18, the votes, \d+ families, ZeroCustody ` +
		`on; JOINs as peers keep them, since setup\): (.*?); families with duty (\d+) in all \(the member table's (\d+) ` +
		`memberships\), \S+ a node, equal to the node's custody at (\d+) of (\d+) nodes`)
	sgKinds = regexp.MustCompile(`^seacast-go on Waggle \(SMSG_SG_KINDS\):.*?votes as type (\d+) on Waggle topic "([^"]+)", ` +
		`(\d+)\+(\d+) \((\d+) groups`)
	partEnd = regexp.MustCompile(`^partitions \(SMSG_PARTS\): \d+, window \S+: \d+ windows, \d+ packets crossed, (\d+) ` +
		`dropped \(for a partition that had left\), (\d+) due within a window, (\d+) delivered late`)
	// The release's error on a publish admitted to no peer: an earlier build's on any, this build's at a node with no
	// link.
	noPeer    = regexp.MustCompile(`message \d+: SMSG_SG_KINDS: message \d+'s publish admitted to no peer`)
	linkTiers = regexp.MustCompile(`^link tiers \(down/up\):.*$`)
	latency   = regexp.MustCompile(`^latency model .*$`)
	partSetup = regexp.MustCompile(`^partitions \(SMSG_PARTS\): \d+, node i.*$`)
	gsCounted = []struct {
		name string
		rx   *regexp.Regexp
	}{
		{"announce", regexp.MustCompile(`^announce rate: \d+ \(peer, heartbeat\) pairs, \d+ control RPCs \(\d+ carrying IHAVE\)`)},
		{"upload", regexp.MustCompile(`^upload \[\w+ \d+\] median KB: all `)},
		{"written", regexp.MustCompile(`^written \[\w+\] per node p50/p99 of its own totals: `)},
		{"wire tier", regexp.MustCompile(`^wire \[\w+ \d+\] per node .*?tier sums: `)},
		{"seacast-go", regexp.MustCompile(`^seacast-go`)},
	}
)

// smallKinds are the background kinds; basisKinds those whose messages, publishers and pairs a seed fixes (the
// staggered aggregators publish by what they hold).
var (
	smallKinds = []string{"block", "payload", "columns", "aggregates", "ptc"}
	basisKinds = []string{"block", "payload", "columns", "ptc"}
)

func smallItems(r *knownRead, p profile, ls []string) {
	n := len(ls)
	for _, b := range []struct {
		name string
		rx   *regexp.Regexp
	}{{"link tiers", linkTiers}, {"latency model", latency}, {"partitions setup", partSetup}} {
		if m := r.one(b.name, b.rx, ls, 0, n); m != nil {
			r.add(b.name, m[0])
		}
	}
	for _, k := range smallKinds {
		rx := regexp.MustCompile(`^background kind ` + k + `: .*$`)
		if m := r.one("background kind "+k, rx, ls, 0, n); m != nil {
			r.add("background kind "+k, m[0])
		}
	}
	// The slots: each runs from its header to the next.
	var starts []int
	for i, x := range ls {
		if slotHeader.MatchString(x) {
			starts = append(starts, i)
			r.used[i] = true
		}
	}
	if len(starts) == 0 {
		r.problem("no slot header")
	}
	for s, from := range starts {
		to := n
		if s+1 < len(starts) {
			to = starts[s+1]
		}
		h := slotHeader.FindStringSubmatch(ls[from])
		if h[1] != fmt.Sprint(s+1) {
			r.problem("slot header %d names slot %s", s+1, h[1])
		}
		slot := "slot " + h[1]
		head, _, _ := strings.Cut(ls[from], "; release to hand-off")
		r.add(slot+" header", slotHeader.ReplaceAllString(head, "=== slot $1: "))
		v := r.one(slot+" votes' all-nodes", votesLine, ls, from, to)
		if v != nil {
			r.add(slot+" votes' pairs", v[1])
		}
		kinds := map[string][]string{}
		for _, k := range smallKinds {
			rx := regexp.MustCompile(`^kind ` + k + `, all members: `)
			if r.one(slot+" kind "+k+" all-members", rx, ls, from, to) == nil {
				continue
			}
			for _, m := range r.matches(kindLine, ls, from, to) {
				if m[1] == k {
					kinds[k] = m
				}
			}
			if kinds[k] == nil {
				r.problem("%s kind %s: its all-members line does not read as one", slot, k)
			}
		}
		for _, k := range basisKinds {
			if m := kinds[k]; m != nil {
				r.add(slot+" kind "+k, labelled(m[1:7], "%s messages from %s publishers (by tier: %s), whose publisher "+
					"is a member of its topic %s; %s pairs"))
			} else {
				r.add(slot+" kind "+k, "missing")
			}
		}
		a := r.one(slot+" aggregates' votes", aggVotesLine, ls, from, to)
		if p == smallSeacast {
			seacastOutcomes(r, slot, h[1], ls, from, to, v, kinds, a)
		} else {
			gossipOutcomes(r, slot, v, kinds, a)
		}
	}
	if p == smallSeacast {
		if m := r.one("seacast-go kinds", sgKinds, ls, 0, n); m != nil {
			r.add("the kinds line's votes", fmt.Sprintf("type %s on %s, %s+%s, %s groups", m[1], m[2], m[3], m[4], m[5]))
		}
		var c []string
		if len(starts) > 0 {
			last := slotHeader.FindStringSubmatch(ls[starts[len(starts)-1]])[1]
			var f []string
			c, f = r.slotLine("counts", sgCounts, last, ls), r.slotLine("refusals", sgRefused, last, ls)
			if c != nil && f != nil {
				r.add("at the last slot, since setup", fmt.Sprintf("violations %s, delivered on the kinds' gossipsub "+
					"topics %s, OfferUnadmitted %s", c[2], c[4], f[2]))
			}
		}
		// Either build's: the release's errors, or this build's count at the last slot, since setup.
		some := "none"
		if len(r.matches(noPeer, ls, 0, n)) > 0 || (c != nil && c[3] != "" && c[3] != "0") {
			some = "some"
		}
		r.add("publishes admitted to no peer", some)
	} else {
		for _, c := range gsCounted {
			r.add("lines: "+c.name, fmt.Sprint(len(r.matches(c.rx, ls, 0, n))))
		}
	}
	r.add("the partitions' end: dropped, due within a window, delivered late", joined(r.one("partitions' end",
		partEnd, ls, 0, n)))
}

// slotLine returns the one line of rx for slot s, wherever it is printed.
func (r *knownRead) slotLine(what string, rx *regexp.Regexp, s string, ls []string) []string {
	var hit []string
	k := 0
	for i, x := range ls {
		if m := rx.FindStringSubmatch(x); m != nil && m[1] == s {
			hit, r.used[i] = m, true
			k++
		}
	}
	if k != 1 {
		r.problem("wants one seacast-go %s line for slot %s, finds %d", what, s, k)
		return nil
	}
	return hit
}

// pairs is a delivered/wanted count, or "missing".
func pairs(m []string, d, w int) string {
	if m == nil {
		return "missing"
	}
	return m[d] + "/" + m[w]
}

// seacastOutcomes: each kind's, the votes' and the aggregates' votes' delivery by the cutoff, and the vote custody;
// the aggregates' own delivery is left out (the package comment).
func seacastOutcomes(r *knownRead, slot, s string, ls []string, from, to int, v []string, kinds map[string][]string,
	a []string) {
	r.add(slot+" votes by the cutoff", pairs(v, 2, 3))
	for _, k := range basisKinds {
		r.add(slot+" kind "+k+" by the cutoff", pairs(kinds[k], 7, 8))
	}
	r.add(slot+" the aggregates' votes by the cutoff", pairs(a, 1, 2))
	if c := r.slotLine("vote custody", sgCustody, s, ls); c != nil {
		r.add(slot+" vote custody", fmt.Sprintf("%s; duty %s of %s memberships; equal at %s of %s nodes", c[2], c[3],
			c[4], c[5], c[6]))
	}
}

// gossipOutcomes: whether each reached every member by the cutoff, with the counts that do not vary; the payload's
// is left out (the package comment).
func gossipOutcomes(r *knownRead, slot string, v []string, kinds map[string][]string, a []string) {
	all := func(m []string, d, w int) string {
		if m == nil {
			return "missing"
		}
		return fmt.Sprint(m[d] == m[w])
	}
	r.add(slot+" votes by the cutoff", all(v, 2, 3)+" "+pairs(v, 2, 3))
	for _, k := range []string{"block", "columns"} {
		r.add(slot+" kind "+k+" by the cutoff", all(kinds[k], 7, 8)+" "+pairs(kinds[k], 7, 8))
	}
	r.add(slot+" kind aggregates by the cutoff", all(kinds["aggregates"], 7, 8))
	if m := kinds["ptc"]; m != nil {
		r.add(slot+" kind ptc by the cutoff", all(m, 7, 8)+" of "+m[8])
	} else {
		r.add(slot+" kind ptc by the cutoff", "missing")
	}
	if a != nil {
		r.add(slot+" the aggregates' votes by the cutoff", all(a, 1, 2)+" of "+a[2])
	} else {
		r.add(slot+" the aggregates' votes by the cutoff", "missing")
	}
}
