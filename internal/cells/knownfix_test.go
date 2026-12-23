// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cells_test

// The known answers' reading, on fixtures: the lines the items read from one check run of each of four cells
// (testdata/known/logs), as the run printed them.

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func readFixture(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(knownDir, "logs", name+".log"))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// TestKnownItemsFixtures: each fixture reads as its cell's known answer, with no problem.
func TestKnownItemsFixtures(t *testing.T) {
	for _, name := range []string{"m1", "m2gs", "m3sg", "m4gsb"} {
		t.Run(name, func(t *testing.T) {
			r := knownItems(knownCells[name].profile, knownLines(readFixture(t, name)))
			for _, p := range r.problems {
				t.Errorf("problem: %s", p)
			}
			want, err := readKnown(filepath.Join(knownDir, name+".txt"))
			if err != nil {
				t.Fatal(err)
			}
			for _, d := range diffKnown(want, r.items) {
				t.Error(d)
			}
		})
	}
}

// TestKnownItemsCatch: a changed answer, a missing line, a failed outcome and a line out of shape each fail, naming
// what; the things that vary between runs of one binary (knownitems_test.go) do not.
func TestKnownItemsCatch(t *testing.T) {
	type edit struct{ old, new string }
	cases := []struct {
		what  string
		cell  string
		log   []edit // edits to the fixture, each of a text that occurs once
		known []edit // edits to the known answer
		fails string // a problem or a differing item names this; "" when the reading must pass
	}{
		{what: "an item of the known answer changed", cell: "m4gsb",
			known: []edit{{"frames total=1540045", "frames total=1540046"}}, fails: "payload wire"},
		{what: "the partitions' end line missing", cell: "m3sg",
			log:   []edit{{"partitions (SMSG_PARTS): 8, window", "partitions (SMSG_PARTS) gone: 8, window"}},
			fails: "partitions' end"},
		{what: "the block short of a member by the cutoff", cell: "m2gs",
			log:   []edit{{"by the cutoff (3s after the slot's start) 99/99 (1.0000)", "by the cutoff (3s after the slot's start) 98/99 (0.9899)"}},
			fails: "slot 1 kind block by the cutoff"},
		{what: "a publish admitted to no peer", cell: "m3sg",
			log:   []edit{{"PASS", "message 7: SMSG_SG_KINDS: message 7's publish admitted to no peer\nPASS"}},
			fails: "publishes admitted to no peer"},
		{what: "a publish admitted to no peer, at a node with no link", cell: "m3sg",
			log:   []edit{{"PASS", "message 7: SMSG_SG_KINDS: message 7's publish admitted to no peer: node 3 has no link\nPASS"}},
			fails: "publishes admitted to no peer"},
		{what: "a publish admitted to no peer, counted", cell: "m3sg",
			log:   []edit{{"publishes 690, admitted 690, refused 0", "publishes 690, admitted 689, admitted to no peer 1 [7], refused 0"}},
			fails: "publishes admitted to no peer"},
		{what: "the count of publishes admitted to no peer, at none", cell: "m3sg",
			log: []edit{{"publishes 690, admitted 690, refused 0", "publishes 690, admitted 690, admitted to no peer 0 [], refused 0"}}},
		{what: "the whole arm's horizon dups line out of shape", cell: "m1",
			log: []edit{{"]: events ", "]: evts "}}, fails: "horizon dups"},
		{what: "the payload short of a member by the cutoff, which varies", cell: "m2gs",
			log: []edit{{"by the cutoff (6s after the slot's start) 99/99 (1.0000); undelivered at the slot's end 0; messages at every member by the cutoff 1/1",
				"by the cutoff (6s after the slot's start) 98/99 (0.9899); undelivered at the slot's end 0; messages at every member by the cutoff 0/1"}}},
		{what: "the whole arm's horizon dups and cancel lines absent, which varies", cell: "m1",
			log: []edit{{"dups@", "gone dups@"}, {"cancel@", "gone cancel@"}}},
	}
	apply := func(t *testing.T, s string, es []edit) string {
		t.Helper()
		for _, e := range es {
			if n := strings.Count(s, e.old); n != 1 {
				t.Fatalf("%q occurs %d times; an edit wants it once", e.old, n)
			}
			s = strings.Replace(s, e.old, e.new, 1)
		}
		return s
	}
	for _, c := range cases {
		t.Run(c.what, func(t *testing.T) {
			r := knownItems(knownCells[c.cell].profile, knownLines(apply(t, readFixture(t, c.cell), c.log)))
			b, err := os.ReadFile(filepath.Join(knownDir, c.cell+".txt"))
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), c.cell+".txt")
			if err := os.WriteFile(path, []byte(apply(t, string(b), c.known)), 0o644); err != nil {
				t.Fatal(err)
			}
			want, err := readKnown(path)
			if err != nil {
				t.Fatal(err)
			}
			got := append(r.problems, diffKnown(want, r.items)...)
			if c.fails == "" {
				for _, g := range got {
					t.Errorf("fails on %s; it varies between runs and must pass", g)
				}
				return
			}
			found := false
			for _, g := range got {
				found = found || strings.Contains(g, c.fails)
			}
			if !found {
				t.Errorf("passes, or fails on other things (%q); want a failure naming %q", got, c.fails)
			}
		})
	}
}
