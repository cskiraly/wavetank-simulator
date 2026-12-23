package main

import (
	"fmt"
	"strings"
	"testing"
)

// shareLogText is a small cell's log of two slots with every reading of the post's table, each line behind prefix
// (Wavetank's "smallmsg.go:N:" or the research harness's "smallmsg_test.go:N:").
func shareLogText(prefix string) string {
	lines := []string{"link tiers (down/up): pools 2 (nodes 0-1) 10000/10000 Mbps, mid 2 (nodes 2-3) 100/50 Mbps, " +
		"home 2 (nodes 4-5) 50/25 Mbps"}
	type r struct {
		label, cut  string
		got, of     int64
		p99, extras string
	}
	slots := [][]r{{
		{"tier mid (2)", "5s", 977, 1000, "30ms", ""},
		{"tier home (2)", "5s", 0, 0, "censored", ""},
		{"kind block, tier home", "3s", 100, 100, "1225ms", ""},
		{"kind payload, tier mid", "6s", 99, 100, "2393ms", ""},
		{"kind payload, tier home", "6s", 62, 100, "censored", ""},
		{"kind columns, tier home", "6s", 800, 800, "754ms", ""},
		{"kind aggregates, tier home", "12s", 2059, 6400, "censored", ""},
		{"kind aggregates, votes, tier home", "", 3124799, 3124800, "3337ms", ""},
		{"kind ptc, tier home", "12s", 20766, 51138, "censored", ""},
	}, {
		{"tier mid (2)", "5s", 1, 1000, "censored", ""},
		{"tier home (2)", "5s", 0, 0, "censored", ""},
		{"kind block, tier home", "3s", 48, 100, "8027ms", ""},
		{"kind payload, tier mid", "6s", 100, 100, "2534ms", ""},
		{"kind payload, tier home", "6s", 0, 100, "censored", ""},
		{"kind columns, tier home", "6s", 799, 800, "8655ms", ""},
		{"kind aggregates, tier home", "12s", 0, 6400, "censored", ""},
		{"kind aggregates, votes, tier home", "", 3124800, 3124800, "4091ms", ""},
		{"kind ptc, tier home", "12s", 1, 51138, "censored", ""},
	}}
	for s, rs := range slots {
		lines = append(lines, fmt.Sprintf("=== slot %d/2: 3906 messages", s+1),
			fmt.Sprintf("        kind aggregates, aggregators: %d sent of 64 (16 committees x 4 positions)", 16+4*s))
		for _, x := range rs {
			cut := ""
			if x.cut != "" {
				cut = "(" + x.cut + " after the slot's start) "
			}
			lines = append(lines, fmt.Sprintf("        %s: %d pairs; from release p50 1ms p90 2ms p99 %s max 9ms; "+
				"by the cutoff %s%d/%d (%.4f); undelivered at the slot's end 0", x.label, x.of, x.p99, cut, x.got,
				x.of, float64(x.got)/float64(max(x.of, 1))))
		}
	}
	var b strings.Builder
	b.WriteString("=== RUN   TestCell\n")
	for i, l := range lines {
		fmt.Fprintf(&b, "    %s:%d: %s\n", prefix, 100+i, l)
	}
	b.WriteString("--- PASS: TestCell (1.00s)\n")
	return b.String()
}

// TestSharesPct: a share rounds half up to one decimal, and prints whole only when its counts give a whole percent.
func TestSharesPct(t *testing.T) {
	for _, c := range []struct {
		got, of int64
		want    string
	}{
		{0, 5, "0"}, {5, 5, "100"}, {1, 100, "1"}, {98, 100, "98"}, {774, 1000, "77.4"}, {1, 8, "12.5"},
		{1, 16, "6.3"}, {3124799, 3124800, "100.0"}, {1, 51138, "0.0"}, {20766, 51138, "40.6"},
	} {
		if got := pct(c.got, c.of); got != c.want {
			t.Errorf("pct(%d, %d) = %s, want %s", c.got, c.of, got, c.want)
		}
	}
}

// TestSharesTable: the table reads both logs' prefixes alike, takes the least over logs and slots, names tiers by
// their links and rows by their cutoffs, and gives the aggregates sent.
func TestSharesTable(t *testing.T) {
	a := write(t, "a.log", shareLogText("smallmsg.go"))
	b := write(t, "b.log", shareLogText("smallmsg_test.go"))
	code, out, errOut := call(t, "", "shares", "-table", "-arm", "A", a, a, "-arm", "B", b)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errOut)
	}
	want := `| kind (cutoff) | tier | A | B |
|---|---|---|---|
| block (3 s) | 50/25 | 48 % | 48 % |
| payload (6 s) | 100/50 | 99 % | 99 % |
| payload (6 s) | 50/25 | 0 % | 0 % |
| data columns (6 s) | 50/25 | 99.9 % | 99.9 % |
| votes (5 s) | 100/50 | 0.1 % | 0.1 % |
| votes in the aggregates (12 s) | 50/25 | 100.0 % | 100.0 % |
| payload-timeliness votes (12 s) | 50/25 | 0.0 % | 0.0 % |

A: aggregates sent, slot by slot, each log: 16 / 20; 16 / 20
B: aggregates sent, slot by slot, each log: 16 / 20
`
	if out != want {
		t.Errorf("got\n%s\nwant\n%s", out, want)
	}
}

// TestSharesBySlot: each reading slot by slot, a range over two logs, "not sent" for no pairs, -tiers and -p99.
func TestSharesBySlot(t *testing.T) {
	a := write(t, "a.log", shareLogText("smallmsg.go"))
	b := write(t, "b.log", shareLogText("smallmsg_test.go"))
	code, out, errOut := call(t, "", "shares", "-tiers", "home", a, b)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errOut)
	}
	for _, want := range []string{
		fmt.Sprintf("%-38s %s\n", "kind payload, tier home", "s1 0.6200/0.6200 [62.0-62.0 %] | s2 0.0000/0.0000 [0.0-0.0 %]"),
		fmt.Sprintf("%-38s %s\n", "tier home (votes)", "s1 not sent/not sent | s2 not sent/not sent"),
		fmt.Sprintf("%-38s %s\n", "aggregates sent", "s1 16/16 | s2 20/20"),
	} {
		if !strings.Contains(out, want) {
			t.Errorf("no line %q in\n%s", want, out)
		}
	}
	if strings.Contains(out, "tier mid") {
		t.Errorf("-tiers home printed a mid reading:\n%s", out)
	}
	_, out, _ = call(t, "", "shares", "-p99", a)
	if want := fmt.Sprintf("%-38s %s\n", "kind block, tier home", "s1 1225ms | s2 8027ms"); !strings.Contains(out, want) {
		t.Errorf("no line %q in\n%s", want, out)
	}
}

// TestSharesErrors: wrong arguments and logs without what the table needs exit 2.
func TestSharesErrors(t *testing.T) {
	a := write(t, "a.log", shareLogText("smallmsg.go"))
	noslot := write(t, "noslot.log", "    smallmsg.go:1: setup\n")
	nocols := write(t, "nocols.log", strings.ReplaceAll(shareLogText("smallmsg.go"), "kind columns", "kind other"))
	for _, args := range [][]string{
		{"shares"},
		{"shares", "-table", "-p99", a},
		{"shares", "-arm", "A", a},
		{"shares", "-table", "-arm", "A"},
		{"shares", "-x", a},
		{"shares", a + ".missing"},
		{"shares", noslot},
		{"shares", "-table", nocols},
	} {
		if code, _, _ := call(t, "", args...); code != 2 {
			t.Errorf("%v: exit %d, want 2", args[1:], code)
		}
	}
}
