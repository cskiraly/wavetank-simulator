package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// TestCompareLines: compare strips the test log's prefixes, masks the real time and every number on a line of the
// real heap, and reads an absolute path as its last element, but leaves other slashes alone.
func TestCompareLines(t *testing.T) {
	in := strings.Join([]string{
		"=== RUN   TestCell",
		"    driver.go:243: latency model geo: one-way mean 48ms",
		"heap peak profile: live 28 MiB",
		"    smallmsg.go:425: small messages: wall 1m20.266s",
		"    das.go:12:         memory: live heap max 1285 MiB, stacks max 227 MiB",
		"    heapprof.go:72: heap profile /home/x/run-1/heap.m1.heap: live 2198 MiB",
		"    q6.go:107:       xcheck dump: the network and 2 meshes -> /home/x/run-1/xcdump.json",
		"    sg.go:9: the first chunk read p10/p50/p90 26ms/65ms/151ms after the publish",
		"--- PASS: TestCell (54.49s)",
		"ok  	example.com/cells	54.500s",
		"PASS",
		"",
	}, "\n")
	want := []string{
		"=== RUN   TestCell",
		"latency model geo: one-way mean 48ms",
		"small messages: wall W",
		"        memory: live heap max N MiB, stacks max N MiB",
		"heap profile …/heap.mN.heap: live N MiB",
		"      xcheck dump: the network and 2 meshes -> …/xcdump.json",
		"the first chunk read p10/p50/p90 26ms/65ms/151ms after the publish",
		"--- PASS: TestCell (T)",
		"ok  	example.com/cells T",
		"PASS",
	}
	got := logLines(in)
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// logs writes each text as a log in the test's temporary folder and returns their paths.
func logs(t *testing.T, texts ...string) []string {
	t.Helper()
	var out []string
	for i, x := range texts {
		out = append(out, write(t, []string{"new.log", "ref1.log", "ref2.log"}[i], x))
	}
	return out
}

// TestCompareRules: each rule both ways, on short logs.
func TestCompareRules(t *testing.T) {
	const (
		a = "x.go:1: setup 3 nodes\n"
		b = "x.go:2: run 1: 99/99 at 412ms\n"
		c = "x.go:3: retry: 99/99 at 388ms\n"
		d = "x.go:4: done\n"
	)
	for _, k := range []struct {
		name        string
		new, r1, r2 string // r2 "" for one reference
		status      int
		say         string // a line the output must hold
	}{
		{"exact, the same", a + b + d, a + b + d, "", 0, "0 differ"},
		{"exact, a number changed", a + strings.Replace(b, "412", "413", 1) + d, a + b + d, "", 1, "not in the reference:\n    run 1: 99/99 at 413ms"},
		{"exact, a line added", a + b + c + d, a + b + d, "", 1, "new run's line 3, not in the reference"},
		{"exact, the prefixes differ only", "y.go:9: setup 3 nodes\n", a, "", 0, "0 differ"},
		{"position, all as the references", a + b + d, a + b + d, a + strings.Replace(b, "412", "400", 1) + d, 0, "byte for byte at 2, in shape at 1"},
		{"position, a line both print byte for byte changed", strings.Replace(a, "3", "4", 1) + b + d, a + b + d, a + b + d, 3, "line 1 differs where the references agree"},
		{"position, a varying line keeps its shape", a + strings.Replace(b, "412", "999", 1) + d, a + b + d, a + strings.Replace(b, "412", "400", 1) + d, 0, "compare: PASS"},
		{"position, a varying line changes its shape", a + strings.Replace(b, "at 412ms", "at censored", 1) + d, a + b + d, a + strings.Replace(b, "412", "400", 1) + d, 1, "line 2 must keep its shape"},
		{"position, lines the references print in two shapes", a + "x.go:2: anything\n" + d, a + b + d, a + "x.go:2: run 1: none\n" + d, 0, "neither at 1"},
		// The order counts each line of a kind both references print, so one more such line is another order.
		{"kind, a line added of a kind both print", a + b + strings.Replace(b, "412", "401", 1) + d, a + b + d, a + b + c + d, 1, "order DIFFERENT"},
		{"kind, a line added of a kind one prints", a + b + c + d, a + b + d, a + b + strings.Replace(c, "388", "390", 1) + d, 0, "0 new"},
		{"kind, a missing kind", a + d, a + b + d, a + b + c + d, 1, "missing kind: run N: N/N at Nms"},
		{"kind, a new kind", a + b + "x.go:9: something else\n" + d, a + b + d, a + b + c + d, 1, "new kind: something else"},
		{"kind, another order", a + d + b, a + b + d, a + b + c + d, 1, "order DIFFERENT"},
		{"kind, the references in two orders", a + d + b, a + b + d, a + d + b + c, 0, "order not judged"},
		{"kind, a shared line lost but its kind kept", strings.Replace(a, "3", "4", 1) + b + d, a + b + d, a + b + c + d, 3, "line in both references, not in the new run:\n    setup 3 nodes"},
	} {
		t.Run(k.name, func(t *testing.T) {
			args := []string{"compare"}
			if k.r2 == "" {
				args = append(args, logs(t, k.new, k.r1)...)
			} else {
				args = append(args, logs(t, k.new, k.r1, k.r2)...)
			}
			code, out, errOut := call(t, "", args...)
			if code != k.status || !strings.Contains(out, k.say) {
				t.Errorf("status %d, want %d; output holds %q: %v\n%s%s", code, k.status, k.say,
					strings.Contains(out, k.say), out, errOut)
			}
		})
	}
}

// TestCompareUsage: compare takes two or three logs, and fails on a log it cannot read.
func TestCompareUsage(t *testing.T) {
	p := write(t, "a.log", "PASS\n")
	for _, args := range [][]string{{"compare"}, {"compare", p}, {"compare", p, p, p, p}, {"compare", p, p, "--", "x"}} {
		if code, _, errOut := call(t, "", args...); code != 2 || !strings.Contains(errOut, "usage: wavetank compare") {
			t.Errorf("%q: status %d, %q", args, code, errOut)
		}
	}
	if code, _, errOut := call(t, "", "compare", p, filepath.Join(t.TempDir(), "none.log")); code != 2 ||
		!strings.Contains(errOut, "none.log") {
		t.Errorf("a missing log: status %d, %q", code, errOut)
	}
	if code, _, errOut := call(t, "", "compare", "-h"); code != 0 || !strings.Contains(errOut, "give two references") {
		t.Errorf("-h: status %d, %q", code, errOut)
	}
}

// TestCompareKnown: compare's verdicts on the logs in testdata/compare, each the log of one of the two examples run
// through TestCell (example-*) or through the cell's own test (entry-*): new.log from one build, ref1.log and
// ref2.log from two runs of an earlier build, at one seed. Between the two builds no printed line changed. The
// verdicts, and the lines that make them, were written down before compare first ran on these logs.
func TestCompareKnown(t *testing.T) {
	dir := filepath.Join("testdata", "compare")
	f := func(cell, run string) string { return filepath.Join(dir, cell, run+".log") }
	for _, k := range []struct {
		name   string
		args   []string
		status int
		says   []string
	}{
		// Nothing changed and nothing varied where the references agree.
		{"example-payload", []string{f("example-payload", "new"), f("example-payload", "ref1"), f("example-payload", "ref2")}, 0,
			[]string{"by position, 26 lines"}},
		// The references agree by chance on a horizon count that varies from run to run.
		{"entry-payload", []string{f("entry-payload", "new"), f("entry-payload", "ref1"), f("entry-payload", "ref2")}, 3,
			[]string{"line 17 differs where the references agree", "cancel@3000ms [honest 99]: dups 2"}},
		// The tier-mid lines print a censored percentile in some runs and a value in others.
		{"example-small", []string{f("example-small", "new"), f("example-small", "ref1"), f("example-small", "ref2")}, 1,
			[]string{"line 117 must keep its shape", "kind ptc, tier mid:"}},
		{"entry-small", []string{f("entry-small", "new"), f("entry-small", "ref1"), f("entry-small", "ref2")}, 1,
			[]string{"line 108 must keep its shape", "line 109 must keep its shape", "slots start at 15s"}},
		{"a run against itself", []string{f("example-small", "new"), f("example-small", "new")}, 0, []string{"0 differ"}},
		{"a run as both references", []string{f("example-small", "new"), f("example-small", "new"), f("example-small", "new")}, 0,
			[]string{"by position, 154 lines"}},
		// With one reference, what varies reads as change.
		{"one reference", []string{f("example-small", "new"), f("example-small", "ref1")}, 1,
			[]string{"exact, one reference"}},
	} {
		t.Run(k.name, func(t *testing.T) {
			code, out, errOut := call(t, "", append([]string{"compare"}, k.args...)...)
			if code != k.status {
				t.Errorf("status %d, want %d\n%s%s", code, k.status, out, errOut)
			}
			for _, s := range k.says {
				if !strings.Contains(out, s) {
					t.Errorf("the output has no %q\n%s", s, out)
				}
			}
		})
	}
	// Mutants of example-payload's new run against its references.
	b, err := os.ReadFile(f("example-payload", "new"))
	if err != nil {
		t.Fatal(err)
	}
	ls := strings.Split(string(b), "\n")
	i := -1
	for k, l := range ls {
		if strings.Contains(l, "latency model geo: one-way mean 48ms") {
			i = k
		}
	}
	if i < 0 {
		t.Fatal("no latency model line")
	}
	join := func(x []string) string { return strings.Join(x, "\n") }
	number := append([]string{}, ls...)
	number[i] = strings.Replace(number[i], "mean 48ms", "mean 49ms", 1)
	for _, m := range []struct {
		name   string
		text   string
		status int
		say    string
	}{
		// Its kind is the log's only one, so it is missing as a kind (FAIL) and as a line (STOP).
		{"a shared line deleted", join(append(append([]string{}, ls[:i]...), ls[i+1:]...)), 1, "missing kind: latency model"},
		{"a number changed in a shared line", join(number), 3, "line 2 differs where the references agree"},
		{"a line of a new kind added", join(append(append(append([]string{}, ls[:i+1]...), "    driver.go:1: a line no run prints"), ls[i+1:]...)), 1,
			"new kind: a line no run prints"},
	} {
		t.Run(m.name, func(t *testing.T) {
			code, out, _ := call(t, "", "compare", write(t, "new.log", m.text), f("example-payload", "ref1"), f("example-payload", "ref2"))
			if code != m.status || !strings.Contains(out, m.say) {
				t.Errorf("status %d, want %d; output holds %q: %v\n%s", code, m.status, m.say, strings.Contains(out, m.say), out)
			}
		})
	}
}

// TestCompareTestdata: the logs in testdata/compare name no home or temporary folder and no mail address.
func TestCompareTestdata(t *testing.T) {
	files, err := filepath.Glob(filepath.Join("testdata", "compare", "*", "*.log"))
	if err != nil || len(files) != 12 {
		t.Fatalf("%d logs, %v", len(files), err)
	}
	bad := regexp.MustCompile(`/home/|/tmp/|[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+\.[A-Za-z]`)
	for _, p := range files {
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		if m := bad.Find(b); m != nil {
			t.Errorf("%s: %q", p, m)
		}
	}
}
