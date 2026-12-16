package main

import (
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strings"
)

// compareUsage is compare's synopsis and what its verdicts mean.
const compareUsage = `NEW REF [REF2]

Compares the printed lines of a run (NEW: what wavetank run, or the cell binary run with -test.v, printed on its
standard output) with one reference run's or two. Each line first loses the "file.go:N: " prefix of the test's log;
go test's timings, the wall time and the real heap's figures are masked, and every absolute path reads as its last
element.

With one reference the comparison is exact: every line that differs is listed, and the verdict is FAIL if there is
one. Two runs of one build at one seed differ in a few lines, so with one reference that variation reads as change:
the payload cell's dups@ and cancel@ lines at the deadline, which print only when a node has completed by then, and
their counts; the tier lines' censored percentiles, which a run prints as a value or as censored; the PTC votes'
duplicate counts; the first-hop counts; the order of the skipped aggregates' lines, which their aggregators log at
one virtual instant; and the virtual time at which the slots start. For a verdict on a change, give two references.

With two references, a line both print byte for byte must be in NEW, or the verdict is STOP; NEW's other lines must
keep the shape the references print (their numbers read as N), at their position when the three logs have the same
length and by line kind otherwise, or the verdict is FAIL: a missing kind, a new kind, or, where the references print
the lines of their shared kinds in one order, another order of those lines (one more line of a shared kind is
another order). Lines the references print in two shapes are not judged. A line of the list above on which the
two references happen to agree gives a STOP, or a FAIL when both print a percentile censored: read the lines listed
before taking them as a change.

Exit status: 0 PASS, 1 FAIL, 3 STOP, 2 an error.
`

// compare compares a run's printed lines with one or two references'.
func compare(args []string, _ io.Reader, stdout, stderr io.Writer) int {
	fs := newFlagSet("compare", compareUsage, stderr)
	pos, rest, status := parse(fs, args)
	if status >= 0 {
		return status
	}
	if len(pos) < 2 || len(pos) > 3 || rest != nil {
		fs.Usage()
		return 2
	}
	logs := make([][]string, len(pos))
	for i, p := range pos {
		b, err := os.ReadFile(p)
		if err != nil {
			fmt.Fprintln(stderr, "wavetank compare:", err)
			return 2
		}
		logs[i] = logLines(string(b))
	}
	fmt.Fprintf(stdout, "compare: %s against %s\n", pos[0], strings.Join(pos[1:], " and "))
	var v verdict
	if len(logs) == 2 {
		v = compareExact(stdout, logs[0], logs[1])
	} else {
		v = compareTwo(stdout, logs[0], logs[1], logs[2])
	}
	fmt.Fprintf(stdout, "compare: %s\n", v)
	return v.status()
}

// verdict is a comparison's outcome, the worst of its findings.
type verdict int

const (
	pass verdict = iota
	stop         // a line both references print byte for byte is missing from the new run
	fail         // a difference in shape, or any difference with one reference
)

func (v verdict) String() string { return [...]string{"PASS", "STOP", "FAIL"}[v] }

func (v verdict) status() int { return [...]int{0, 3, 1}[v] }

func worse(a, b verdict) verdict { return max(a, b) }

var (
	logPrefix  = regexp.MustCompile(`^\s*[a-z_0-9]+\.go:[0-9]+: `)
	testResult = regexp.MustCompile(`^(\s*--- (?:PASS|FAIL|SKIP): \S+) \([0-9.]+s\)$`)
	pkgResult  = regexp.MustCompile(`^((?:ok|FAIL)\s+\S+)\s+[0-9.]+s$`)
	wallTime   = regexp.MustCompile(`\bwall [0-9hms.]+`)
	heapPeak   = regexp.MustCompile(`^\s*heap peak profile: `)
	realHeap   = regexp.MustCompile(`memory: live heap max |^\s*heap profile |SEGMENT_MEMPROF: `)
	absPath    = regexp.MustCompile(`(^|[\s=(])/(?:[^\s/]+/)+([^\s/]+)`)
	number     = regexp.MustCompile(`[0-9]+(\.[0-9]+)?`)
	spaces     = regexp.MustCompile(` +`)
)

// logLines splits a log into its lines as compare reads them: without the test log's prefixes, with the real time
// and the real heap masked (the heap peak profile's lines left out), and each absolute path as its last element.
// The empty last line of a log that ends in a newline is left out.
func logLines(text string) []string {
	var out []string
	for _, l := range strings.Split(strings.TrimSuffix(text, "\n"), "\n") {
		if heapPeak.MatchString(l) {
			continue
		}
		l = logPrefix.ReplaceAllString(l, "")
		l = testResult.ReplaceAllString(l, "$1 (T)")
		l = pkgResult.ReplaceAllString(l, "$1 T")
		l = wallTime.ReplaceAllString(l, "wall W")
		if realHeap.MatchString(l) {
			l = number.ReplaceAllString(l, "N")
		}
		l = absPath.ReplaceAllString(l, "$1…/$2")
		out = append(out, l)
	}
	return out
}

// shape is a line with its numbers read as N and its runs of spaces as one.
func shape(l string) string { return spaces.ReplaceAllString(number.ReplaceAllString(l, "N"), " ") }

// compareExact lists the lines in which the new run and the reference differ, by a shortest edit script, and fails
// on any.
func compareExact(w io.Writer, n, r []string) verdict {
	ops := diff(r, n)
	differ := 0
	for _, o := range ops {
		switch o.kind {
		case '-':
			differ++
			fmt.Fprintf(w, "  reference line %d, not in the new run:\n    %s\n", o.i+1, r[o.i])
		case '+':
			differ++
			fmt.Fprintf(w, "  new run's line %d, not in the reference:\n    %s\n", o.j+1, n[o.j])
		}
	}
	fmt.Fprintf(w, "compare: exact, one reference: %d and %d lines, %d differ\n", len(n), len(r), differ)
	if differ > 0 {
		return fail
	}
	return pass
}

// edit is one step of an edit script from a to b: '=' keeps a[i] (b[j]), '-' drops a[i], '+' adds b[j].
type edit struct {
	kind byte
	i, j int
}

// diff returns a shortest edit script from a to b, by the longest common subsequence.
func diff(a, b []string) []edit {
	// lcs[i][j] is the length of the longest common subsequence of a[i:] and b[j:].
	lcs := make([][]int32, len(a)+1)
	for i := range lcs {
		lcs[i] = make([]int32, len(b)+1)
	}
	for i := len(a) - 1; i >= 0; i-- {
		for j := len(b) - 1; j >= 0; j-- {
			if a[i] == b[j] {
				lcs[i][j] = lcs[i+1][j+1] + 1
			} else {
				lcs[i][j] = max(lcs[i+1][j], lcs[i][j+1])
			}
		}
	}
	var out []edit
	i, j := 0, 0
	for i < len(a) || j < len(b) {
		switch {
		case i < len(a) && j < len(b) && a[i] == b[j]:
			out = append(out, edit{'=', i, j})
			i, j = i+1, j+1
		case j < len(b) && (i == len(a) || lcs[i][j+1] >= lcs[i+1][j]):
			out = append(out, edit{'+', i, j})
			j++
		default:
			out = append(out, edit{'-', i, j})
			i++
		}
	}
	return out
}

// compareTwo judges the new run against two references: by position when the three logs have the same length, and
// by line kind otherwise.
func compareTwo(w io.Writer, n, r0, r1 []string) verdict {
	if len(n) == len(r0) && len(r0) == len(r1) {
		return byPosition(w, n, r0, r1)
	}
	return byKind(w, n, r0, r1)
}

// byPosition judges each position of three logs of one length: where the references agree byte for byte, the new
// run must too (STOP); where they differ in numbers only, the new run keeps their shape (FAIL); other positions are
// not judged.
func byPosition(w io.Writer, n, r0, r1 []string) verdict {
	v := pass
	var bytes, shapes, loose int
	for i := range r0 {
		switch {
		case r0[i] == r1[i]:
			bytes++
			if n[i] != r0[i] {
				v = worse(v, stop)
				fmt.Fprintf(w, "  line %d differs where the references agree:\n    ref: %s\n    new: %s\n", i+1, r0[i], n[i])
			}
		case shape(r0[i]) == shape(r1[i]):
			shapes++
			if shape(n[i]) != shape(r0[i]) {
				v = worse(v, fail)
				fmt.Fprintf(w, "  line %d must keep its shape:\n    ref: %s\n    new: %s\n", i+1, shape(r0[i]), shape(n[i]))
			}
		default:
			loose++
		}
	}
	fmt.Fprintf(w, "compare: by position, %d lines: the references agree byte for byte at %d, in shape at %d, "+
		"neither at %d (not judged)\n", len(r0), bytes, shapes, loose)
	return v
}

// byKind judges the new run's lines by their kinds (shapes): a kind both references print and the new run does not,
// a kind neither prints, or, where the references print the lines of the kinds they share in one order, another
// order of those lines (each line counts, so one more line of a shared kind is another order), is FAIL; a line both
// references print byte for byte and the new run does not is STOP.
func byKind(w io.Writer, n, r0, r1 []string) verdict {
	kinds := func(ls []string) []string {
		out := make([]string, len(ls))
		for i, l := range ls {
			out[i] = shape(l)
		}
		return out
	}
	set := func(ls []string) map[string]bool {
		m := make(map[string]bool, len(ls))
		for _, l := range ls {
			m[l] = true
		}
		return m
	}
	kn, k0, k1 := kinds(n), kinds(r0), kinds(r1)
	sn, s0, s1 := set(kn), set(k0), set(k1)
	v := pass
	var missing, extra []string
	for _, k := range k0 {
		if s1[k] && !sn[k] && !slices.Contains(missing, k) {
			missing = append(missing, k)
		}
	}
	for _, k := range kn {
		if !s0[k] && !s1[k] && !slices.Contains(extra, k) {
			extra = append(extra, k)
		}
	}
	for _, k := range missing {
		v = worse(v, fail)
		fmt.Fprintf(w, "  missing kind: %s\n", k)
	}
	for _, k := range extra {
		v = worse(v, fail)
		fmt.Fprintf(w, "  new kind: %s\n", k)
	}
	common := func(ks []string) []string {
		var out []string
		for _, k := range ks {
			if s0[k] && s1[k] {
				out = append(out, k)
			}
		}
		return out
	}
	o0, o1, on := common(k0), common(k1), common(kn)
	order := "not judged (the references differ)"
	if slices.Equal(o0, o1) {
		order = "the same"
		if !slices.Equal(on, o0) {
			order = "DIFFERENT"
			v = worse(v, fail)
		}
	}
	ln, l1 := set(n), set(r1)
	var shared, lost []string
	for _, l := range r0 {
		if l1[l] && !slices.Contains(shared, l) {
			shared = append(shared, l)
			if !ln[l] {
				lost = append(lost, l)
			}
		}
	}
	for _, l := range lost {
		v = worse(v, stop)
		fmt.Fprintf(w, "  line in both references, not in the new run:\n    %s\n", l)
	}
	fmt.Fprintf(w, "compare: by line kind, %d, %d and %d lines: %d kinds the references share, %d missing, %d new; "+
		"order %s; %d lines the references share, %d missing\n", len(n), len(r0), len(r1), len(set(o0)),
		len(missing), len(extra), order, len(shared), len(lost))
	return v
}
