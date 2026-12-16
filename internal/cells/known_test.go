// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cells_test

// TestKnownAnswers runs the check's cells (scenarios/check) and compares what a seed fixes in each, and its outcomes
// (knownitems_test.go), with the cell's known answer in testdata/known. The cells take minutes and gigabytes, so it
// runs only with SEGMENT_SLOW_TESTS=1 and without -short:
//
//	SEGMENT_SLOW_TESTS=1 go test -run TestKnownAnswers -timeout 30m ./internal/cells
//
// -known-logs FILE reads runs' logs instead of running the cells: FILE holds one "CELL PATH" line a log. With
// -update-known, the runs or the logs (one a cell) write the known answers.

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/scenario"
)

var (
	updateKnown = flag.Bool("update-known", false, "write testdata/known/<cell>.txt from the runs, or from -known-logs")
	knownLogs   = flag.String("known-logs", "", "a file of CELL PATH lines: read each log instead of running the cells")
)

// knownCell is a check cell with a known answer: how it is read, and what the check's runner set beyond its knobs
// (the file's header names them).
type knownCell struct {
	profile profile
	runtime []string
}

var (
	payloadRuntime = []string{"GOMAXPROCS=2"}
	smallRuntime   = []string{"GODEBUG=disablethp=1", "GOMAXPROCS=4", "GOMEMLIMIT=262144MiB"}
)

// knownCells are the check cells TestKnownAnswers runs, by their file's name in scenarios/check.
var knownCells = map[string]knownCell{
	"m1":    {payloadWhole, payloadRuntime},
	"m1on":  {payloadWhole, payloadRuntime},
	"m2gs":  {smallGossip, smallRuntime},
	"m3sg":  {smallSeacast, smallRuntime},
	"m4gsb": {payloadGossip, payloadRuntime},
	"m4wag": {payloadWaggle, payloadRuntime},
	"m5off": {smallGossip, smallRuntime},
}

// longCells are the check cells without a known-answer test, and why.
var longCells = map[string]string{
	"m6sg4":  "four slots: about 4 to 5 minutes a run",
	"m6sgt1": "1000 nodes: about a quarter of an hour a run, and about 100 GiB",
}

const (
	checkDir   = "../../scenarios/check"
	knownDir   = "testdata/known"
	cellTime   = 30 * time.Minute // the check's -test.timeout for these cells
	leastLeft  = 5 * time.Minute  // the time a cell needs, at the least, before go test's -timeout
	runtimeEnv = "GOMAXPROCS GOMEMLIMIT GODEBUG"
)

func TestKnownAnswers(t *testing.T) {
	if *knownLogs != "" {
		knownFromLogs(t, *knownLogs)
		return
	}
	if testing.Short() || scenario.Getenv("SEGMENT_SLOW_TESTS") == "" {
		t.Skip("the check's cells take minutes each: SEGMENT_SLOW_TESTS=1 go test -run TestKnownAnswers -timeout 30m")
	}
	for _, name := range slices.Sorted(maps.Keys(knownCells)) {
		t.Run(name, func(t *testing.T) {
			out, err := runKnownCell(t, name, knownCells[name])
			if err != nil {
				t.Fatalf("%s: %v\n%s", name, err, tail(out, 40))
			}
			checkKnown(t, name, knownItems(knownCells[name].profile, knownLines(out)), out)
		})
	}
}

// runKnownCell runs a check cell as the check's runner ran it: this test binary's TestCell on the cell's file, in
// an environment with no knob in it but the file's, and the runner's settings of Go's runtime.
func runKnownCell(t *testing.T, name string, c knownCell) (string, error) {
	t.Helper()
	ctx := context.Background()
	if dl, ok := t.Deadline(); ok {
		if left := time.Until(dl); left < leastLeft {
			t.Fatalf("%v left before go test's -timeout: run with -timeout 30m", left.Round(time.Second))
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, dl.Add(-30*time.Second))
		defer cancel()
	}
	file, err := filepath.Abs(filepath.Join(checkDir, name+".toml"))
	if err != nil {
		return "", err
	}
	self, err := os.Executable()
	if err != nil {
		return "", err
	}
	cmd := exec.CommandContext(ctx, self, "-test.run", "^TestCell$", "-test.v", "-test.timeout",
		cellTime.String(), "-scenario", file)
	cmd.Env = knownEnv(scenario.Environ(), c.runtime)
	start := time.Now()
	b, err := cmd.CombinedOutput()
	t.Logf("%s: %s, %v", name, strings.Join(c.runtime, " "), time.Since(start).Round(time.Second))
	var exit *exec.ExitError
	if err != nil && !(errors.As(err, &exit) && exit.ExitCode() == 1) {
		return string(b), err // a status of 1 is a failed test, which the items read; any other is the run's
	}
	return string(b), nil
}

// knownEnv is env with no knob and no setting of Go's runtime, and then runtime's: the file sets the cell's knobs
// alone, whatever the environment or -set says.
func knownEnv(env, runtime []string) []string {
	var out []string
	for _, kv := range env {
		k, _, _ := strings.Cut(kv, "=")
		if _, knob := scenario.Lookup(k); knob || slices.Contains(strings.Fields(runtimeEnv), k) {
			continue
		}
		out = append(out, kv)
	}
	return append(out, runtime...)
}

// knownFromLogs reads each log the file lists and checks it against its cell's known answer.
func knownFromLogs(t *testing.T, list string) {
	f, err := os.Open(list)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	seen := map[string]bool{}
	sc := bufio.NewScanner(f)
	for i := 1; sc.Scan(); i++ {
		name, path, ok := strings.Cut(strings.TrimSpace(sc.Text()), " ")
		if !ok {
			t.Fatalf("%s:%d: want CELL PATH", list, i)
		}
		c, known := knownCells[name]
		if !known {
			t.Fatalf("%s:%d: %s has no known answer", list, i, name)
		}
		if *updateKnown && seen[name] {
			t.Fatalf("%s:%d: -update-known writes one log a cell, and %s is here twice", list, i, name)
		}
		seen[name] = true
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Run(fmt.Sprintf("%s/%d", name, i), func(t *testing.T) {
			checkKnown(t, name, knownItems(c.profile, knownLines(string(b))), path)
		})
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
}

// checkKnown fails on each problem of the reading and each item that differs from the known answer, or writes the
// answer under -update-known. from names the run for the errors.
func checkKnown(t *testing.T, name string, r knownRead, from string) {
	t.Helper()
	for _, p := range r.problems {
		t.Errorf("%s: %s", name, p)
	}
	path := filepath.Join(knownDir, name+".txt")
	if *updateKnown {
		if len(r.problems) > 0 {
			t.Fatalf("%s: not written, with the problems above", path)
		}
		if err := os.WriteFile(path, []byte(formatKnown(name, r.items)), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := readKnown(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range diffKnown(want, r.items) {
		t.Errorf("%s: %s", name, d)
	}
	if t.Failed() && !strings.Contains(from, "\n") {
		t.Logf("read from %s", from)
	}
}

// formatKnown writes a cell's items, one "name = value" a line, under a header.
func formatKnown(name string, items []knownItem) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# %s (scenarios/check/%s.toml): what its seed fixes, and its outcomes, one item a line\n", name, name)
	b.WriteString("# (docs/scenarios.md, \"Known answers\"). TestKnownAnswers compares a run's items with these;\n")
	b.WriteString("# -update-known writes them.\n")
	for _, it := range items {
		fmt.Fprintf(&b, "%s = %s\n", it.name, it.value)
	}
	return b.String()
}

// readKnown reads a known answer's items.
func readKnown(path string) ([]knownItem, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var out []knownItem
	for i, line := range strings.Split(strings.TrimRight(string(b), "\n"), "\n") {
		if strings.HasPrefix(line, "#") {
			continue
		}
		n, v, ok := strings.Cut(line, " = ")
		if !ok {
			return nil, fmt.Errorf("%s:%d: want name = value", path, i+1)
		}
		out = append(out, knownItem{n, v})
	}
	return out, nil
}

// diffKnown names each item that is missing, added or different, by its name.
func diffKnown(want, got []knownItem) []string {
	w, g := map[string]string{}, map[string]string{}
	for _, it := range want {
		w[it.name] = it.value
	}
	for _, it := range got {
		g[it.name] = it.value
	}
	var out []string
	for _, it := range want {
		v, ok := g[it.name]
		switch {
		case !ok:
			out = append(out, fmt.Sprintf("%s: missing; the known answer is %q", it.name, it.value))
		case v != it.value:
			out = append(out, fmt.Sprintf("%s: %q; the known answer is %q", it.name, v, it.value))
		}
	}
	for _, it := range got {
		if _, ok := w[it.name]; !ok {
			out = append(out, fmt.Sprintf("%s: %q, which the known answer does not have", it.name, it.value))
		}
	}
	return out
}

// tail is the last n lines of s.
func tail(s string, n int) string {
	ls := strings.Split(strings.TrimRight(s, "\n"), "\n")
	return strings.Join(ls[max(0, len(ls)-n):], "\n")
}

// TestKnownCellsAreTheCheckFiles: every file in scenarios/check is a known cell or a long one, and each known
// cell's file names its cell as its profile does and the runtime settings the table gives it.
func TestKnownCellsAreTheCheckFiles(t *testing.T) {
	files, err := filepath.Glob(filepath.Join(checkDir, "*.toml"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no check files in %s: %v", checkDir, err)
	}
	seen := map[string]bool{}
	for _, f := range files {
		name := strings.TrimSuffix(filepath.Base(f), ".toml")
		seen[name] = true
		c, known := knownCells[name]
		_, long := longCells[name]
		if known == long {
			t.Errorf("%s: known %v, long %v; want one of them", name, known, long)
			continue
		}
		if long {
			continue
		}
		cellName, err := scenario.FileCell(f)
		if err != nil {
			t.Fatal(err)
		}
		if want := map[bool]string{true: "small", false: "payload"}[c.profile >= smallGossip]; cellName != want {
			t.Errorf("%s: cell %q; its profile is %s's", name, cellName, want)
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		var head []string
		for _, line := range strings.Split(string(b), "\n") {
			if !strings.HasPrefix(line, "#") {
				break
			}
			head = append(head, strings.TrimSpace(strings.TrimPrefix(line, "#")))
		}
		h := strings.Join(head, " ")
		for _, s := range c.runtime {
			if !strings.Contains(h, s) {
				t.Errorf("%s: its header does not name %s", name, s)
			}
		}
		if _, err := os.Stat(filepath.Join(knownDir, name+".txt")); err != nil {
			t.Errorf("%s: no known answer: %v", name, err)
		}
	}
	for name := range knownCells {
		if !seen[name] {
			t.Errorf("%s: a known cell with no file in %s", name, checkDir)
		}
	}
}
