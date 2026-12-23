// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cells_test

// The payload cell's entry and its memory sampler on fixed inputs: the sampler's metric names, cell.ProcStatusKiB on an
// absent field, the payload cell's operating points in their order over fifteen environments, the memory switches
// (cell.MemKnobs) with what they set and log and what cell.MemCheck logs after them with no traffic, the sampler's
// refusals and its files on a short run, and the payload cell's refusals of its operating points. Each piece runs in a
// child test binary (TestCellsGoldenChild), since a refusing piece stops its test and the switches are the process's:
// the golden keeps each logged line without its file:line, which the move changes. The payload cell's cases set a guard
// (SEGMENT_MEMPROF with SEGMENT_MEMPROF_MS=1), which the sampler refuses before the first operating point runs, so that
// no case starts a network. What needs a running network (cell.MemCheck's counts after traffic, the points' runs) is
// left to the smoke cells.
//
// go test -run '^TestCellsGolden$' ./internal/cells -update-goldens writes the file afresh.

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/golden"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
)

// cellsChildEnv names the piece a child test binary runs (TestCellsGoldenChild).
const cellsChildEnv = "WAVETANK_CELLS_GOLDEN_CHILD"

// cellsGuard stops the payload cell in the sampler's start, before its first operating point.
var cellsGuard = []string{"SEGMENT_MEMPROF=/nonexistent/wavetank-cells-golden", "SEGMENT_MEMPROF_MS=1"}

// cellsPointEnvs are the environments cell.PayloadPoints reads: the defaults, each of its knobs, and the ones that
// override others.
var cellsPointEnvs = [][]string{
	nil,
	{"SEGMENT_SLOW_TESTS=1"},
	{"SEGMENT_LATENCY_SWEEP=1"},
	{"SEGMENT_MESH_SIZES= 40 , 50"},
	{"SEGMENT_MESH_MBPS=20, 100"},
	{"SEGMENT_SLOW_TESTS=1", "SEGMENT_MESH_SIZES=100"},
	{"SEGMENT_SLOW_TESTS=1", "SEGMENT_MESH_MBPS=7"},
	{"SEGMENT_UP_MBPS=10"},
	{"SEGMENT_DOWN_MBPS=10"},
	{"SEGMENT_UP_MBPS=fast"},
	{"SEGMENT_UP_MBPS=10", "SEGMENT_MESH_MBPS=20,30"},
	{"SEGMENT_DOWN_MBPS=10", "SEGMENT_MESH_MBPS=20,30"},
	{"SEGMENT_SLOW_TESTS=1", "SEGMENT_LATENCY_SWEEP=1", "SEGMENT_UP_MBPS=25", "SEGMENT_MESH_SIZES=60,70"},
	{"SEGMENT_LATENCY_SWEEP=1", "SEGMENT_MESH_SIZES=10,20", "SEGMENT_MESH_MBPS=5,6"},
	{"SEGMENT_UP_MBPS=0", "SEGMENT_DOWN_MBPS=-3"},
}

// cellsChildCase is one piece a child test binary runs, under the KEY=VALUE pairs of env; DIR in a value is the
// parent's temporary directory.
type cellsChildCase struct {
	piece string
	env   []string
}

// cellsChildCases are the pieces' lines and refusals.
var cellsChildCases = []cellsChildCase{
	{"memknobs", nil},
	{"memknobs", []string{"SEGMENT_INTERN=1"}},
	{"memknobs", []string{"SEGMENT_STREAMED_READ=1"}},
	{"memknobs", []string{"SEGMENT_STREAMED_READ=check"}},
	{"memknobs", []string{"SEGMENT_CHUNKED_WRITE=1"}},
	{"memknobs", []string{"SEGMENT_INTERN=1", "SEGMENT_STREAMED_READ=1", "SEGMENT_INTERN_EARLY=1"}},
	{"memknobs", []string{"SEGMENT_INTERN=1", "SEGMENT_STREAMED_READ=check", "SEGMENT_INTERN_EARLY=1", "SEGMENT_CHUNKED_WRITE=1"}},
	{"memknobs", []string{"SEGMENT_INTERN=2"}},
	{"memknobs", []string{"SEGMENT_STREAMED_READ=yes"}},
	{"memknobs", []string{"SEGMENT_CHUNKED_WRITE=on"}},
	{"memknobs", []string{"SEGMENT_INTERN_EARLY=true"}},
	{"memknobs", []string{"SEGMENT_INTERN_EARLY=1"}},
	{"memknobs", []string{"SEGMENT_INTERN_EARLY=1", "SEGMENT_INTERN=1"}},
	{"memknobs", []string{"SEGMENT_INTERN_EARLY=1", "SEGMENT_STREAMED_READ=check"}},
	{"memknobs", []string{"SEGMENT_SHARE_CHUNKS=1"}},
	{"memknobs", []string{"SEGMENT_SHARE_CHUNKS=on"}},
	{"memknobs", []string{"SEGMENT_INTERN_EARLY=bad", "SEGMENT_CHUNKED_WRITE=bad", "SEGMENT_INTERN=bad", "SEGMENT_STREAMED_READ=bad"}},
	{"memprof", nil},
	{"memprof", []string{"SEGMENT_MEMPROF=DIR/m", "SEGMENT_MEMPROF_MS=abc"}},
	{"memprof", []string{"SEGMENT_MEMPROF=DIR/m", "SEGMENT_MEMPROF_MS=9"}},
	{"memprof", []string{"SEGMENT_MEMPROF=DIR/m", "SEGMENT_MEMPROF_MS=-20"}},
	{"memprof", []string{"SEGMENT_MEMPROF=DIR/file/m", "SEGMENT_MEMPROF_MS=10"}},
	{"memprof", []string{"SEGMENT_MEMPROF=DIR/m", "SEGMENT_MEMPROF_MS=10"}},
	{"memprof", []string{"SEGMENT_MEMPROF=DIR/m"}},
	{"payload", nil},
	{"payload", []string{"SEGMENT_MESH_SIZES=30,x"}},
	{"payload", []string{"SEGMENT_MESH_SIZES= 40 , 50"}},
	{"payload", []string{"SEGMENT_MESH_SIZES=40,,50"}},
	{"payload", []string{"SEGMENT_SLOW_TESTS=1", "SEGMENT_MESH_SIZES=a"}},
	{"payload", []string{"SEGMENT_MESH_MBPS=fast"}},
	{"payload", []string{"SEGMENT_MESH_MBPS=20, 100"}},
	{"payload", []string{"SEGMENT_MESH_SIZES=x", "SEGMENT_MESH_MBPS=y"}},
	{"payload", []string{"SEGMENT_MESH_SIZES=x", "SEGMENT_ARMS=bogus"}},
	{"payload", []string{"SEGMENT_ARMS=bogus"}},
	{"payload", []string{"SEGMENT_UP_MBPS=fast", "SEGMENT_LATENCY_SWEEP=1"}},
}

// TestCellsGoldenChild runs one piece under the knobs of its environment, for TestCellsGolden, which reads the lines it
// logs and whether it failed. Any other run skips it.
func TestCellsGoldenChild(t *testing.T) {
	piece := scenario.Getenv(cellsChildEnv)
	if piece == "" {
		t.Skip("TestCellsGolden runs it")
	}
	switch piece {
	case "memknobs":
		// Registered first, so it runs last: the switches after cell.MemKnobs' cleanup.
		t.Cleanup(func() {
			t.Logf("after the cell: interning %v, early %v, chunked writes %v", pubsub.PayloadInterning(), pubsub.EarlyInterning(),
				pubsub.ChunkedRPCWrite())
		})
		cell.MemKnobs(t)
		checked, differ := pubsub.StreamedRPCCheck()
		chunked, fallback := pubsub.ChunkedRPCStats()
		t.Logf("switches: interning %v, early %v, chunked writes %v; streamed checks %d/%d, chunked %d/%d", pubsub.PayloadInterning(),
			pubsub.EarlyInterning(), pubsub.ChunkedRPCWrite(), checked, differ, chunked, fallback)
		t.Logf("early line now: %s", cell.EarlyLine())
		cell.MemCheck(t, 1)
	case "memprof":
		// The live heap reads 0 until the first GC, which a short child may not reach before its last sample: one GC
		// first, so that every sample sees a live heap and heap-max.pprof is written whatever the timing.
		runtime.GC()
		cell.StartMemProf(t)
		cell.MemPhase("work")
		time.Sleep(30 * time.Millisecond)
	case "payload":
		TestQ6RealisticMesh(t)
	default:
		t.Fatalf("unknown piece %q", piece)
	}
}

// cellsLogLine is a line a test logs in a -test.v run, with its file:line.
var cellsLogLine = regexp.MustCompile(`^    \S+\.go:\d+: (.*)$`)

// cellsHighHeap is the sampler's last line's heap figure, which varies by run.
var cellsHighHeap = regexp.MustCompile(`\(high live heap \d+ MiB\)`)

// cellsChild runs one piece in a child test binary and gives whether it passed and the lines it logged, without their
// file:line, with dir written as DIR and the sampler's heap figure as N.
func cellsChild(t *testing.T, c cellsChildCase, dir string) (bool, []string) {
	t.Helper()
	var env []string
	for _, kv := range scenario.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(k, "SEGMENT_") || strings.HasPrefix(k, "SMSG_") || k == cellsChildEnv {
			continue
		}
		env = append(env, kv)
	}
	env = append(env, cellsChildEnv+"="+c.piece)
	caseEnv := c.env
	if c.piece == "payload" {
		caseEnv = append(append([]string(nil), c.env...), cellsGuard...)
	}
	for _, kv := range caseEnv {
		env = append(env, strings.ReplaceAll(kv, "DIR", dir))
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestCellsGoldenChild$", "-test.v", "-test.count=1")
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) {
			t.Fatalf("child %s %v: %v", c.piece, c.env, err)
		}
	}
	if !strings.Contains(string(out), "--- PASS: TestCellsGoldenChild") && !strings.Contains(string(out), "--- FAIL: TestCellsGoldenChild") {
		t.Fatalf("child %s %v did not run:\n%s", c.piece, c.env, out)
	}
	var lines []string
	for _, l := range strings.Split(string(out), "\n") {
		if m := cellsLogLine.FindStringSubmatch(l); m != nil {
			lines = append(lines, m[1])
		} else if rest, ok := strings.CutPrefix(l, "        "); ok && len(lines) > 0 {
			lines[len(lines)-1] += " / " + rest
		}
	}
	for i, l := range lines {
		l = strings.ReplaceAll(l, dir, "DIR")
		lines[i] = cellsHighHeap.ReplaceAllString(l, "(high live heap N MiB)")
	}
	return err == nil, lines
}

// cellsMemFiles describes what the sampler wrote in dir: mem.tsv's header, whether every sample has its columns, the
// last sample's phase and whether its RSS and high-water mark are positive, and which profiles exist.
func cellsMemFiles(dir string) []string {
	b, err := os.ReadFile(filepath.Join(dir, "mem.tsv"))
	if err != nil {
		return []string{fmt.Sprintf("mem.tsv: %v", errors.Unwrap(err))}
	}
	rows := strings.Split(strings.TrimSpace(string(b)), "\n")
	head := strings.Split(rows[0], "\t")
	out := []string{"header: " + strings.Join(head, " ")}
	same := len(rows) >= 2
	for _, r := range rows[1:] {
		if len(strings.Split(r, "\t")) != len(head) {
			same = false
		}
	}
	last := strings.Split(rows[len(rows)-1], "\t")
	phase, positive := "-", false
	if len(rows) >= 2 && len(last) >= 4 {
		phase = last[1]
		positive = last[2] != "0" && last[3] != "0"
	}
	out = append(out, fmt.Sprintf("at least one sample, each with the header's %d columns: %v; the last one's phase %s, rss and hwm positive %v",
		len(head), same, phase, positive))
	for _, pat := range []string{"heap-01-*.pprof", "goroutine-01-*.pprof", "heap-max.pprof"} {
		m, _ := filepath.Glob(filepath.Join(dir, pat))
		out = append(out, fmt.Sprintf("%s: %d", pat, len(m)))
	}
	return out
}

// TestCellsGolden pins the payload cell's entry and its memory sampler on fixed inputs (the file's head says which).
func TestCellsGolden(t *testing.T) {
	var b strings.Builder

	fmt.Fprintln(&b, "# memSamples")
	for _, name := range cell.MemSamples {
		fmt.Fprintln(&b, name)
	}

	fmt.Fprintln(&b, "# procStatusKiB")
	fmt.Fprintf(&b, "an absent field: %d; VmRSS positive %v\n", cell.ProcStatusKiB("WavetankNoSuchField:"), cell.ProcStatusKiB("VmRSS:") > 0)

	fmt.Fprintln(&b, "# payloadPoints")
	var names []string
	for _, env := range cellsPointEnvs {
		names = append(names, assemblyNames(env)...)
	}
	assemblyClear(t, names)
	for _, env := range cellsPointEnvs {
		assemblyWith(t, env, func() {
			var ps []string
			for _, p := range cell.PayloadPoints(t) {
				ps = append(ps, fmt.Sprintf("n %d, %d b/s, %v", p.N, p.Rate, p.Latency))
			}
			fmt.Fprintf(&b, "%s: %s\n", assemblyEnvName(env), strings.Join(ps, "; "))
		})
	}

	fmt.Fprintln(&b, "# the pieces' lines and refusals (a child test binary)")
	for i, c := range cellsChildCases {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "file"), nil, 0o644); err != nil {
			t.Fatal(err)
		}
		passed, lines := cellsChild(t, c, dir)
		outcome := "failed"
		if passed {
			outcome = "passed"
		}
		name := "defaults"
		if len(c.env) > 0 {
			name = strings.Join(c.env, " ")
		}
		fmt.Fprintf(&b, "%d %s, %s: %s\n", i+1, c.piece, name, outcome)
		for _, l := range lines {
			fmt.Fprintf(&b, "  %s\n", l)
		}
		if c.piece == "memprof" && passed {
			if _, err := os.Stat(filepath.Join(dir, "m")); err == nil {
				for _, l := range cellsMemFiles(filepath.Join(dir, "m")) {
					fmt.Fprintf(&b, "  file %s\n", l)
				}
			}
		}
	}

	golden.Check(t, "cells", "cells", b.String())
}

// assemblyClear unsets every SEGMENT_ and SMSG_ variable of the environment and the names given; the test restores
// them when it ends.
func assemblyClear(t *testing.T, names []string) {
	t.Helper()
	for _, kv := range scenario.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(k, "SEGMENT_") || strings.HasPrefix(k, "SMSG_") {
			names = append(names, k)
		}
	}
	seen := map[string]bool{}
	for _, k := range names {
		if seen[k] {
			continue
		}
		seen[k] = true
		t.Setenv(k, "")
		if err := os.Unsetenv(k); err != nil {
			t.Fatal(err)
		}
	}
}

// assemblyNames is the knob names of an environment's KEY=VALUE pairs.
func assemblyNames(env []string) []string {
	var out []string
	for _, kv := range env {
		k, _, _ := strings.Cut(kv, "=")
		out = append(out, k)
	}
	return out
}

// assemblyWith runs f with the KEY=VALUE pairs of env set, and unsets them after.
func assemblyWith(t *testing.T, env []string, f func()) {
	t.Helper()
	for _, kv := range env {
		k, v, _ := strings.Cut(kv, "=")
		if err := os.Setenv(k, v); err != nil {
			t.Fatal(err)
		}
	}
	defer func() {
		for _, k := range assemblyNames(env) {
			if err := os.Unsetenv(k); err != nil {
				t.Fatal(err)
			}
		}
	}()
	f()
}

// assemblyEnvName is an environment's line in the golden.
func assemblyEnvName(env []string) string {
	if len(env) == 0 {
		return "defaults"
	}
	return strings.Join(env, " ")
}
