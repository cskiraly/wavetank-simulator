// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestMemProfSampler: the sampler writes a header and samples of as many columns, and a heap profile
// at the first phase.
func TestMemProfSampler(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("SEGMENT_MEMPROF", dir)
	t.Setenv("SEGMENT_MEMPROF_MS", "10")
	t.Run("sampler", func(t *testing.T) {
		StartMemProf(t)
		MemPhase("work")
		time.Sleep(100 * time.Millisecond)
	})
	b, err := os.ReadFile(filepath.Join(dir, "mem.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	cols := len(MemSamples) + 4
	if len(lines) < 3 || len(strings.Split(lines[0], "\t")) != cols {
		t.Fatalf("%d lines, header %q", len(lines), lines[0])
	}
	for _, l := range lines[1:] {
		if len(strings.Split(l, "\t")) != cols {
			t.Fatalf("sample %q: want %d columns", l, cols)
		}
	}
	if m, _ := filepath.Glob(filepath.Join(dir, "heap-01-*.pprof")); len(m) != 1 {
		t.Fatalf("first phase's heap profiles: %v", m)
	}
}
