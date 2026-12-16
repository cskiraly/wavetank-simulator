// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

// Package golden holds what Wavetank's golden tests share: the check of a printed text against its golden file, and
// the gossipsub RPCs and messages their fixtures feed the tracers. Only test files import it, so its -update-goldens
// flag is a test binary's.
//
// A golden test prints what the code under test gives for fixed inputs and compares it with
// testdata/<dir>/<name>.golden in its package's directory, byte for byte. go test -update-goldens writes the files
// afresh.
package golden

import (
	"flag"
	"os"
	"path/filepath"
	"strings"
)

var updateGoldens = flag.Bool("update-goldens", false, "write each testdata/<dir>/<name>.golden from the code under test")

// TB is what Check needs of a test; a *testing.T is one.
type TB interface {
	Helper()
	Fatal(args ...any)
	Fatalf(format string, args ...any)
}

// Check compares got with testdata/<dir>/<name>.golden, or writes it under -update-goldens.
func Check(t TB, dir, name, got string) {
	t.Helper()
	p := filepath.Join("testdata", dir, name+".golden")
	if *updateGoldens {
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("%s: %v (run with -update-goldens to write it)", p, err)
	}
	if string(want) != got {
		wl, gl := strings.Split(string(want), "\n"), strings.Split(got, "\n")
		for i := 0; i < max(len(wl), len(gl)); i++ {
			var w, g string
			if i < len(wl) {
				w = wl[i]
			}
			if i < len(gl) {
				g = gl[i]
			}
			if w != g {
				t.Fatalf("%s: line %d differs:\nwant %q\ngot  %q", p, i+1, w, g)
			}
		}
	}
}
