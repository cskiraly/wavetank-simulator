// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package report

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

var updateGoldens = flag.Bool("update-goldens", false, "write testdata/*.golden from the formatters")

// checkGolden compares got with testdata/<name>.golden, or writes it under -update-goldens.
func checkGolden(t *testing.T, name, got string) {
	t.Helper()
	p := filepath.Join("testdata", name+".golden")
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

// TestAnnounceLine feeds AnnounceLine the values of the harness's announce cases (internal/harness,
// TestReportGoldenAnnounce), so its golden is that test's, byte for byte.
func TestAnnounceLine(t *testing.T) {
	cases := []struct {
		name string
		a    Announce
	}{
		{"none", Announce{}},
		{"ignored", Announce{}},
		{"few", Announce{Pairs: 5, RPCs: 18, IHaves: 5,
			All: AnnounceDist{2, 11, 11, 11, 1.0 / 5}, IHave: AnnounceDist{1, 2, 2, 2, 0}}},
		{"spread", Announce{Pairs: 100, RPCs: 5050, IHaves: 1650,
			All: AnnounceDist{51, 91, 100, 100, 90.0 / 100}, IHave: AnnounceDist{17, 30, 33, 33, 68.0 / 100}}},
		{"overflow", Announce{Pairs: 4, RPCs: 1556, IHaves: 555,
			All: AnnounceDist{255, 255, 255, 1000, 3.0 / 4}, IHave: AnnounceDist{254, 255, 255, 300, 2.0 / 4}}},
	}
	var b strings.Builder
	for _, c := range cases {
		fmt.Fprintf(&b, "%s: %s\n", c.name, AnnounceLine(c.a))
	}
	checkGolden(t, "announce", b.String())
}
