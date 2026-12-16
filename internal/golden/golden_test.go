// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package golden

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// fakeTB records the first failure and stops there, as a test's Fatal does, by panicking out of Check.
type fakeTB struct{ failed string }

type stop struct{}

func (f *fakeTB) Helper()           {}
func (f *fakeTB) Fatal(args ...any) { f.failed = fmt.Sprint(args...); panic(stop{}) }
func (f *fakeTB) Fatalf(format string, args ...any) {
	f.failed = fmt.Sprintf(format, args...)
	panic(stop{})
}

func check(dir, name, got string) (failed string) {
	f := &fakeTB{}
	defer func() {
		if r := recover(); r != nil {
			if _, ok := r.(stop); !ok {
				panic(r)
			}
		}
		failed = f.failed
	}()
	Check(f, dir, name, got)
	return ""
}

// TestCheck reads a golden file the test writes: the same text passes, a changed line fails naming it, and a missing
// file fails naming -update-goldens. Under -update-goldens, Check writes the file.
func TestCheck(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := os.MkdirAll(filepath.Join("testdata", "x"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join("testdata", "x", "a.golden"), []byte("one\ntwo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if *updateGoldens {
		t.Skip("-update-goldens writes files instead of checking them")
	}
	if got := check("x", "a", "one\ntwo\n"); got != "" {
		t.Errorf("the same text: failed %q", got)
	}
	if got := check("x", "a", "one\nTWO\n"); !strings.Contains(got, "line 2 differs") {
		t.Errorf("a changed line: %q, want line 2 named", got)
	}
	if got := check("x", "a", "one\ntwo\nthree\n"); !strings.Contains(got, "line 3 differs") {
		t.Errorf("a line more: %q, want line 3 named", got)
	}
	if got := check("x", "b", "one\n"); !strings.Contains(got, "-update-goldens") {
		t.Errorf("a missing file: %q, want -update-goldens named", got)
	}
}

// TestFixtures pins what the RPC fixtures build.
func TestFixtures(t *testing.T) {
	f := Frames("t", "a", "b")
	if len(f.Publish) != 2 || f.Publish[1].GetTopic() != "t" || string(f.Publish[1].Data) != "b" {
		t.Errorf("Frames: %+v", f.Publish)
	}
	ih := IHave("t", "a")
	if len(ih) != 1 || ih[0].GetTopicID() != "t" || len(ih[0].MessageIDs) != 1 {
		t.Errorf("IHave: %+v", ih)
	}
	if iw := IWant("a", "b"); len(iw) != 1 || len(iw[0].MessageIDs) != 2 {
		t.Errorf("IWant: %+v", iw)
	}
	if d := Delivered("a", "t", "p"); d.ReceivedFrom != "p" || d.GetTopic() != "t" {
		t.Errorf("Delivered: %+v", d)
	}
	if c := Control(nil); c.Control != nil || len(c.Publish) != 0 {
		t.Errorf("Control(nil): %+v", c)
	}
}
