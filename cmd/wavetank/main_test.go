package main

import (
	"bytes"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/scenario"
)

// TestMain lets the test binary stand in for the cell binary: with WAVETANK_FAKE_CELL set to a status, it prints its
// arguments one a line and exits with that status.
func TestMain(m *testing.M) {
	if s, ok := os.LookupEnv("WAVETANK_FAKE_CELL"); ok {
		for _, a := range os.Args[1:] {
			fmt.Println(a)
		}
		code, _ := strconv.Atoi(s)
		os.Exit(code)
	}
	os.Exit(m.Run())
}

// call runs the program with args and the given standard input, and returns its status and outputs.
func call(t *testing.T, stdin string, args ...string) (int, string, string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code := wavetank(args, strings.NewReader(stdin), &out, &errOut)
	return code, out.String(), errOut.String()
}

// write writes a file in a test's temporary folder and returns its path.
func write(t *testing.T, name, text string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestUsage(t *testing.T) {
	if code, _, errOut := call(t, ""); code != 2 || !strings.Contains(errOut, "usage:") {
		t.Errorf("no command: status %d, %q", code, errOut)
	}
	if code, _, errOut := call(t, "", "nope"); code != 2 || !strings.Contains(errOut, `no command "nope"`) {
		t.Errorf("unknown command: status %d, %q", code, errOut)
	}
	if code, out, _ := call(t, "", "help"); code != 0 || !strings.Contains(out, "wavetank run") {
		t.Errorf("help: status %d, %q", code, out)
	}
}

// TestKnobsMarkdown: knobs -md writes docs/knobs.md as it stands.
func TestKnobsMarkdown(t *testing.T) {
	want, err := os.ReadFile("../../docs/knobs.md")
	if err != nil {
		t.Fatal(err)
	}
	code, out, errOut := call(t, "", "knobs", "-md")
	if code != 0 || out != string(want) {
		t.Errorf("status %d, stderr %q; the output differs from docs/knobs.md: %v", code, errOut, out != string(want))
	}
}

func TestKnobsList(t *testing.T) {
	code, out, _ := call(t, "", "knobs")
	if n := strings.Count(out, "\n"); code != 0 || n != len(scenario.Knobs())+1 {
		t.Errorf("status %d, %d lines, want %d knobs and a header", code, n, len(scenario.Knobs()))
	}
	code, out, _ = call(t, "", "knobs", "smsg_slots")
	if lines := strings.Split(strings.TrimSpace(out), "\n"); code != 0 || len(lines) != 2 ||
		!strings.HasPrefix(lines[1], "smsg_slots ") {
		t.Errorf("knobs smsg_slots: status %d, %q", code, out)
	}
	code, out, _ = call(t, "", "knobs", "SHADOW_EDGES")
	if code != 0 || !strings.Contains(out, "SHADOW_EDGES") || !strings.Contains(out, "Environment only.") {
		t.Errorf("an environment-only knob: status %d, %q", code, out)
	}
	if code, _, _ := call(t, "", "knobs", "-md", "x"); code != 2 {
		t.Errorf("-md with a word: status %d, want 2", code)
	}
}

func TestCheck(t *testing.T) {
	t.Setenv("SMSG_BYTES", "77")
	p := write(t, "a.toml", "cell = \"small\"\nsmsg_slots = 3\nsmsg_order = \"x\"\n")
	code, out, errOut := call(t, "", "check", p, "-set", "smsg_slots=4")
	want := "# cell small: TestSmallMessages\nSMSG_ORDER=x\nSMSG_SLOTS=4\n" +
		"# the environment sets SMSG_BYTES=77, which the file leaves alone\n"
	if code != 0 || out != want {
		t.Errorf("status %d, stderr %q, output %q, want %q", code, errOut, out, want)
	}
	if code, out, _ := call(t, "", "check", "-set", "smsg_bytes=5", write(t, "b.toml", "smsg_slots = 3\n")); code != 0 ||
		!strings.Contains(out, "names no cell") || strings.Contains(out, "the environment sets") {
		t.Errorf("no cell: status %d, %q", code, out)
	}
	if code, _, errOut := call(t, "", "check", write(t, "c.toml", "smsg_slotz = 3\n")); code != 1 ||
		!strings.Contains(errOut, `"smsg_slotz": no such knob`) {
		t.Errorf("a bad key: status %d, %q", code, errOut)
	}
	if code, _, errOut := call(t, "", "check", p, "-set", "shadow_edges=x"); code != 1 ||
		!strings.Contains(errOut, "environment only") {
		t.Errorf("an environment-only -set: status %d, %q", code, errOut)
	}
	if code, _, _ := call(t, "", "check"); code != 2 {
		t.Errorf("no file: status %d, want 2", code)
	}
}

func TestConvert(t *testing.T) {
	env := "# a comment\nSMSG_SLOTS=3\n\nSMSG_ORDER=a \"b\"\\c\nSMSG_BYTES=007\r\nSEGMENT_MESH_SIZES=-5\n"
	code, out, errOut := call(t, env, "convert", "-cell", "small")
	want := "cell = \"small\"\nsegment_mesh_sizes = -5\nsmsg_bytes = \"007\"\nsmsg_order = \"a \\\"b\\\"\\\\c\"\n" +
		"smsg_slots = 3\n"
	if code != 0 || out != want {
		t.Fatalf("status %d, stderr %q, output %q, want %q", code, errOut, out, want)
	}
	code, back, errOut := call(t, "", "convert", "-env", write(t, "a.toml", out))
	wantBack := "# cell small: TestSmallMessages\nSEGMENT_MESH_SIZES=-5\nSMSG_BYTES=007\nSMSG_ORDER=a \"b\"\\c\n" +
		"SMSG_SLOTS=3\n"
	if code != 0 || back != wantBack {
		t.Errorf("-env: status %d, stderr %q, output %q, want %q", code, errOut, back, wantBack)
	}
	code, _, errOut = call(t, "SMSG_SLOTS=3\nSHADOW_EDGES=x\nNOPE=1\nSMSG_SLOTS=4\njunk\n", "convert")
	for _, w := range []string{"line 2: SHADOW_EDGES is set by the environment only", "line 3: NOPE is no knob",
		"line 4: SMSG_SLOTS again", "line 5: want KEY=value"} {
		if code != 1 || !strings.Contains(errOut, w) {
			t.Errorf("refusals: status %d, %q, want %q", code, errOut, w)
		}
	}
	if code, _, errOut := call(t, "SMSG_SLOTS=3\n", "convert", "-cell", "big"); code != 1 ||
		!strings.Contains(errOut, `-cell "big"`) {
		t.Errorf("-cell big: status %d, %q", code, errOut)
	}
	if code, _, _ := call(t, "", "convert", "-env", "-cell", "payload"); code != 2 {
		t.Errorf("-env with -cell: status %d, want 2", code)
	}
}

func TestRun(t *testing.T) {
	p := write(t, "a.toml", "cell = \"payload\"\nsegment_mesh_sizes = 8\n")
	t.Setenv("WAVETANK_FAKE_CELL", "3")
	code, out, errOut := call(t, "", "run", "-bin", os.Args[0], p, "-set", "smsg_slots=2", "--", "-test.count=1")
	want := strings.Join([]string{"-test.run", "^TestCell$", "-test.v", "-scenario", p, "-set",
		"smsg_slots=2", "-test.count=1"}, "\n") + "\n"
	if code != 3 || out != want {
		t.Errorf("status %d, stderr %q, arguments %q, want %q", code, errOut, out, want)
	}
	code, out, _ = call(t, "", "run", "-n", p)
	if want := "cells.test -test.run '^TestCell$' -test.v -scenario " + p + "\n"; code != 0 ||
		out != want {
		t.Errorf("-n: status %d, %q, want %q", code, out, want)
	}
	if code, _, errOut := call(t, "", "run", "-n", write(t, "b.toml", "smsg_slots = 3\n")); code != 1 ||
		!strings.Contains(errOut, "names no cell") {
		t.Errorf("no cell: status %d, %q", code, errOut)
	}
}

// TestScenarioFiles: every file in scenarios/ checks, names a cell, and each example sets its check cell's knobs but
// segment_slow_tests, which neither cell reads once the sizes and the uplink are set.
func TestScenarioFiles(t *testing.T) {
	files, err := filepath.Glob("../../scenarios/*/*.toml")
	if err != nil || len(files) < 25 {
		t.Fatalf("scenarios: %d files, %v; want the 9 check cells, the 14 of the regression set and the 2 examples",
			len(files), err)
	}
	for _, f := range files {
		code, out, errOut := call(t, "", "check", f)
		if code != 0 || !strings.HasPrefix(out, "# cell ") {
			t.Errorf("%s: status %d, %q, %q", f, code, out[:min(len(out), 200)], errOut)
		}
	}
	for example, twin := range map[string]string{"gossipsub-payload": "m1", "small-messages": "m5off"} {
		e, err := scenario.ParseFile("../../scenarios/examples/" + example + ".toml")
		if err != nil {
			t.Fatal(err)
		}
		c, err := scenario.ParseFile("../../scenarios/check/" + twin + ".toml")
		if err != nil {
			t.Fatal(err)
		}
		delete(c, "SEGMENT_SLOW_TESTS")
		if !maps.Equal(e, c) {
			t.Errorf("examples/%s.toml sets %v; check/%s.toml %v", example, e, twin, c)
		}
	}
}

// TestScenariosDoc: docs/scenarios.md has one section for each file in scenarios/, headed by the file's name and
// path, and no section for any other; and each file of check/ and regression/ starts with its name at the seed it
// sets, as the doc's walls and peaks assume.
func TestScenariosDoc(t *testing.T) {
	files, err := filepath.Glob("../../scenarios/*/*.toml")
	if err != nil || len(files) == 0 {
		t.Fatalf("scenarios: %d files, %v", len(files), err)
	}
	doc, err := os.ReadFile("../../docs/scenarios.md")
	if err != nil {
		t.Fatal(err)
	}
	heading := regexp.MustCompile("(?m)^### (\\S+) \\(`(scenarios/[^`]+)`\\)$")
	sections := map[string]string{} // a section's path, to the name in its heading
	for _, m := range heading.FindAllStringSubmatch(string(doc), -1) {
		if _, dup := sections[m[2]]; dup {
			t.Errorf("docs/scenarios.md: two sections for %s", m[2])
		}
		sections[m[2]] = m[1]
	}
	header := regexp.MustCompile(`^# (\S+) at seed (\d+): `)
	for _, f := range files {
		rel := strings.TrimPrefix(filepath.ToSlash(f), "../../")
		name := strings.TrimSuffix(filepath.Base(f), ".toml")
		if got, ok := sections[rel]; !ok {
			t.Errorf("%s: no section in docs/scenarios.md (### %s (`%s`))", rel, name, rel)
		} else if got != name {
			t.Errorf("docs/scenarios.md: the section for %s is headed %s", rel, got)
		}
		delete(sections, rel)
		if dir := filepath.Base(filepath.Dir(f)); dir != "check" && dir != "regression" {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		knobs, err := scenario.Parse(string(b), rel)
		if err != nil {
			t.Fatal(err)
		}
		m := header.FindStringSubmatch(string(b))
		if m == nil || m[1] != name || m[2] != knobs["SEGMENT_SEED"] {
			t.Errorf("%s: header %q; want \"# %s at seed %s: \"", rel, strings.SplitN(string(b), "\n", 2)[0], name,
				knobs["SEGMENT_SEED"])
		}
	}
	for rel := range sections {
		t.Errorf("docs/scenarios.md: a section for %s, which is no file", rel)
	}
}

func TestModuleRoot(t *testing.T) {
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if got, err := moduleRoot(wd); err != nil || got != filepath.Dir(filepath.Dir(wd)) {
		t.Errorf("from %s: %q %v", wd, got, err)
	}
	other := filepath.Dir(write(t, "go.mod", "module example.com/other\n"))
	sub := filepath.Join(other, "x")
	if err := os.Mkdir(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := moduleRoot(sub); err == nil || !strings.Contains(err.Error(), `"example.com/other"`) {
		t.Errorf("another module: %v", err)
	}
}
