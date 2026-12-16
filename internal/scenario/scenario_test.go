package scenario

import (
	"bytes"
	"flag"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"
)

var update = flag.Bool("update", false, "write docs/knobs.md from the registry")

// The tree's root, from this package's directory.
const root = "../.."

var kinds = []string{"text", "flag", "int", "ms", "duration", "mbps", "list", "refused"}

func TestTable(t *testing.T) {
	for i, k := range table {
		if i > 0 && table[i-1].Env >= k.Env {
			t.Errorf("%s: not after %s (sorted, once)", k.Env, table[i-1].Env)
		}
		if !slices.Contains(kinds, k.Kind) {
			t.Errorf("%s: kind %q", k.Env, k.Kind)
		}
		if !regexp.MustCompile(`^[A-Z][A-Z0-9_]*[A-Z0-9]$`).MatchString(k.Env) {
			t.Errorf("%q: not an environment name", k.Env)
		}
	}
}

// The literals of the knobs' prefixes that name no knob: a domain-separation string.
var notKnobs = []string{"SEGMENT_CELL_BLOCK_ROOT_V1"}

// Knobs the Shadow cell reads through eth-networking-lab's shadowsim constants, so no literal in this tree names them.
var viaConst = []string{"SHADOW_EDGES", "SHADOW_IP_PREFIX"}

// Knobs that simnet (the fork go.mod puts in place of github.com/marcopolo/simnet) reads itself.
var inSimnet = []string{"SIMNET_CODEL_INTERVAL_MS", "SIMNET_CODEL_TARGET_MS"}

func goFiles(t *testing.T, dirs ...string) []string {
	t.Helper()
	var out []string
	for _, d := range dirs {
		err := filepath.WalkDir(filepath.Join(root, d), func(p string, e os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !e.IsDir() && strings.HasSuffix(p, ".go") {
				out = append(out, p)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return out
}

// TestEveryKnobDeclared: the registry declares every knob the tree names, and no other.
func TestEveryKnobDeclared(t *testing.T) {
	lit := regexp.MustCompile(`"((?:SEGMENT|SMSG|SIMPAR|SHADOW|SIMNET)_[A-Z0-9_]*[A-Z0-9])"`)
	named := map[string]string{}
	for _, p := range goFiles(t, "internal") {
		if strings.Contains(p, filepath.Join("internal", "scenario")) {
			continue
		}
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range lit.FindAllStringSubmatch(string(b), -1) {
			if _, ok := named[m[1]]; !ok {
				named[m[1]] = p
			}
		}
	}
	for _, n := range notKnobs {
		delete(named, n)
	}
	for _, n := range viaConst {
		named[n] = "shadowsim"
	}
	for _, n := range inSimnet {
		named[n] = "simnet"
	}
	var missing, extra []string
	for n, p := range named {
		if _, ok := byEnv[n]; !ok {
			missing = append(missing, n+" ("+p+")")
		}
	}
	for _, k := range table {
		if _, ok := named[k.Env]; !ok {
			extra = append(extra, k.Env)
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Errorf("the tree names %d knobs the registry does not declare: %s", len(missing), strings.Join(missing, ", "))
	}
	if len(extra) > 0 {
		t.Errorf("the registry declares %d knobs no file names: %s", len(extra), strings.Join(extra, ", "))
	}
}

// TestNoDirectReads: outside this package, the tree's own code reads the environment through the registry only.
func TestNoDirectReads(t *testing.T) {
	direct := regexp.MustCompile(`\bos\.(Getenv|LookupEnv|Environ)\b`)
	for _, p := range goFiles(t, "internal") {
		if strings.Contains(p, filepath.Join("internal", "scenario")) {
			continue
		}
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		for i, line := range strings.Split(string(b), "\n") {
			if direct.MatchString(line) && !strings.HasPrefix(strings.TrimSpace(line), "//") {
				t.Errorf("%s:%d reads the environment directly: %s", p, i+1, strings.TrimSpace(line))
			}
		}
	}
}

func reset(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		if err := Apply("", nil); err != nil {
			t.Fatal(err)
		}
	})
}

func TestParse(t *testing.T) {
	got, err := Parse(`# a cell
segment_messages = 3          # an integer
smsg_bg = "kind a topics=2"   # a string, kept as it is
segment_mesh_d = '8'          # a literal string
smsg_bytes = 2.5e3            # a float, written in decimal
segment_ask_trace = ""        # set, empty
`, "t.toml")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"SEGMENT_MESSAGES": "3", "SMSG_BG": "kind a topics=2", "SEGMENT_MESH_D": "8",
		"SMSG_BYTES": "2500", "SEGMENT_ASK_TRACE": ""}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for k, v := range want {
		if g, ok := got[k]; !ok || g != v {
			t.Errorf("%s: got %q (set %v), want %q", k, g, ok, v)
		}
	}
}

func TestParseRefuses(t *testing.T) {
	for _, c := range []struct{ text, want string }{
		{`segment_no_such_knob = 1`, `"segment_no_such_knob": no such knob`},
		{`SEGMENT_MESSAGES = 1`, `write the key in lower case, "segment_messages"`},
		{`segment_heap_profile = "x"`, `SEGMENT_HEAP_PROFILE is set by the environment only`},
		{`simnet_codel_target_ms = 5`, `SIMNET_CODEL_TARGET_MS is set by the environment only`},
		{`segment_ask_trace = true`, `a boolean`},
		{`segment_messages = [1, 2]`, `a knob takes a string, an integer or a float`},
		{"[segment]\nmessages = 1", `"segment": no such knob`},
		{`segment_messages = 1979-05-27`, `a knob takes a string, an integer or a float`},
		{`segment_messages = inf`, `is not a number a knob takes`},
		{"segment_messages = 1\nsegment_messages = 2", `has already been defined`},
		{`segment_messages = `, `t.toml`},
	} {
		_, err := Parse(c.text, "t.toml")
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%q: got error %v, want one containing %q", c.text, err, c.want)
		}
	}
}

// TestCell: the cell key is checked and sets no knob, and FileCell reads it.
func TestCell(t *testing.T) {
	got, err := Parse("cell = \"payload\"\nsegment_messages = 3\n", "t.toml")
	if err != nil || len(got) != 1 || got["SEGMENT_MESSAGES"] != "3" {
		t.Errorf("got %v %v, want SEGMENT_MESSAGES=3 alone", got, err)
	}
	for _, c := range []struct{ text, want string }{
		{`cell = "q6"`, `"q6" is no cell; want one of payload, small`},
		{`cell = 6`, `a int64; want a string`},
	} {
		if _, err := Parse(c.text, "t.toml"); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%q: got error %v, want one containing %q", c.text, err, c.want)
		}
	}
	if _, _, err := ParseSet("cell=payload"); err == nil {
		t.Error("-set cell=payload: no error; the cell is the file's")
	}
	dir := t.TempDir()
	for _, c := range []struct{ text, want string }{
		{"cell = \"small\"\nsmsg_bytes = 100\n", "small"},
		{"smsg_bytes = 100\n", ""},
	} {
		path := filepath.Join(dir, "c.toml")
		if err := os.WriteFile(path, []byte(c.text), 0o644); err != nil {
			t.Fatal(err)
		}
		if got, err := FileCell(path); err != nil || got != c.want {
			t.Errorf("%q: FileCell %q %v, want %q", c.text, got, err, c.want)
		}
	}
	for name, test := range Cells {
		if !strings.HasPrefix(test, "Test") {
			t.Errorf("cell %s: test %q", name, test)
		}
	}
}

// TestCellInForce: Apply keeps the cell the file names, keeps it when it fails, and clears it with the file.
func TestCellInForce(t *testing.T) {
	reset(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "c.toml")
	if err := os.WriteFile(path, []byte("cell = \"small\"\nsmsg_bytes = 100\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := CellInForce(); got != "" {
		t.Errorf("before any file: %q, want none", got)
	}
	if err := Apply(path, []string{"smsg_slots=2"}); err != nil {
		t.Fatal(err)
	}
	if got := CellInForce(); got != "small" {
		t.Errorf("with the file: %q, want small", got)
	}
	if err := Apply(filepath.Join(dir, "missing.toml"), nil); err == nil {
		t.Fatal("no error for a missing file")
	}
	if got := CellInForce(); got != "small" {
		t.Errorf("after a failed Apply: %q, want the file's before, small", got)
	}
	if err := Apply("", []string{"smsg_bytes=5"}); err != nil {
		t.Fatal(err)
	}
	if got := CellInForce(); got != "" {
		t.Errorf("with no file: %q, want none", got)
	}
}

func TestParseSet(t *testing.T) {
	env, v, err := ParseSet("smsg_bg=kind a topics=2")
	if err != nil || env != "SMSG_BG" || v != "kind a topics=2" {
		t.Errorf("got %q %q %v", env, v, err)
	}
	for _, s := range []string{"smsg_bg", "SMSG_BG=1", "segment_heap_profile=x", "nope=1"} {
		if _, _, err := ParseSet(s); err == nil {
			t.Errorf("-set %q: no error", s)
		}
	}
}

// TestPrecedence: the environment, then the file, then -set; and no overrides read exactly as the environment.
func TestPrecedence(t *testing.T) {
	reset(t)
	t.Setenv("SEGMENT_MESSAGES", "1")
	t.Setenv("SEGMENT_MESH_D", "6")
	t.Setenv("SEGMENT_ASK_TRACE", "")
	t.Setenv("SMSG_BG", "")
	os.Unsetenv("SMSG_BG")
	file := filepath.Join(t.TempDir(), "c.toml")
	if err := os.WriteFile(file, []byte("segment_messages = 2\nsmsg_bg = \"a b\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := Apply(file, []string{"segment_messages=3", "segment_messages=4"}); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		env, want string
		set       bool
	}{
		{"SEGMENT_MESSAGES", "4", true}, // -set over the file, the last -set over the first
		{"SMSG_BG", "a b", true},        // the file, the environment unset
		{"SEGMENT_MESH_D", "6", true},   // the environment
		{"SEGMENT_ASK_TRACE", "", true}, // set and empty in the environment
		{"SMSG_COUNT", "", false},       // unset everywhere
	} {
		v, ok := LookupEnv(c.env)
		if v != c.want || ok != c.set || Getenv(c.env) != c.want {
			t.Errorf("%s: got %q (set %v), want %q (set %v)", c.env, v, ok, c.want, c.set)
		}
	}
	env := Environ()
	if !slices.Contains(env, "SEGMENT_MESSAGES=4") || slices.Contains(env, "SEGMENT_MESSAGES=1") ||
		!slices.Contains(env, "SMSG_BG=a b") || !slices.Contains(env, "SEGMENT_ASK_TRACE=") {
		t.Errorf("Environ: %v", env)
	}
	if got := Overrides(); !slices.Equal(got, []string{"SEGMENT_MESSAGES=4", "SMSG_BG=a b"}) {
		t.Errorf("Overrides: %v", got)
	}
	if err := Apply("", nil); err != nil {
		t.Fatal(err)
	}
	if v, ok := LookupEnv("SMSG_BG"); ok || v != "" || Getenv("SEGMENT_MESSAGES") != "1" {
		t.Errorf("after clearing: SMSG_BG %q (set %v), SEGMENT_MESSAGES %q", v, ok, Getenv("SEGMENT_MESSAGES"))
	}
	if got, want := Environ(), os.Environ(); !slices.Equal(got, want) {
		t.Errorf("Environ with no overrides differs from os.Environ")
	}
}

// TestApplyKeepsOnError: a bad file or override leaves the overrides as they were.
func TestApplyKeepsOnError(t *testing.T) {
	reset(t)
	if err := Apply("", []string{"segment_messages=2"}); err != nil {
		t.Fatal(err)
	}
	if err := Apply("", []string{"segment_messages=3", "nope=1"}); err == nil {
		t.Fatal("no error")
	}
	if err := Apply(filepath.Join(t.TempDir(), "missing.toml"), nil); err == nil {
		t.Fatal("no error for a missing file")
	}
	if got := Getenv("SEGMENT_MESSAGES"); got != "2" {
		t.Errorf("got %q, want the overrides before, 2", got)
	}
}

func TestKnobsDoc(t *testing.T) {
	var b bytes.Buffer
	if err := WriteDoc(&b); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "docs", "knobs.md")
	if *update {
		if err := os.WriteFile(path, b.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	have, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(have, b.Bytes()) {
		t.Errorf("%s is not the registry's: run go test ./internal/scenario -run TestKnobsDoc -update", path)
	}
}

// TestMillis: a knob read as milliseconds, and the default when it is unset, empty or not a whole number.
func TestMillis(t *testing.T) {
	const def = 7 * time.Second
	for _, c := range []struct {
		v    string
		want time.Duration
	}{{"", def}, {"250", 250 * time.Millisecond}, {"0", 0}, {"-5", -5 * time.Millisecond}, {"1.5", def}, {"x", def}} {
		t.Setenv("SEGMENT_IWANT_DISCIPLINE_MS", c.v)
		if got := Millis("SEGMENT_IWANT_DISCIPLINE_MS", def); got != c.want {
			t.Errorf("SEGMENT_IWANT_DISCIPLINE_MS=%q: %v, want %v", c.v, got, c.want)
		}
	}
	os.Unsetenv("SEGMENT_IWANT_DISCIPLINE_MS")
	if got := Millis("SEGMENT_IWANT_DISCIPLINE_MS", def); got != def {
		t.Errorf("SEGMENT_IWANT_DISCIPLINE_MS unset: %v, want %v", got, def)
	}
}
