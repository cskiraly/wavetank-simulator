package main

import (
	"fmt"
	"io"
	"maps"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"

	"github.com/cskiraly/wavetank-simulator/internal/scenario"
)

// knobs lists the knobs whose key or description holds every word given, or writes docs/knobs.md.
func knobs(args []string, _ io.Reader, stdout, stderr io.Writer) int {
	fs := newFlagSet("knobs", "[-md] [WORD]...", stderr)
	md := fs.Bool("md", false, "write docs/knobs.md, as the registry's test does")
	words, rest, status := parse(fs, args)
	if status >= 0 {
		return status
	}
	if rest != nil || (*md && len(words) > 0) {
		fs.Usage()
		return 2
	}
	if *md {
		if err := scenario.WriteDoc(stdout); err != nil {
			fmt.Fprintln(stderr, "wavetank knobs:", err)
			return 1
		}
		return 0
	}
	tw := tabwriter.NewWriter(stdout, 0, 8, 2, ' ', 0)
	fmt.Fprintln(tw, "KEY\tKIND\tDEFAULT\tWHAT IT DOES")
	for _, k := range scenario.Knobs() {
		key, doc := k.Key(), k.Doc
		if doc == "" {
			doc = "(not documented yet)"
		}
		if k.EnvOnly {
			key, doc = k.Env, "Environment only. "+doc
		}
		if !holdsAll(key+" "+doc, words) {
			continue
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", key, k.Kind, k.Default, doc)
	}
	if err := tw.Flush(); err != nil {
		fmt.Fprintln(stderr, "wavetank knobs:", err)
		return 1
	}
	return 0
}

// holdsAll says whether s holds every word, in any case.
func holdsAll(s string, words []string) bool {
	s = strings.ToLower(s)
	for _, w := range words {
		if !strings.Contains(s, strings.ToLower(w)) {
			return false
		}
	}
	return true
}

// check parses a scenario file and its overrides and prints the cell and the knobs they set, as environment lines,
// with the knobs the environment sets beyond them as comments.
func check(args []string, _ io.Reader, stdout, stderr io.Writer) int {
	fs := newFlagSet("check", "[-set key=value]... FILE", stderr)
	var sets setList
	fs.Var(&sets, "set", setUsage)
	pos, rest, status := parse(fs, args)
	if status >= 0 {
		return status
	}
	if len(pos) != 1 || rest != nil {
		fs.Usage()
		return 2
	}
	c, err := load(pos[0], sets)
	if err != nil {
		fmt.Fprintln(stderr, "wavetank check:", err)
		return 1
	}
	if c.cell == "" {
		fmt.Fprintf(stdout, "# %s names no cell; wavetank run needs %s = one of %s\n", c.path, scenario.CellKey,
			cellNames())
	}
	if err := envLines(stdout, c.cell, c.knobs); err != nil {
		fmt.Fprintln(stderr, "wavetank check:", err)
		return 1
	}
	for _, kv := range c.fromEnv {
		fmt.Fprintf(stdout, "# the environment sets %s, which the file leaves alone\n", kv)
	}
	return 0
}

// convert turns environment lines into a scenario file, or with -env a scenario file into environment lines.
func convert(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := newFlagSet("convert", "[-cell NAME] [-env] [FILE]", stderr)
	cell := fs.String("cell", "", "the cell the scenario file is for, written as its cell key: one of "+cellNames())
	toEnv := fs.Bool("env", false, "turn a scenario file into environment lines instead")
	pos, rest, status := parse(fs, args)
	if status >= 0 {
		return status
	}
	if len(pos) > 1 || rest != nil || (*toEnv && *cell != "") {
		fs.Usage()
		return 2
	}
	name, in := "standard input", stdin
	if len(pos) == 1 && pos[0] != "-" {
		f, err := os.Open(pos[0])
		if err != nil {
			fmt.Fprintln(stderr, "wavetank convert:", err)
			return 1
		}
		defer f.Close()
		name, in = pos[0], f
	}
	b, err := io.ReadAll(in)
	if err != nil {
		fmt.Fprintln(stderr, "wavetank convert:", err)
		return 1
	}
	if *toEnv {
		err = scenarioToEnv(stdout, string(b), name)
	} else {
		err = envToScenario(stdout, string(b), name, *cell)
	}
	if err != nil {
		fmt.Fprintln(stderr, "wavetank convert:", err)
		return 1
	}
	return 0
}

func scenarioToEnv(w io.Writer, text, name string) error {
	knobs, err := scenario.Parse(text, name)
	if err != nil {
		return err
	}
	cell, err := scenario.Cell(text, name)
	if err != nil {
		return err
	}
	return envLines(w, cell, knobs)
}

// envToScenario writes environment lines as a scenario file: the cell first, then one knob a line sorted by key. Blank
// lines and lines that start with # are skipped. A name the registry does not declare, a knob only the environment
// can set, a name given twice and a line without = are refused, all of them named in the one error. The file it
// writes is parsed back, and must give the lines' values.
func envToScenario(w io.Writer, text, name, cell string) error {
	var b strings.Builder
	if cell != "" {
		if _, ok := scenario.Cells[cell]; !ok {
			return fmt.Errorf("-cell %q: want one of %s", cell, cellNames())
		}
		fmt.Fprintf(&b, "%s = %s\n", scenario.CellKey, tomlString(cell))
	}
	want := map[string]string{}
	var errs []string
	for i, line := range strings.Split(text, "\n") {
		line = strings.TrimSuffix(line, "\r")
		if t := strings.TrimSpace(line); t == "" || strings.HasPrefix(t, "#") {
			continue
		}
		env, v, ok := strings.Cut(line, "=")
		if !ok {
			errs = append(errs, fmt.Sprintf("line %d: want KEY=value", i+1))
			continue
		}
		k, ok := scenario.Lookup(env)
		switch _, twice := want[env]; {
		case !ok:
			errs = append(errs, fmt.Sprintf("line %d: %s is no knob", i+1, env))
		case k.EnvOnly:
			errs = append(errs, fmt.Sprintf("line %d: %s is set by the environment only", i+1, env))
		case twice:
			errs = append(errs, fmt.Sprintf("line %d: %s again", i+1, env))
		default:
			want[env] = v
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("%s:\n  %s", name, strings.Join(errs, "\n  "))
	}
	for _, env := range sortedKeys(want) {
		k, _ := scenario.Lookup(env)
		fmt.Fprintf(&b, "%s = %s\n", k.Key(), tomlValue(want[env]))
	}
	got, err := scenario.Parse(b.String(), name+", converted")
	if err != nil {
		return err
	}
	if !maps.Equal(got, want) {
		return fmt.Errorf("%s: the scenario file written does not give the lines' values back", name)
	}
	_, err = io.WriteString(w, b.String())
	return err
}

// tomlValue writes an environment value as a TOML value that the registry reads back as the same text: an integer
// when the text is one as strconv writes it, else a string.
func tomlValue(v string) string {
	if n, err := strconv.ParseInt(v, 10, 64); err == nil && strconv.FormatInt(n, 10) == v {
		return v
	}
	return tomlString(v)
}

// tomlString writes s as a TOML basic string.
func tomlString(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range s {
		switch {
		case r == '"' || r == '\\':
			b.WriteByte('\\')
			b.WriteRune(r)
		case r < 0x20 || r == 0x7f:
			fmt.Fprintf(&b, `\u%04X`, r)
		default:
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
	return b.String()
}
