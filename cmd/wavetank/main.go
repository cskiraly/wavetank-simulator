// Command wavetank runs Wavetank's cells from scenario files, and checks and converts those files and lists the
// knobs they set.
//
// Usage:
//
//	wavetank knobs [-md] [WORD]...
//	wavetank check [-set key=value]... FILE
//	wavetank convert [-cell NAME] [-env] [FILE]
//	wavetank run [-bin PATH] [-n] [-set key=value]... FILE [-- TEST FLAGS]
//	wavetank compare NEW REF [REF2]
//	wavetank shares [-tiers TIER,...] [-p99] LOG...
//	wavetank shares -table [-arm NAME] LOG... [-arm NAME LOG...]...
//
// A scenario file is flat TOML, one knob a line, as internal/scenario reads it, and its key cell names the cell it is
// for. knobs lists the knobs a file can set, or with -md writes docs/knobs.md. check parses a file and its overrides
// and prints the knobs they set as environment lines. convert turns environment lines (KEY=value, one a line) into a
// scenario file, or with -env a scenario file into environment lines. run runs the file's cell: it builds the cell
// binary (go test -c ./internal/cells, from the module root above the working directory) unless -bin names one,
// and runs the binary's test TestCell, which runs the cell the file names, with the file, the overrides and -test.v.
// compare compares a run's printed lines with one reference run's, exactly, or with two references', by what they
// share (compare.go). shares prints the shares in time of the small cell's logs slot by slot, or with -table the
// table of the post "Efficient networking for a post-quantum slot" (shares.go).
//
// The environment still sets the knobs a file and its overrides leave alone, as it does when the cell binary runs by
// hand: check prints them, and run names them on its standard error.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"sort"
	"strings"

	"github.com/cskiraly/wavetank-simulator/internal/scenario"
)

const usage = `usage:
  wavetank knobs [-md] [WORD]...                     list the knobs, or write docs/knobs.md
  wavetank check [-set key=value]... FILE            parse a scenario file and print the knobs it sets
  wavetank convert [-cell NAME] [-env] [FILE]        turn environment lines into a scenario file, or back
  wavetank run [-bin PATH] [-n] [-set key=value]... FILE [-- TEST FLAGS]
                                                     run the file's cell
  wavetank compare NEW REF [REF2]                    compare a run's printed lines with one or two references'
  wavetank shares [-tiers TIER,...] [-p99] LOG...    print the small cell's shares in time, slot by slot
  wavetank shares -table [-arm NAME] LOG...          print the post-quantum slot post's table of least shares
`

func main() { os.Exit(wavetank(os.Args[1:], os.Stdin, os.Stdout, os.Stderr)) }

// command is one subcommand: it takes the arguments after its name and returns the exit status.
type command func(args []string, stdin io.Reader, stdout, stderr io.Writer) int

func wavetank(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	cmds := map[string]command{"knobs": knobs, "check": check, "convert": convert, "run": runCell, "compare": compare,
		"shares": shares}
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	switch args[0] {
	case "help", "-h", "-help", "--help":
		fmt.Fprint(stdout, usage)
		return 0
	}
	c, ok := cmds[args[0]]
	if !ok {
		fmt.Fprintf(stderr, "wavetank: no command %q\n%s", args[0], usage)
		return 2
	}
	return c(args[1:], stdin, stdout, stderr)
}

// newFlagSet returns a subcommand's flag set, which writes its errors and its usage to stderr.
func newFlagSet(name, synopsis string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprintf(stderr, "usage: wavetank %s %s\n", name, synopsis)
		fs.PrintDefaults()
	}
	return fs
}

// parse parses flags that may come before and after the positional arguments, up to a "--". It returns the
// positional arguments, the arguments after the "--" (nil when there is none), and an exit status, -1 when the
// command goes on.
func parse(fs *flag.FlagSet, args []string) (pos, rest []string, status int) {
	if i := slices.Index(args, "--"); i >= 0 {
		args, rest = args[:i], append([]string{}, args[i+1:]...)
	}
	for {
		if err := fs.Parse(args); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return nil, nil, 0
			}
			return nil, nil, 2
		}
		args = fs.Args()
		if len(args) == 0 {
			return pos, rest, -1
		}
		pos, args = append(pos, args[0]), args[1:]
	}
}

// setList collects the repeated -set flag.
type setList []string

func (s *setList) String() string     { return strings.Join(*s, " ") }
func (s *setList) Set(v string) error { *s = append(*s, v); return nil }

const setUsage = "a knob's value, key=value, over the file's (repeatable)"

// cellNames lists the values the cell key takes.
func cellNames() string {
	names := make([]string, 0, len(scenario.Cells))
	for c := range scenario.Cells {
		names = append(names, c)
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}

func sortedKeys(m map[string]string) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

// cellFile is a scenario file read with its overrides.
type cellFile struct {
	path    string
	cell    string            // "" when the file names none
	knobs   map[string]string // by environment name: the file's values, each -set over them
	fromEnv []string          // KEY=value: the knobs the environment sets and the file and the overrides leave alone
}

// load reads a scenario file and applies the overrides to its values, as the cell binary does.
func load(path string, sets []string) (cellFile, error) {
	c := cellFile{path: path}
	b, err := os.ReadFile(path)
	if err != nil {
		return c, err
	}
	if c.knobs, err = scenario.Parse(string(b), path); err != nil {
		return c, err
	}
	if c.cell, err = scenario.Cell(string(b), path); err != nil {
		return c, err
	}
	for _, s := range sets {
		env, v, err := scenario.ParseSet(s)
		if err != nil {
			return c, err
		}
		c.knobs[env] = v
	}
	for _, k := range scenario.Knobs() {
		if _, set := c.knobs[k.Env]; set {
			continue
		}
		if v, ok := os.LookupEnv(k.Env); ok {
			c.fromEnv = append(c.fromEnv, k.Env+"="+v)
		}
	}
	return c, nil
}

// envLines writes a cell and its knobs as environment lines, which convert reads back: the cell as a comment, then
// KEY=value lines sorted by name.
func envLines(w io.Writer, cell string, knobs map[string]string) error {
	var b strings.Builder
	if cell != "" {
		fmt.Fprintf(&b, "# cell %s: %s\n", cell, scenario.Cells[cell])
	}
	for _, k := range sortedKeys(knobs) {
		if strings.ContainsAny(knobs[k], "\r\n") {
			return fmt.Errorf("%s: a value with a line break has no environment line", k)
		}
		fmt.Fprintf(&b, "%s=%s\n", k, knobs[k])
	}
	_, err := io.WriteString(w, b.String())
	return err
}
