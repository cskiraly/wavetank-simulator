package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"unicode"

	"github.com/cskiraly/wavetank-simulator/internal/scenario"
)

// modulePath is the module whose root run builds the cell binary in.
const modulePath = "github.com/cskiraly/wavetank-simulator"

// runCell runs a scenario file's cell and exits with the cell binary's status.
func runCell(args []string, _ io.Reader, stdout, stderr io.Writer) int {
	fs := newFlagSet("run", "[-bin PATH] [-n] [-set key=value]... FILE [-- TEST FLAGS]", stderr)
	bin := fs.String("bin", "", "the cell binary (go test -c ./internal/harness); when empty, it is built from the "+
		"module root above the working directory")
	dry := fs.Bool("n", false, "print the cell binary's command and run nothing")
	var sets setList
	fs.Var(&sets, "set", setUsage)
	pos, rest, status := parse(fs, args)
	if status >= 0 {
		return status
	}
	if len(pos) != 1 {
		fs.Usage()
		return 2
	}
	c, err := load(pos[0], sets)
	if err != nil {
		fmt.Fprintln(stderr, "wavetank run:", err)
		return 1
	}
	if c.cell == "" {
		fmt.Fprintf(stderr, "wavetank run: %s names no cell; add %s = one of %s\n", c.path, scenario.CellKey,
			cellNames())
		return 1
	}
	for _, kv := range c.fromEnv {
		fmt.Fprintf(stderr, "wavetank run: the environment sets %s, which the file leaves alone\n", kv)
	}
	cellArgs := []string{"-test.run", "^" + scenario.Cells[c.cell] + "$", "-test.v", "-scenario", c.path}
	for _, s := range sets {
		cellArgs = append(cellArgs, "-set", s)
	}
	cellArgs = append(cellArgs, rest...)
	if *dry {
		b := *bin
		if b == "" {
			b = "harness.test"
		}
		fmt.Fprintln(stdout, shellJoin(append([]string{b}, cellArgs...)))
		return 0
	}
	path := *bin
	if path == "" {
		wd, err := os.Getwd()
		if err != nil {
			fmt.Fprintln(stderr, "wavetank run:", err)
			return 1
		}
		root, err := moduleRoot(wd)
		if err != nil {
			fmt.Fprintln(stderr, "wavetank run:", err)
			return 1
		}
		dir, err := os.MkdirTemp("", "wavetank-")
		if err != nil {
			fmt.Fprintln(stderr, "wavetank run:", err)
			return 1
		}
		defer os.RemoveAll(dir)
		path = filepath.Join(dir, "harness.test")
		fmt.Fprintf(stderr, "wavetank run: building the cell binary in %s\n", root)
		build := exec.Command("go", "test", "-c", "-o", path, "./internal/harness")
		build.Dir, build.Stdout, build.Stderr = root, stderr, stderr
		if err := build.Run(); err != nil {
			fmt.Fprintln(stderr, "wavetank run: building the cell binary:", err)
			return 1
		}
	}
	cmd := exec.Command(path, cellArgs...)
	cmd.Stdout, cmd.Stderr = stdout, stderr
	err = cmd.Run()
	var exit *exec.ExitError
	switch {
	case err == nil:
		return 0
	case errors.As(err, &exit) && exit.ExitCode() >= 0:
		return exit.ExitCode()
	default:
		fmt.Fprintln(stderr, "wavetank run:", err)
		return 1
	}
}

// moduleRoot returns the directory of the first go.mod at or above dir, which must be Wavetank's.
func moduleRoot(dir string) (string, error) {
	for d := dir; ; {
		f, err := os.Open(filepath.Join(d, "go.mod"))
		if err == nil {
			mod := ""
			sc := bufio.NewScanner(f)
			for sc.Scan() {
				if m, ok := strings.CutPrefix(strings.TrimSpace(sc.Text()), "module "); ok {
					mod = strings.Trim(strings.TrimSpace(m), `"`)
					break
				}
			}
			f.Close()
			if mod != modulePath {
				return "", fmt.Errorf("%s is module %q, not %s: run inside Wavetank's module, or give -bin", d, mod,
					modulePath)
			}
			return d, nil
		}
		up := filepath.Dir(d)
		if up == d {
			return "", fmt.Errorf("no go.mod at or above %s: run inside Wavetank's module, or give -bin", dir)
		}
		d = up
	}
}

// shellJoin writes a command as a shell reads it back, quoting the words that need it.
func shellJoin(words []string) string {
	q := make([]string, len(words))
	for i, w := range words {
		plain := w != "" && strings.IndexFunc(w, func(r rune) bool {
			return !unicode.IsLetter(r) && !unicode.IsDigit(r) && !strings.ContainsRune("-_./=:,+@%", r)
		}) < 0
		if plain {
			q[i] = w
		} else {
			q[i] = "'" + strings.ReplaceAll(w, "'", `'\''`) + "'"
		}
	}
	return strings.Join(q, " ")
}
