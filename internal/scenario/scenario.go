// Package scenario declares every knob a cell reads, once, and gives the cells their values from three places: the
// environment, a scenario file and -set overrides on the command line.
//
// A knob is named by its environment name (SEGMENT_MESH_SIZES). In a scenario file and in -set its key is that name
// in lower case (segment_mesh_sizes). The precedence is the reading site's own default, then the environment, then
// the file, then -set. The value a knob gets is the environment's text in every case, which the reading site parses
// as it always has: a string in the file is taken as it is, an integer or a float is written in decimal, and -set's
// value is taken as it is.
//
// A scenario file is flat TOML: one key = value per line, with comments. It is read in strict mode: a key the
// registry does not declare, a knob only the environment can set (EnvOnly), a table, an array, a boolean or a date
// is an error. One key is not a knob: cell (CellKey) names the cell the file is for, one of Cells' keys. The test
// binary checks it and sets no knob with it: it keeps it for its test TestCell, which runs that cell (CellInForce).
//
// While the overrides are empty, Getenv, LookupEnv and Environ return what os.Getenv, os.LookupEnv and os.Environ
// return.
package scenario

import (
	"flag"
	"fmt"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/BurntSushi/toml"
)

// Knob is one setting a cell reads.
type Knob struct {
	// Env is its environment name. Its key in a scenario file and in -set is the same in lower case.
	Env string
	// Kind says how the reading site parses the text: "text", "flag" (set or not), "int", "ms" (milliseconds),
	// "duration" (milliseconds, with a duration default), "mbps", "list", or "refused" (no site reads it: a cell
	// that runs with it set refuses to run).
	Kind string
	// Default is the reading site's default, as its source writes it; empty when the source gives none.
	Default string
	// Doc is one line on what it does; empty while it is not written yet.
	Doc string
	// EnvOnly knobs are read before the flags are parsed (in a package's init) or by a module that cannot import
	// this package: only the environment sets them.
	EnvOnly bool
}

// Key is the knob's name in a scenario file and in -set.
func (k Knob) Key() string { return strings.ToLower(k.Env) }

var byEnv, byKey = index(table)

func index(t []Knob) (map[string]Knob, map[string]Knob) {
	e, k := make(map[string]Knob, len(t)), make(map[string]Knob, len(t))
	for i, x := range t {
		if i > 0 && t[i-1].Env >= x.Env {
			panic(fmt.Sprintf("scenario: the table is not sorted by name, or names %s twice", x.Env))
		}
		e[x.Env], k[x.Key()] = x, x
	}
	return e, k
}

// Knobs returns every knob, sorted by name.
func Knobs() []Knob { return append([]Knob(nil), table...) }

// Lookup returns the knob of an environment name.
func Lookup(env string) (Knob, bool) {
	k, ok := byEnv[env]
	return k, ok
}

var (
	mu          sync.RWMutex
	overrides   = map[string]string{} // by environment name
	cellInForce string                // the cell the file in force names, "" when none
)

// LookupEnv returns a knob's value and whether it is set: the override if the file or -set gives one, else the
// environment's.
func LookupEnv(env string) (string, bool) {
	mu.RLock()
	v, ok := overrides[env]
	mu.RUnlock()
	if ok {
		return v, true
	}
	return os.LookupEnv(env)
}

// Getenv returns a knob's value, empty when it is unset.
func Getenv(env string) string {
	v, _ := LookupEnv(env)
	return v
}

// Millis reads a knob as a count of milliseconds, or returns def when it is unset or not a whole number.
func Millis(name string, def time.Duration) time.Duration {
	v := Getenv(name)
	if v == "" {
		return def
	}
	ms, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return time.Duration(ms) * time.Millisecond
}

// Environ returns the environment as os.Environ does, with each override in place of the environment's entry, or
// added after the environment when it has none.
func Environ() []string {
	env := os.Environ()
	mu.RLock()
	defer mu.RUnlock()
	if len(overrides) == 0 {
		return env
	}
	done := make(map[string]bool, len(overrides))
	for i, kv := range env {
		k, _, _ := strings.Cut(kv, "=")
		if v, ok := overrides[k]; ok {
			env[i] = k + "=" + v
			done[k] = true
		}
	}
	for _, k := range sortedKeys(overrides) {
		if !done[k] {
			env = append(env, k+"="+overrides[k])
		}
	}
	return env
}

func sortedKeys(m map[string]string) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

// knobOfKey returns the knob a file's or -set's key names, or an error naming why it cannot be set there.
func knobOfKey(key string) (Knob, error) {
	k, ok := byKey[key]
	if !ok {
		if _, isEnv := byEnv[key]; isEnv {
			return Knob{}, fmt.Errorf("%q: write the key in lower case, %q", key, strings.ToLower(key))
		}
		return Knob{}, fmt.Errorf("%q: no such knob", key)
	}
	if k.EnvOnly {
		return Knob{}, fmt.Errorf("%q: %s is set by the environment only", key, k.Env)
	}
	return k, nil
}

// CellKey is the one key of a scenario file that is not a knob: it names the cell the file is for.
const CellKey = "cell"

// Cells maps each value CellKey takes to the cell binary's own test of that cell, which runs it under the
// environment's knobs; the binary's TestCell runs any of them by a scenario file's CellKey.
var Cells = map[string]string{
	"payload": "TestQ6RealisticMesh", // payloads diffused through one network, by the arm the knobs choose
	"small":   "TestSmallMessages",   // slots of small messages (aggregates, votes, columns) on one network
}

// cellOf checks a file's cell value and returns it.
func cellOf(v any) (string, error) {
	s, ok := v.(string)
	if !ok {
		return "", fmt.Errorf("%q: a %T; want a string, one of %s", CellKey, v, strings.Join(sortedKeys(Cells), ", "))
	}
	if _, ok := Cells[s]; !ok {
		return "", fmt.Errorf("%q: %q is no cell; want one of %s", CellKey, s, strings.Join(sortedKeys(Cells), ", "))
	}
	return s, nil
}

// FileCell returns the cell a scenario file names with CellKey, or "" when it names none.
func FileCell(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return Cell(string(b), path)
}

// Cell returns the cell a scenario file's text names with CellKey, or "" when it names none; name is the file's name
// for the errors.
func Cell(text, name string) (string, error) {
	raw := map[string]any{}
	if _, err := toml.Decode(text, &raw); err != nil {
		return "", fmt.Errorf("%s: %w", name, err)
	}
	v, ok := raw[CellKey]
	if !ok {
		return "", nil
	}
	c, err := cellOf(v)
	if err != nil {
		return "", fmt.Errorf("%s: %w", name, err)
	}
	return c, nil
}

// ParseFile reads a scenario file into knob values, by environment name.
func ParseFile(path string) (map[string]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(string(b), path)
}

// Parse reads a scenario file's text into knob values, by environment name; name is the file's name for the errors.
func Parse(text, name string) (map[string]string, error) {
	raw := map[string]any{}
	if _, err := toml.Decode(text, &raw); err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	out := make(map[string]string, len(raw))
	var errs []string
	keys := make([]string, 0, len(raw))
	for k := range raw {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, key := range keys {
		if key == CellKey {
			if _, err := cellOf(raw[key]); err != nil {
				errs = append(errs, err.Error())
			}
			continue
		}
		k, err := knobOfKey(key)
		if err != nil {
			errs = append(errs, err.Error())
			continue
		}
		v, err := envText(raw[key])
		if err != nil {
			errs = append(errs, fmt.Sprintf("%q: %v", key, err))
			continue
		}
		out[k.Env] = v
	}
	if len(errs) > 0 {
		return nil, fmt.Errorf("%s: %s", name, strings.Join(errs, "; "))
	}
	return out, nil
}

// envText writes a file's value as the environment's text.
func envText(v any) (string, error) {
	switch x := v.(type) {
	case string:
		return x, nil
	case int64:
		return strconv.FormatInt(x, 10), nil
	case float64:
		if math.IsInf(x, 0) || math.IsNaN(x) {
			return "", fmt.Errorf("%v is not a number a knob takes", x)
		}
		return strconv.FormatFloat(x, 'f', -1, 64), nil
	case bool:
		return "", fmt.Errorf("a boolean: write the environment's text as a string (\"1\" to set a flag)")
	default:
		return "", fmt.Errorf("a %T: a knob takes a string, an integer or a float", v)
	}
}

// ParseSet reads one -set override, key=value, into the knob's environment name and its value.
func ParseSet(s string) (string, string, error) {
	key, v, ok := strings.Cut(s, "=")
	if !ok {
		return "", "", fmt.Errorf("-set %q: want key=value", s)
	}
	k, err := knobOfKey(key)
	if err != nil {
		return "", "", fmt.Errorf("-set %w", err)
	}
	return k.Env, v, nil
}

// Apply makes the overrides the file's values (none when file is empty) with each -set override after them, in
// place of any overrides before.
func Apply(file string, sets []string) error {
	next, nextCell := map[string]string{}, ""
	if file != "" {
		vs, err := ParseFile(file)
		if err != nil {
			return err
		}
		next = vs
		if nextCell, err = FileCell(file); err != nil {
			return err
		}
	}
	for _, s := range sets {
		env, v, err := ParseSet(s)
		if err != nil {
			return err
		}
		next[env] = v
	}
	mu.Lock()
	overrides, cellInForce = next, nextCell
	mu.Unlock()
	return nil
}

// CellInForce returns the cell the scenario file in force names with CellKey, or "" when none does (no file, or a
// file that names no cell).
func CellInForce() string {
	mu.RLock()
	defer mu.RUnlock()
	return cellInForce
}

// Overrides returns the overrides in force, as KEY=value lines sorted by name.
func Overrides() []string {
	mu.RLock()
	defer mu.RUnlock()
	out := make([]string, 0, len(overrides))
	for _, k := range sortedKeys(overrides) {
		out = append(out, k+"="+overrides[k])
	}
	return out
}

type setFlags []string

func (s *setFlags) String() string     { return strings.Join(*s, " ") }
func (s *setFlags) Set(v string) error { *s = append(*s, v); return nil }

// Main is a test binary's TestMain: it adds the flags -scenario (a scenario file) and -set (key=value, repeated) to
// the command line's, parses them, applies them, and runs the tests. A bad file or override exits with status 2
// before any test runs.
func Main(m interface{ Run() int }) int {
	file := flag.String("scenario", "", "a scenario file: flat TOML, one knob a line (internal/scenario)")
	var sets setFlags
	flag.Var(&sets, "set", "a knob's value, key=value, over the scenario file's (repeatable)")
	flag.Parse()
	if err := Apply(*file, sets); err != nil {
		fmt.Fprintln(os.Stderr, "scenario:", err)
		return 2
	}
	return m.Run()
}
