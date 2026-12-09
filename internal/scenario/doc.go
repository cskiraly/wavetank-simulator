package scenario

import (
	"fmt"
	"io"
	"strings"
)

// WriteDoc writes docs/knobs.md: every knob, its kind, its default and what it does.
func WriteDoc(w io.Writer) error {
	var b strings.Builder
	b.WriteString(`# Knobs

This file is generated from the registry in ` + "`internal/scenario`" + `: do not edit it by hand. To write it again,
run ` + "`go test ./internal/scenario -run TestKnobsDoc -update`" + `.

A knob is set in the environment by its name, or in a scenario file (` + "`-scenario <file>`" + `) or with
` + "`-set key=value`" + ` by its key, the name in lower case. The precedence is the default, then the environment,
then the file, then ` + "`-set`" + `. A knob marked "environment only" is read before the flags are parsed, or by a
module that cannot import the registry, so only the environment sets it.

Kinds: text (read as it is), flag (set or not), int, ms (milliseconds), duration (milliseconds, with a duration
default), mbps (megabits a second), list (comma-separated), refused (no cell reads it: a cell that runs with it set
refuses to run). The default is the reading site's, as its source writes it.

`)
	fmt.Fprintf(&b, "%d knobs.\n\n", len(table))
	b.WriteString("| Name | Kind | Default | What it does |\n|---|---|---|---|\n")
	for _, k := range table {
		doc := k.Doc
		if doc == "" {
			doc = "(not documented yet)"
		}
		if k.EnvOnly {
			doc = "Environment only. " + doc
		}
		dflt := ""
		if k.Default != "" {
			dflt = "`" + k.Default + "`"
		}
		fmt.Fprintf(&b, "| `%s` | %s | %s | %s |\n", k.Env, k.Kind, dflt, strings.ReplaceAll(doc, "|", `\|`))
	}
	_, err := io.WriteString(w, b.String())
	return err
}
