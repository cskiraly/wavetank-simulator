package main

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// sharesUsage is shares' synopsis and what it prints.
const sharesUsage = `[-tiers TIER,...] [-p99] LOG...
       wavetank shares -table [-arm NAME] LOG... [-arm NAME LOG...]...

Reads the small cell's logs (what wavetank run, or the cell binary run with -test.v, printed; the research harness's
logs too) and prints the shares in time: for each reading, the pairs delivered by its kind's cutoff over the pairs it
counts. A reading is one line of a slot's report: the votes' "tier T (n)", a background kind's "kind K, tier T", and
"kind K, votes, tier T", the votes a tier holds through the aggregates it received whole. A slot's report starts at
its "=== slot N/M" line.

Without -table, it prints each reading slot by slot: the share in each log, in the order given, and over two logs or
more their range in percent; with -p99 the p99 from release instead of the share. -tiers keeps the readings of those
tiers only. A reading a log lacks in a slot prints as "-", and one with no pairs (0/0: a kind the slot does not send)
as "not sent", never as a share of 0. A last line gives the aggregates sent in each slot and log.

With -table, it prints the table of the post "Efficient networking for a post-quantum slot" (ethresear.ch topic
26514): the slowest tiers' least share in time, over every log of an arm and every slot, for the block at 50/25, the
payload at 100/50 and 50/25, the data columns at 50/25, the votes at 100/50, the votes in the aggregates at 50/25 and
the payload-timeliness votes at 50/25, one column an arm. -arm NAME starts an arm, whose logs follow it (without
-arm, one arm of every log). A tier is named by its link (down/up, from the log's "link tiers" line) and a row by
its kind's cutoff. A share is rounded half up from its counts to one decimal, and printed without the decimal when
the counts give a whole percent exactly: "100 %" and "0 %" are exact, and "100.0 %" is a share that rounds to it.

Exit status: 0, or 2 for an error.
`

// sharesTableRows is the post's table, row by row: its kind's name, the reading's label and the tier.
var sharesTableRows = []struct{ name, kind, tier string }{
	{"block", "kind block", "home"},
	{"payload", "kind payload", "mid"},
	{"payload", "kind payload", "home"},
	{"data columns", "kind columns", "home"},
	{"votes", "", "mid"},
	{"votes in the aggregates", "kind aggregates, votes", "home"},
	{"payload-timeliness votes", "kind ptc", "home"},
}

var (
	sharesPrefix = regexp.MustCompile(`^\s*\S+\.go:\d+:\s+`)
	sharesLabel  = regexp.MustCompile(`^((?:kind [a-z]+, (?:votes, )?)?tier ([a-z]+)( \(\d+\))?)[: ]`)
	sharesShare  = regexp.MustCompile(`by the cutoff (?:\(([^)]*)\) )?(\d+)/(\d+) \(`)
	sharesP99    = regexp.MustCompile(` p99 (\S+?)[ ;]`)
	sharesSlot   = regexp.MustCompile(`^=== slot (\d+)/\d+`)
	sharesSent   = regexp.MustCompile(`^kind aggregates, aggregators: (\d+) sent of \d+`)
	sharesTiers  = regexp.MustCompile(`^link tiers \(down/up\): (.*)`)
	sharesTier   = regexp.MustCompile(`([a-z]+) \d+ \(nodes [^)]*\) (\d+/\d+) Mbps`)
	sharesCutoff = regexp.MustCompile(`^(\d+(?:\.\d+)?)s after the slot's start$`)
)

// reading is one reading of a slot: the pairs delivered by the cutoff, the pairs counted, the p99 from release as
// printed, and the cutoff as printed ("" where the line gives none).
type reading struct {
	got, of int64
	p99     string
	cutoff  string
}

// shareLog is one log's readings: by slot (from 1) and label, each slot's aggregates sent (-1: no line), and each
// tier's link.
type shareLog struct {
	name  string
	slots map[int]map[string]reading
	sent  map[int]int
	links map[string]string
	order []string // the labels in the order the log first prints them
}

// readShareLog reads the readings of the log at path.
func readShareLog(path string) (*shareLog, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	l := &shareLog{name: path, slots: map[int]map[string]reading{}, sent: map[int]int{}, links: map[string]string{}}
	seen := map[string]bool{}
	slot := 0
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<24)
	for sc.Scan() {
		line := sharesPrefix.ReplaceAllString(sc.Text(), "")
		if m := sharesTiers.FindStringSubmatch(line); m != nil {
			for _, t := range sharesTier.FindAllStringSubmatch(m[1], -1) {
				l.links[t[1]] = t[2]
			}
			continue
		}
		if m := sharesSlot.FindStringSubmatch(line); m != nil {
			slot, _ = strconv.Atoi(m[1])
			l.slots[slot] = map[string]reading{}
			continue
		}
		if slot == 0 {
			continue
		}
		if m := sharesSent.FindStringSubmatch(line); m != nil {
			l.sent[slot], _ = strconv.Atoi(m[1])
			continue
		}
		m, s := sharesLabel.FindStringSubmatch(line), sharesShare.FindStringSubmatch(line)
		if m == nil || s == nil {
			continue
		}
		label := m[1]
		if m[3] != "" { // the votes' "tier T (n)"
			label = "tier " + m[2] + " (votes)"
		}
		if _, ok := l.slots[slot][label]; ok {
			continue // the first line of a label in a slot is its reading
		}
		r := reading{cutoff: s[1]}
		r.got, _ = strconv.ParseInt(s[2], 10, 64)
		r.of, _ = strconv.ParseInt(s[3], 10, 64)
		if p := sharesP99.FindStringSubmatch(line); p != nil {
			r.p99 = p[1]
		}
		l.slots[slot][label] = r
		if !seen[label] {
			seen[label] = true
			l.order = append(l.order, label)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if len(l.slots) == 0 {
		return nil, fmt.Errorf("%s: no slot's report (=== slot N/M)", path)
	}
	return l, nil
}

// pct is got/of in percent, rounded half up to one decimal, without the decimal when the counts give a whole
// percent exactly.
func pct(got, of int64) string {
	if (got*100)%of == 0 {
		return strconv.FormatInt(got*100/of, 10)
	}
	t := (got*2000 + of) / (2 * of) // tenths of a percent, half up
	return fmt.Sprintf("%d.%d", t/10, t%10)
}

// shares prints the shares in time of small-cell logs, or the post's table.
func shares(args []string, _ io.Reader, stdout, stderr io.Writer) int {
	usage := func() int {
		fmt.Fprintf(stderr, "usage: wavetank shares %s", sharesUsage)
		return 2
	}
	type arm struct {
		name  string
		paths []string
	}
	var (
		table, p99 bool
		tiers      []string
		arms       []arm
	)
	for i := 0; i < len(args); i++ {
		switch a := strings.TrimPrefix(args[i], "-"); {
		case a == "h" || a == "help" || a == "-help":
			fmt.Fprintf(stdout, "usage: wavetank shares %s", sharesUsage)
			return 0
		case a == "table" || a == "-table":
			table = true
		case a == "p99" || a == "-p99":
			p99 = true
		case a == "tiers" || a == "-tiers" || a == "arm" || a == "-arm":
			if i+1 == len(args) {
				return usage()
			}
			i++
			if strings.HasSuffix(a, "tiers") {
				tiers = strings.Split(args[i], ",")
			} else {
				arms = append(arms, arm{name: args[i]})
			}
		case strings.HasPrefix(args[i], "-"):
			fmt.Fprintf(stderr, "wavetank shares: no flag %s\n", args[i])
			return usage()
		default:
			if len(arms) == 0 {
				arms = append(arms, arm{})
			}
			arms[len(arms)-1].paths = append(arms[len(arms)-1].paths, args[i])
		}
	}
	if len(arms) == 0 || slices.ContainsFunc(arms, func(a arm) bool { return len(a.paths) == 0 }) ||
		(!table && (len(arms) > 1 || arms[0].name != "")) || (table && (p99 || tiers != nil)) {
		return usage()
	}
	logs := make([][]*shareLog, len(arms))
	for i, a := range arms {
		for _, p := range a.paths {
			l, err := readShareLog(p)
			if err != nil {
				fmt.Fprintln(stderr, "wavetank shares:", err)
				return 2
			}
			logs[i] = append(logs[i], l)
		}
	}
	if table {
		names := make([]string, len(arms))
		for i, a := range arms {
			names[i] = a.name
		}
		if err := sharesTable(stdout, names, logs); err != nil {
			fmt.Fprintln(stderr, "wavetank shares:", err)
			return 2
		}
		return 0
	}
	sharesBySlot(stdout, logs[0], tiers, p99)
	return 0
}

// slotsOf is the slots every log reports, in order.
func slotsOf(logs []*shareLog) []int {
	var out []int
	for s := range logs[0].slots {
		if !slices.ContainsFunc(logs, func(l *shareLog) bool { _, ok := l.slots[s]; return !ok }) {
			out = append(out, s)
		}
	}
	slices.Sort(out)
	return out
}

// sharesBySlot prints each reading of logs slot by slot (shares' form without -table).
func sharesBySlot(w io.Writer, logs []*shareLog, tiers []string, p99 bool) {
	fmt.Fprintln(w, "logs:")
	for i, l := range logs {
		fmt.Fprintf(w, "  [%d] %s\n", i+1, l.name)
	}
	var labels []string
	for _, l := range logs {
		for _, lab := range l.order {
			if !slices.Contains(labels, lab) {
				labels = append(labels, lab)
			}
		}
	}
	slots := slotsOf(logs)
	for _, lab := range labels {
		if tiers != nil && !slices.ContainsFunc(tiers, func(t string) bool {
			return strings.HasSuffix(lab, "tier "+t) || lab == "tier "+t+" (votes)"
		}) {
			continue
		}
		var row []string
		for _, s := range slots {
			var vals []string
			var lo, hi float64
			n := 0
			for _, l := range logs {
				r, ok := l.slots[s][lab]
				switch {
				case !ok:
					vals = append(vals, "-")
				case r.of == 0:
					vals = append(vals, "not sent")
				case p99:
					vals = append(vals, r.p99)
				default:
					v := float64(r.got) / float64(r.of)
					vals = append(vals, fmt.Sprintf("%.4f", v))
					if n == 0 || v < lo {
						lo = v
					}
					if n == 0 || v > hi {
						hi = v
					}
					n++
				}
			}
			cell := fmt.Sprintf("s%d %s", s, strings.Join(vals, "/"))
			if n > 1 {
				cell += fmt.Sprintf(" [%.1f-%.1f %%]", 100*lo, 100*hi)
			}
			row = append(row, cell)
		}
		fmt.Fprintf(w, "%-38s %s\n", lab, strings.Join(row, " | "))
	}
	var row []string
	for _, s := range slots {
		var vals []string
		for _, l := range logs {
			if n, ok := l.sent[s]; ok {
				vals = append(vals, strconv.Itoa(n))
			} else {
				vals = append(vals, "-")
			}
		}
		row = append(row, fmt.Sprintf("s%d %s", s, strings.Join(vals, "/")))
	}
	fmt.Fprintf(w, "%-38s %s\n", "aggregates sent", strings.Join(row, " | "))
}

// sharesTable prints the post's table: for each row, each arm's least share over its logs and their slots.
func sharesTable(w io.Writer, names []string, arms [][]*shareLog) error {
	first := arms[0][0]
	link := func(t string) (string, error) {
		if s := first.links[t]; s != "" {
			return s, nil
		}
		return "", fmt.Errorf("%s: no link for tier %s (its \"link tiers\" line)", first.name, t)
	}
	head := []string{"kind (cutoff)", "tier"}
	for i, n := range names {
		if n == "" {
			n = fmt.Sprintf("arm %d", i+1)
		}
		head = append(head, n)
	}
	fmt.Fprintf(w, "| %s |\n|%s\n", strings.Join(head, " | "), strings.Repeat("---|", len(head)))
	for _, row := range sharesTableRows {
		label := row.kind + ", tier " + row.tier
		cutLabel := label // the reading whose line gives the cutoff
		switch {
		case row.kind == "":
			label = "tier " + row.tier + " (votes)"
			cutLabel = label
		case strings.HasSuffix(row.kind, ", votes"):
			cutLabel = strings.TrimSuffix(row.kind, ", votes") + ", tier " + row.tier
		}
		cutoff, err := sharesRowCutoff(first, cutLabel)
		if err != nil {
			return err
		}
		tier, err := link(row.tier)
		if err != nil {
			return err
		}
		cells := []string{fmt.Sprintf("%s (%s)", row.name, cutoff), tier}
		for i, logs := range arms {
			var least *reading
			for _, l := range logs {
				for _, s := range slotsOf(logs) {
					r, ok := l.slots[s][label]
					if !ok {
						return fmt.Errorf("%s: slot %d has no reading %q", l.name, s, label)
					}
					if r.of == 0 {
						continue // a kind the slot does not send
					}
					if least == nil || r.got*least.of < least.got*r.of {
						least = &r
					}
				}
			}
			if least == nil {
				return fmt.Errorf("arm %s: no pairs in any slot for %q", names[i], label)
			}
			cells = append(cells, pct(least.got, least.of)+" %")
		}
		fmt.Fprintf(w, "| %s |\n", strings.Join(cells, " | "))
	}
	for i, logs := range arms {
		var per []string
		for _, l := range logs {
			var vals []string
			for _, s := range slotsOf(logs) {
				if n, ok := l.sent[s]; ok {
					vals = append(vals, strconv.Itoa(n))
				} else {
					vals = append(vals, "-")
				}
			}
			per = append(per, strings.Join(vals, " / "))
		}
		n := names[i]
		if n == "" {
			n = fmt.Sprintf("arm %d", i+1)
		}
		fmt.Fprintf(w, "\n%s: aggregates sent, slot by slot, each log: %s", n, strings.Join(per, "; "))
	}
	fmt.Fprintln(w)
	return nil
}

// sharesRowCutoff is the cutoff the first slot's reading label of l prints, as the post writes it ("3 s").
func sharesRowCutoff(l *shareLog, label string) (string, error) {
	for _, s := range slotsOf([]*shareLog{l}) {
		if r, ok := l.slots[s][label]; ok {
			m := sharesCutoff.FindStringSubmatch(r.cutoff)
			if m == nil {
				return "", fmt.Errorf("%s: reading %q gives no cutoff (%q)", l.name, label, r.cutoff)
			}
			return m[1] + " s", nil
		}
	}
	return "", fmt.Errorf("%s: no reading %q", l.name, label)
}
