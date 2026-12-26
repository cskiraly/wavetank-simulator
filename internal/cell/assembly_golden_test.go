// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell_test

// The payload cell's assembly on fixed inputs: the Reed-Solomon code's knob, the group shapes, the arm builders, the
// cell as cell.ConfigFromEnv reads it from sixteen environments (the defaults, and each of its knobs at least once)
// with its builders' outputs for messages 1 and 2, the variant built for each arm (its push degrees, wire form and the
// state the driver reads), the pair cell's knobs, arm, counting rule and line, the stop-pull gate, the per-segment
// spread and the first-hop line on fixed tracers, the warm-up's size and rates, the mesh spread, the publisher's
// omissions, and the old fork's knob list. The refusals and the lines the pieces log go through a child test binary
// (TestAssemblyGoldenChild), since a refusing piece stops its test: the golden keeps each message without its file:line,
// which the move changes. What needs a running network (setup, settle, the warm-up's connections, watch, publish,
// cell.RunLineAtLatency) is left to the smoke cells.
//
// go test -run '^TestAssemblyGolden$' ./internal/cell -update-goldens writes the file afresh.

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/consensus"
	"github.com/cskiraly/wavetank-simulator/internal/golden"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	"github.com/libp2p/go-libp2p/core/peer"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
)

// assemblyArm is an arm's name, counts and digest, and whether its known map indexes every message.
func assemblyArm(a cell.WireArm) string {
	off := 0
	for i, m := range a.Msgs {
		if j, ok := a.Known[trace.DigestOf(m)]; !ok || j != i {
			off++
		}
	}
	return fmt.Sprintf("%q: %d messages, need %d (completes at %d), total %d, max %d, known %d (%d off their index), digest %s",
		a.Name, len(a.Msgs), a.Need, a.CompleteAt(), a.Total, a.Max, len(a.Known), off, dasGoldenDigest(a.Msgs...))
}

// assemblyClear unsets every SEGMENT_ and SMSG_ variable of the environment and the names given; the test restores
// them when it ends.
func assemblyClear(t *testing.T, names []string) {
	t.Helper()
	for _, kv := range scenario.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(k, "SEGMENT_") || strings.HasPrefix(k, "SMSG_") {
			names = append(names, k)
		}
	}
	seen := map[string]bool{}
	for _, k := range names {
		if seen[k] {
			continue
		}
		seen[k] = true
		t.Setenv(k, "")
		if err := os.Unsetenv(k); err != nil {
			t.Fatal(err)
		}
	}
}

// assemblyNames is the knob names of an environment's KEY=VALUE pairs.
func assemblyNames(env []string) []string {
	var out []string
	for _, kv := range env {
		k, _, _ := strings.Cut(kv, "=")
		out = append(out, k)
	}
	return out
}

// assemblyWith runs f with the KEY=VALUE pairs of env set, and unsets them after.
func assemblyWith(t *testing.T, env []string, f func()) {
	t.Helper()
	for _, kv := range env {
		k, v, _ := strings.Cut(kv, "=")
		if err := os.Setenv(k, v); err != nil {
			t.Fatal(err)
		}
	}
	defer func() {
		for _, k := range assemblyNames(env) {
			if err := os.Unsetenv(k); err != nil {
				t.Fatal(err)
			}
		}
	}()
	f()
}

// assemblyEnvName is an environment's line in the golden.
func assemblyEnvName(env []string) string {
	if len(env) == 0 {
		return "defaults"
	}
	return strings.Join(env, " ")
}

// assemblyPair is a pair state's fields.
func assemblyPair(p *cell.Pair) string {
	if p == nil {
		return "nil"
	}
	root := "nil"
	if r := p.RootB.Load(); r != nil {
		root = fmt.Sprintf("%x", *r)
	}
	return fmt.Sprintf("mode %s, prio %v, grants %v, pull only %v, source only %v, window first %v, release %d, uep %d, ka %d, "+
		"k %d, split %d, need %d, root b %s, at %d/%d, at sys nil %v",
		p.Mode, p.Prio, p.Grants, p.PullOnly, p.SourceOnly, p.WindowFirst, p.Release, p.Uep, p.Ka, p.K, p.Split, p.Need,
		root, len(p.At[0]), len(p.At[1]), p.AtSys == nil)
}

// assemblyCellEnvs are the environments cell.ConfigFromEnv reads: the defaults, then each of its knobs (with what it
// needs to act) once.
var assemblyCellEnvs = [][]string{
	nil,
	{"SEGMENT_ARMS=phase"},
	{"SEGMENT_ARMS=whole, phase"},
	{"SEGMENT_A_PHASE_R=0"},
	{"SEGMENT_STOP_PULL=1", "SEGMENT_STRUCTURED_IDS=1"},
	{"SEGMENT_A_PHASE_R_FAST=4"},
	{"SEGMENT_A_PHASE_R_FAST=4", "SEGMENT_A_PHASE_R_FAST_MBPS=100"},
	{"SEGMENT_PAYLOAD_BYTES=200000"},
	{"SEGMENT_ARMS=phase", "SEGMENT_COMPRESS_FIRST=1"},
	{"SEGMENT_WARMUP=1"},
	{"SEGMENT_ARMS=phase", "SEGMENT_FIXED_COUNT=8"},
	{"SEGMENT_FIXED_COUNT=8"},
	{"SEGMENT_ARMS=phase", "SEGMENT_PARITY=4"},
	{"SEGMENT_ARMS=phase", "SEGMENT_FIXED_COUNT=8", "SEGMENT_PARITY=16", "SEGMENT_RS_CODE=leo8"},
	{"SEGMENT_ARMS=phase", "SEGMENT_SIZE_BYTES=100000"},
	{"SEGMENT_WARMUP=1", "SEGMENT_STRUCTURED_IDS=1"},
}

// assemblyVariantCase is a variant built from an environment for one arm.
type assemblyVariantCase struct {
	env       []string
	arm       string
	fastNode0 bool
}

// assemblyVariantCases cover PushDegree's branches (off the phase arm, the phase degree, the fast relays with and
// without node 0, the regime rule) and the pair cell's three modes.
var assemblyVariantCases = []assemblyVariantCase{
	{nil, "whole", false},
	{[]string{"SEGMENT_ARMS=phase"}, "phase", false},
	{[]string{"SEGMENT_ARMS=phase", "SEGMENT_A_PHASE_R=3", "SEGMENT_A_PHASE_R_FAST=5", "SEGMENT_DATACENTER_PCT=25",
		"SEGMENT_BUILDER_UP_MBPS=1000"}, "phase", false},
	{[]string{"SEGMENT_ARMS=phase", "SEGMENT_A_PHASE_R=3", "SEGMENT_A_PHASE_R_FAST=5", "SEGMENT_DATACENTER_PCT=25",
		"SEGMENT_BUILDER_UP_MBPS=1000"}, "phase", true},
	{[]string{"SEGMENT_ARMS=phase", "SEGMENT_A_REGIME_RULE=1", "SEGMENT_PAYLOAD_BYTES=200000", "SEGMENT_DATACENTER_PCT=20",
		"SEGMENT_SLOW_PCT=30"}, "phase", false},
	{[]string{"SEGMENT_ARMS=phase", "SEGMENT_FIXED_COUNT=8", "SEGMENT_PARITY=2"}, "phase", false},
	{[]string{"SEGMENT_WARMUP=1"}, "whole", false},
	{[]string{"SEGMENT_ARMS=phase", "SEGMENT_WARMUP=1"}, "phase", false},
	{[]string{"SEGMENT_PAIR=one"}, "whole", false},
	{[]string{"SEGMENT_ARMS=phase", "SEGMENT_PAIR=one", "SEGMENT_FIXED_COUNT=4", "SEGMENT_PARITY=2"}, "phase", false},
	{[]string{"SEGMENT_ARMS=phase", "SEGMENT_STRUCTURED_IDS=1", "SEGMENT_PAIR=topics", "SEGMENT_FIXED_COUNT=4"}, "phase", false},
	{[]string{"SEGMENT_ARMS=phase", "SEGMENT_PAIR=joint", "SEGMENT_FIXED_COUNT=4", "SEGMENT_PARITY=2", "SEGMENT_PAIR_UEP=2",
		"SEGMENT_PAIR_ORDER=window"}, "phase", false},
	{[]string{"SEGMENT_ARMS=phase", "SEGMENT_PAIR=joint", "SEGMENT_FIXED_COUNT=4", "SEGMENT_PARITY=2", "SEGMENT_COMPRESS_FIRST=1"},
		"phase", false},
}

// assemblyPairEnvs are the environments cell.PairFromEnv reads.
var assemblyPairEnvs = [][]string{
	nil,
	{"SEGMENT_PAIR=one"},
	{"SEGMENT_PAIR=topics"},
	{"SEGMENT_PAIR=joint"},
	{"SEGMENT_PAIR=joint", "SEGMENT_PAIR_UEP=3"},
	{"SEGMENT_PAIR=joint", "SEGMENT_PAIR_ORDER=window"},
}

// assemblyChildCase is one piece a child test binary runs, under the KEY=VALUE pairs of env.
type assemblyChildCase struct {
	piece string
	env   []string
}

// assemblyChildCases are the pieces' refusals and log lines.
var assemblyChildCases = []assemblyChildCase{
	{"cell", nil},
	{"cell", []string{"SEGMENT_ARMS=segmented"}},
	{"cell", []string{"SEGMENT_ARMS=whole,bogus"}},
	{"refuse", []string{"SEGMENT_WHOLE_PHASE_R=2"}},
	{"refuse", []string{"SEGMENT_OVERLAP=1"}},
	{"cell", []string{"SEGMENT_HOSE=1"}},
	{"cell", []string{"SEGMENT_ARMS=phase", "SEGMENT_HOSE=1"}},
	{"cell", []string{"SEGMENT_A_PHASE_R=-1"}},
	{"cell", []string{"SEGMENT_STOP_PULL=1"}},
	{"cell", []string{"SEGMENT_A_PHASE_R_FAST=0"}},
	{"cell", []string{"SEGMENT_A_PHASE_R_FAST=3", "SEGMENT_A_PHASE_R_FAST_MBPS=fast"}},
	{"cell", []string{"SEGMENT_PAYLOAD_BYTES=0"}},
	{"cell", []string{"SEGMENT_ARMS=phase", "SEGMENT_FIXED_COUNT=0"}},
	{"cell", []string{"SEGMENT_ARMS=phase", "SEGMENT_PARITY=0"}},
	{"cell", []string{"SEGMENT_ARMS=phase", "SEGMENT_SIZE_BYTES=0"}},
	{"cell", []string{"SEGMENT_RS_CODE=leo16"}},
	{"cell", []string{"SEGMENT_ARMS=phase", "SEGMENT_PARITY=2", "SEGMENT_RS_CODE=leo8"}},
	{"cell", []string{"SEGMENT_ARMS=phase", "SEGMENT_PARITY=32", "SEGMENT_RS_CODE=leo8"}},
	{"rscode", []string{"SEGMENT_RS_CODE=leo9"}},
	{"pair", []string{"SEGMENT_PAIR=two"}},
	{"pair", []string{"SEGMENT_PAIR_PRIO=1"}},
	{"pair", []string{"SEGMENT_PAIR=one", "SEGMENT_WARMUP=1"}},
	{"pair", []string{"SEGMENT_PAIR=one", "SEGMENT_PAIR_UEP=1"}},
	{"pair", []string{"SEGMENT_PAIR=joint", "SEGMENT_PAIR_UEP=0"}},
	{"pair", []string{"SEGMENT_PAIR=one", "SEGMENT_PAIR_ORDER=window"}},
	{"pair", []string{"SEGMENT_PAIR=joint", "SEGMENT_PAIR_ORDER=first"}},
	{"variant/phase", []string{"SEGMENT_ARMS=phase", "SEGMENT_PAIR=joint"}},
	{"variant/phase", []string{"SEGMENT_ARMS=phase", "SEGMENT_PAIR=joint", "SEGMENT_FIXED_COUNT=4", "SEGMENT_PARITY=1",
		"SEGMENT_PAIR_UEP=3"}},
	{"variant/phase", []string{"SEGMENT_ARMS=phase", "SEGMENT_PAIR=joint", "SEGMENT_FIXED_COUNT=4", "SEGMENT_PARITY=1",
		"SEGMENT_PAIR_UEP=2"}},
	{"variant/phase", []string{"SEGMENT_ARMS=phase", "SEGMENT_A_PHASE_R_FAST=5", "SEGMENT_DATACENTER_PCT=25"}},
	{"variant/whole", []string{"SEGMENT_PAIR=one"}},
	// Gossipsub-Plus on the whole arm: the research's settings, the pace alone, and a park without the discipline.
	{"variant/whole", []string{"SEGMENT_IWANT_DISCIPLINE_MS=200", "SEGMENT_OFFER_TABLE=1", "SEGMENT_OFFER_REFUSALS=1",
		"SEGMENT_OFFER_PER_PEER=18448", "SEGMENT_IHAVE_PARK=1", "SEGMENT_IHAVE_PARK_K=1", "SEGMENT_IHAVE_PARK_PROMISE_MS=400",
		"SEGMENT_IHAVE_PARK_TTL_MS=30000", "SEGMENT_GOSSIP_PACE=16"}},
	{"variant/whole", []string{"SEGMENT_GOSSIP_PACE=16"}},
	{"variant/whole", []string{"SEGMENT_IHAVE_PARK=1"}},
	{"shaped", nil},
	{"warmup", []string{"SEGMENT_WARMUP_BYTES=-1"}},
	{"failpublish", []string{"SEGMENT_FAIL_PUBLISH_WITHHOLD=3"}},
	{"failpublish", []string{"SEGMENT_FAIL_PUBLISH_WITHHOLD=10"}},
	{"srcperpeer", nil},
}

// assemblyChildEnv names the piece a child test binary runs (TestAssemblyGoldenChild).
const assemblyChildEnv = "WAVETANK_ASSEMBLY_GOLDEN_CHILD"

// The variant's operating point in the golden: n nodes at the mesh rate and one-way delay.
const (
	assemblyN      = 20
	assemblyRate   = 50 * simlibp2p.OneMbps
	assemblyOneWay = 25 * time.Millisecond
)

// TestAssemblyGoldenChild runs one piece of the assembly under the knobs of its environment, for TestAssemblyGolden,
// which reads the lines it logs and whether it failed. Any other run skips it.
func TestAssemblyGoldenChild(t *testing.T) {
	piece := scenario.Getenv(assemblyChildEnv)
	if piece == "" {
		t.Skip("TestAssemblyGolden runs it")
	}
	switch piece {
	case "cell":
		cell.ConfigFromEnv(t)
	case "variant/whole", "variant/phase":
		c := cell.ConfigFromEnv(t)
		c.Variant(t, strings.TrimPrefix(piece, "variant/"), assemblyRate, assemblyOneWay, assemblyN)
	case "refuse":
		cell.RefuseOldForkKnobs(t)
	case "rscode":
		cell.RSCodeFromEnv(t)
	case "pair":
		cell.PairFromEnv(t)
	case "shaped":
		cell.ShapedArm(t, cell.DeterministicPayload(10), 5, cell.GroupShape{K: 16}, false)
	case "warmup":
		cell.WarmupBytes(t)
	case "failpublish":
		cell.FailPublishOmitLogged(t, 10)
	case "srcperpeer":
		cell.SrcPerPeerOmitLogged(t, 10, 4)
	default:
		t.Fatalf("unknown piece %q", piece)
	}
}

// assemblyLogLine is a line a test logs in a -test.v run, with its file:line.
var assemblyLogLine = regexp.MustCompile(`^    \S+\.go:\d+: (.*)$`)

// assemblyChild runs one piece in a child test binary and gives whether it passed and the lines it logged, without
// their file:line.
func assemblyChild(t *testing.T, c assemblyChildCase) (bool, []string) {
	t.Helper()
	var env []string
	for _, kv := range scenario.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(k, "SEGMENT_") || strings.HasPrefix(k, "SMSG_") || k == assemblyChildEnv {
			continue
		}
		env = append(env, kv)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestAssemblyGoldenChild$", "-test.v", "-test.count=1")
	cmd.Env = append(append(env, assemblyChildEnv+"="+c.piece), c.env...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) {
			t.Fatalf("child %s %v: %v", c.piece, c.env, err)
		}
	}
	if !strings.Contains(string(out), "--- PASS: TestAssemblyGoldenChild") && !strings.Contains(string(out), "--- FAIL: TestAssemblyGoldenChild") {
		t.Fatalf("child %s %v did not run:\n%s", c.piece, c.env, out)
	}
	var lines []string
	for _, l := range strings.Split(string(out), "\n") {
		if m := assemblyLogLine.FindStringSubmatch(l); m != nil {
			lines = append(lines, m[1])
		} else if rest, ok := strings.CutPrefix(l, "        "); ok && len(lines) > 0 {
			lines[len(lines)-1] += " / " + rest
		}
	}
	return err == nil, lines
}

// assemblyBits writes each bool as 1 or 0.
func assemblyBits(bs []bool) string {
	var s strings.Builder
	for _, b := range bs {
		if b {
			s.WriteByte('1')
		} else {
			s.WriteByte('0')
		}
	}
	return s.String()
}

// assemblyMs writes durations in milliseconds.
func assemblyMs(ds []time.Duration) string {
	var out []string
	for _, d := range ds {
		out = append(out, strconv.FormatInt(d.Milliseconds(), 10))
	}
	return "[" + strings.Join(out, " ") + "]"
}

// assemblyKeys is a set's members in order.
func assemblyKeys[K int | string](m map[K]bool) []K {
	var out []K
	for k, v := range m {
		if v {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}

// assemblyFloat is a float's shortest exact form.
func assemblyFloat(x float64) string { return strconv.FormatFloat(x, 'g', -1, 64) }

// TestAssemblyGolden pins the payload cell's assembly on fixed inputs (the file's head says which).
func TestAssemblyGolden(t *testing.T) {
	var names []string
	for _, envs := range [][][]string{assemblyCellEnvs, assemblyPairEnvs} {
		for _, env := range envs {
			names = append(names, assemblyNames(env)...)
		}
	}
	for _, c := range assemblyVariantCases {
		names = append(names, assemblyNames(c.env)...)
	}
	names = append(names, "SEGMENT_RS_CODE", "SEGMENT_STRUCTURED_IDS", "SEGMENT_WARMUP_BYTES", "SEGMENT_FAIL_PUBLISH_WITHHOLD",
		"SEGMENT_SEED", "SEGMENT_STRICT", "SEGMENT_SEACASTGO_PAYLOAD", "SEGMENT_DAS", "SEGMENT_TIERS")
	assemblyClear(t, names)
	var b strings.Builder

	// The Reed-Solomon code's knob.
	fmt.Fprintln(&b, "# rsCodeFromEnv")
	for _, v := range []string{"", "gf8", "leo16", "leo8"} {
		assemblyWith(t, []string{"SEGMENT_RS_CODE=" + v}, func() {
			code, name := cell.RSCodeFromEnv(t)
			fmt.Fprintf(&b, "%q: version %d, name %s\n", v, code, name)
		})
	}

	// The group shapes and the arm builders on fixed payloads.
	fmt.Fprintln(&b, "# groupShape")
	for _, s := range []cell.GroupShape{{K: 4, Parity: 0}, {K: 8, Parity: 2}, {K: 1, Parity: 0}} {
		fmt.Fprintf(&b, "%d %d: %s\n", s.K, s.Parity, s)
	}
	fmt.Fprintln(&b, "# the arm builders")
	payload := network.MainnetLikePayload(40000, 3)
	fmt.Fprintf(&b, "payload: %d B, digest %s; deterministic payload 5000 B, digest %s\n", len(payload), dasGoldenDigest(payload),
		dasGoldenDigest(cell.DeterministicPayload(5000)))
	slot := consensus.Slot(7)
	fmt.Fprintf(&b, "whole: %s\n", assemblyArm(cell.WholeArm(t, payload)))
	for _, ids := range []string{"", "1"} {
		assemblyWith(t, []string{"SEGMENT_STRUCTURED_IDS=" + ids}, func() {
			fmt.Fprintf(&b, "structured ids %q\n", ids)
			fmt.Fprintf(&b, "  segmented 8192: %s\n", assemblyArm(cell.SegmentedArm(t, payload, 8192, slot)))
			fmt.Fprintf(&b, "  coded 8192+3: %s\n", assemblyArm(cell.CodedArm(t, payload, 8192, 3, slot)))
		})
	}
	for _, prefix := range []bool{false, true} {
		fmt.Fprintf(&b, "prefix %v\n", prefix)
		fmt.Fprintf(&b, "  segmented 10000: %s\n", assemblyArm(cell.SegmentedArmPrefixed(t, payload, 10000, slot, prefix)))
		for _, code := range []string{"gf8", "leo8", "leo16"} {
			assemblyWith(t, []string{"SEGMENT_RS_CODE=" + code}, func() {
				fmt.Fprintf(&b, "  coded 10000+4 %s: %s\n", code, assemblyArm(cell.CodedArmPrefixed(t, payload, 10000, 4, slot, prefix)))
			})
		}
		for _, s := range []cell.GroupShape{{K: 5, Parity: 0}, {K: 5, Parity: 2}, {K: 1, Parity: 0}} {
			fmt.Fprintf(&b, "  shaped %s: %s\n", s, assemblyArm(cell.ShapedArm(t, payload, slot+2, s, prefix)))
		}
	}

	// The cell as the environment describes it.
	fmt.Fprintln(&b, "# q6CellFromEnv")
	small := cell.DeterministicPayload(3001)
	for _, env := range assemblyCellEnvs {
		assemblyWith(t, env, func() {
			c := cell.ConfigFromEnv(t)
			fmt.Fprintf(&b, "## %s\n", assemblyEnvName(env))
			fmt.Fprintf(&b, "arms %q, phase r %d, fast r %d at %d Mbps, payload %d B, unit %d, stop-pull %v, pair %s, das nil %v\n",
				c.Arms, c.PhaseR, c.PhaseRFast, c.PhaseRFastMbps, c.PayloadLen, c.Unit, c.StopPull, assemblyPair(c.Pair), c.Das == nil)
			fmt.Fprintf(&b, "whole: %s\nsegs: %s\nwarm whole: %s\nwarm segs: %s\n", assemblyArm(c.Whole), assemblyArm(c.Segs),
				assemblyArm(c.WarmWhole), assemblyArm(c.WarmSegs))
			for m := 1; m <= 2; m++ {
				whole, segs, unit := c.Build(t, m)
				fmt.Fprintf(&b, "message %d: unit %d\n  whole: %s\n  segs: %s\n", m, unit, assemblyArm(whole), assemblyArm(segs))
			}
			if slices.Contains(env, "SEGMENT_FIXED_COUNT=8") && slices.Contains(env, "SEGMENT_PARITY=16") {
				for m := 1; m <= 2; m++ {
					arm, ka := c.BuildJoint(t, m)
					fmt.Fprintf(&b, "joint %d: ka %d, %s\n", m, ka, assemblyArm(arm))
				}
			}
			segs, unit := c.Segment(t, small, 9)
			fmt.Fprintf(&b, "segment 3001 B: unit %d, %s\n", unit, assemblyArm(segs))
			fmt.Fprintf(&b, "segment one: %s\n", assemblyArm(c.SegmentOne(t, small, 9, true)))
			fmt.Fprintf(&b, "segment shaped 3+3: %s\n", assemblyArm(c.SegmentShaped(t, small, 9, cell.GroupShape{K: 3, Parity: 3}, false)))
		})
	}

	// The variant for each arm.
	fmt.Fprintln(&b, "# the variant")
	edges := []network.Edge{network.NewEdge(0, 1), network.NewEdge(1, 2)}
	for _, vc := range assemblyVariantCases {
		assemblyWith(t, vc.env, func() {
			c := cell.ConfigFromEnv(t)
			v := c.Variant(t, vc.arm, assemblyRate, assemblyOneWay, assemblyN)
			v.FastNode0 = vc.fastNode0
			fmt.Fprintf(&b, "## %s, arm %s, fast node 0 %v\n", assemblyEnvName(vc.env), vc.arm, vc.fastNode0)
			fmt.Fprintf(&b, "name %s, unit %d, wire form %+v (%s)\n", v.Name(), v.Unit, v.WireForm(), v.WireForm())
			fmt.Fprintf(&b, "arm: %s\nwarm: %s\nwhole: %s\n", assemblyArm(v.Arm), assemblyArm(v.Warm), assemblyArm(v.Whole))
			fmt.Fprintf(&b, "phase r %d, whole phase r %d, regime active %v rtt %v bytes %d, rate %d, one-way %v, stop-pull %v\n",
				v.PhaseR, v.WholePhaseR, v.Regime.Active, v.Regime.RTT, v.Regime.Bytes, v.Rate, v.OneWay, v.StopPull)
			fmt.Fprintf(&b, "uplinks %v\nfast %s at r %d\n", v.Uplinks, assemblyBits(v.Fast), v.FastR)
			var degrees []int
			for i := range assemblyN {
				degrees = append(degrees, v.PushDegree(i))
			}
			fmt.Fprintf(&b, "push degrees %v\n", degrees)
			fmt.Fprintf(&b, "group need %d, horizonless %v, completion faulty %v, incomplete node 3 %q, horizon lines %v, "+
				"written repair %v, xc das nil %v, xc mesh %v, shaped edges %d\n",
				v.GroupNeed(), v.Horizonless(), v.CompletionFaulty(), v.IncompleteNode(3), v.HorizonLines(), v.WrittenRepair(0),
				v.XcDasDump() == nil, v.XcMesh(t), len(v.ShapeEdges(edges)))
			fmt.Fprintf(&b, "pair: %s\n", assemblyPair(v.Pair))
			if g := v.Gate(1); g != nil {
				fmt.Fprintf(&b, "gate 1: k %d\n", g.K)
			}
		})
	}

	// The stop-pull gate.
	fmt.Fprintln(&b, "# the stop-pull gate")
	assemblyWith(t, []string{"SEGMENT_ARMS=phase", "SEGMENT_STRUCTURED_IDS=1", "SEGMENT_STOP_PULL=1", "SEGMENT_FIXED_COUNT=8"}, func() {
		c := cell.ConfigFromEnv(t)
		v := c.Variant(t, "phase", assemblyRate, assemblyOneWay, assemblyN)
		g := v.Gate(3)
		show := func(step string) {
			fmt.Fprintf(&b, "%s: k %d h %d, held %d, done %v, in flight %d, past %q, declined %d, capped %d\n", step, g.K, g.H,
				g.Held.Load(), g.Done.Load(), len(g.Inflight), assemblyKeys(g.Past), g.Declined.Load(), g.Capped.Load())
		}
		show("new")
		g.Inflight["m1"], g.Inflight["m2"] = time.Unix(5, 0), time.Unix(6, 0)
		g.Delivered("m1", 1)
		show("h 0, m1 delivered: its ask stays")
		g.H = 2
		g.Delivered("m2", 2)
		show("h 2, m2 delivered: its ask goes")
		g.Done.Store(true)
		g.NextMessage("group-a")
		show("done, next message after group-a")
		g.NextMessage("group-b")
		show("not done, next message after group-b")
		g.Done.Store(true)
		g.NextMessage("")
		show("done, next message with no group")
		g.CompleteGroup("group-c")
		show("group-c complete")
		fmt.Fprintf(&b, "gate 3 again is the same %v, gate 4 another %v\n", v.Gate(3) == g, v.Gate(4) != g)
	})

	// The per-segment spread and the first-hop line on fixed tracers.
	fmt.Fprintln(&b, "# perSegmentSpread and firstHopLine")
	arm := cell.SegmentedArmPrefixed(t, cell.DeterministicPayload(4000), 1000, 5, false)
	d := func(i int) trace.Digest { return trace.DigestOf(arm.Msgs[i]) }
	ids := []peer.ID{"node-0", "node-1", "node-2", "node-3", "node-4"}
	start := time.Unix(1000, 0)
	at := func(ms int) time.Time { return start.Add(time.Duration(ms) * time.Millisecond) }
	trs := make([]*trace.RecordingTracer, len(ids))
	for i := range trs {
		trs[i] = &trace.RecordingTracer{}
	}
	trs[0].Recvs = []trace.RecvEvent{{At: at(1), From: ids[1], What: d(0)}}
	trs[1].Recvs = []trace.RecvEvent{{At: at(10), From: ids[0], What: d(0)}, {At: at(20), From: ids[0], What: d(1)},
		{At: at(30), From: ids[0], What: d(2)}, {At: at(40), From: ids[0], What: d(3)}}
	trs[1].Dups = []trace.RecvEvent{{At: at(50), From: ids[2], What: d(0)}}
	trs[2].Recvs = []trace.RecvEvent{{At: at(5), From: ids[0], What: trace.DigestOf([]byte("unknown"))}, {At: at(15), From: ids[1], What: d(0)},
		{At: at(25), From: ids[0], What: d(1)}, {At: at(35), From: ids[1], What: d(1)}}
	trs[2].Dups = []trace.RecvEvent{{At: at(60), From: ids[0], What: d(2)}}
	trs[3].Recvs = []trace.RecvEvent{{At: at(70), From: ids[2], What: d(3)}}
	stats := cell.DiffusionStats{Tracers: trs, Pub: 0, StartAt: start}
	last, got := cell.PerSegmentSpread(arm, stats)
	fmt.Fprintf(&b, "arm %s\nlast %s ms, received by %v\n", assemblyArm(arm), assemblyMs(last), got)
	fmt.Fprintln(&b, cell.FirstHopLine(arm, stats, ids[0], "publisher"))
	fmt.Fprintln(&b, cell.FirstHopLine(arm, stats, ids[2], "relay"))
	fmt.Fprintln(&b, cell.FirstHopLine(arm, stats, "nobody", "source"))

	// The pair cell: its knobs, arm, counting rule and line.
	fmt.Fprintln(&b, "# pairFromEnv")
	for _, env := range assemblyPairEnvs {
		assemblyWith(t, env, func() {
			fmt.Fprintf(&b, "%s: %s\n", assemblyEnvName(env), assemblyPair(cell.PairFromEnv(t)))
		})
	}
	fmt.Fprintf(&b, "topic b %s\n", cell.PairTopicB())
	fmt.Fprintln(&b, "# pairArm")
	payA, payB := cell.DeterministicPayload(2500), network.MainnetLikePayload(2500, 5)
	fmt.Fprintf(&b, "segmented: %s\n", assemblyArm(cell.PairArm(cell.SegmentedArmPrefixed(t, payA, 1000, 5, false), cell.SegmentedArmPrefixed(t, payB, 1000, 6, false))))
	fmt.Fprintf(&b, "coded: %s\n", assemblyArm(cell.PairArm(cell.CodedArmPrefixed(t, payA, 1000, 1, 5, false), cell.CodedArmPrefixed(t, payB, 700, 2, 6, false))))
	fmt.Fprintf(&b, "whole: %s\n", assemblyArm(cell.PairArm(cell.WholeArm(t, payA), cell.WholeArm(t, payB))))
	fmt.Fprintln(&b, "# inWindowA and jointDone (each digit is sys*4 + a*2 + whole, over pa then pj)")
	for _, p := range []*cell.Pair{{Ka: 4, K: 8, Uep: 2}, {Ka: 3, K: 6, Uep: 1}} {
		var window []bool
		for i := range p.K + p.Uep + 2 {
			window = append(window, p.InWindowA(i))
		}
		fmt.Fprintf(&b, "ka %d k %d uep %d: window %s\n", p.Ka, p.K, p.Uep, assemblyBits(window))
		for sa := 0; sa <= p.Ka; sa++ {
			for sb := 0; sb <= p.K-p.Ka; sb++ {
				var s strings.Builder
				for pa := 0; pa <= p.Uep; pa++ {
					for pj := 0; pj <= p.K; pj++ {
						sys, a, whole := p.JointDone(sa, sb, pa, pj)
						n := 0
						for j, f := range []bool{sys, a, whole} {
							if f {
								n += 4 >> j
							}
						}
						s.WriteByte(byte('0' + n))
					}
					s.WriteByte(' ')
				}
				fmt.Fprintf(&b, "  sa %d sb %d: %s\n", sa, sb, strings.TrimSpace(s.String()))
			}
		}
	}
	fmt.Fprintln(&b, "# the pair's line")
	one := &cell.Pair{Mode: "one"}
	one.At = [2]map[int]time.Time{{1: at(10), 2: at(20), 3: at(30), 4: at(40), 5: at(50)}, {1: at(15), 2: at(25), 4: at(45)}}
	fmt.Fprintln(&b, one.Line(start, 0, 6))
	one.Prio = true
	fmt.Fprintln(&b, one.Line(start, 0, 6))
	one.Grants, one.PullOnly, one.SourceOnly, one.WindowFirst, one.Release = true, true, true, true, 3
	fmt.Fprintln(&b, one.Line(start, 3, 6))
	joint := &cell.Pair{Mode: "joint", Uep: 2}
	joint.At = [2]map[int]time.Time{{1: at(12), 2: at(22)}, {1: at(14), 2: at(24), 3: at(34)}}
	joint.AtSys = map[int]time.Time{2: at(8), 3: at(9)}
	fmt.Fprintln(&b, joint.Line(start, 0, 4))

	// The warm-up's size and rates.
	fmt.Fprintln(&b, "# the warm-up")
	for _, v := range []string{"", "0", "327680"} {
		assemblyWith(t, []string{"SEGMENT_WARMUP_BYTES=" + v}, func() {
			fmt.Fprintf(&b, "warmupBytes %q: %d\n", v, cell.WarmupBytes(t))
		})
	}
	for _, w := range []cell.WarmupStats{{}, {Links: 4, Bytes: 327680, Elapsed: 3 * time.Second, FirstHalf: 2 * time.Second, SecondHalf: time.Second},
		{Links: 3, Bytes: 100001, FirstHalf: 700 * time.Millisecond}} {
		// Each field by name, in %+v's form for a struct whose fields are unexported (a duration as its nanoseconds),
		// so that exporting them leaves the line as it is.
		fmt.Fprintf(&b, "{links:%d bytes:%d elapsed:%d firstHalf:%d secondHalf:%d}: first half %s b/s, second half %s b/s\n",
			w.Links, w.Bytes, int64(w.Elapsed), int64(w.FirstHalf), int64(w.SecondHalf),
			assemblyFloat(w.FirstHalfRate()), assemblyFloat(w.SecondHalfRate()))
	}

	// The mesh spread.
	fmt.Fprintln(&b, "# meshSpread")
	for _, sizes := range [][]int{nil, {5}, {3, 1, 2, 8, 5}, {4, 4, 9, 1}, {6, 2, 7, 1}} {
		in := slices.Clone(sizes)
		lo, med, hi := cell.MeshSpread(sizes)
		fmt.Fprintf(&b, "%v: %d %d %d, input kept %v\n", in, lo, med, hi, slices.Equal(in, sizes))
	}

	// The publisher's omissions.
	fmt.Fprintln(&b, "# failPublishOmit and srcPerPeerOmit")
	for _, env := range [][]string{nil, {"SEGMENT_FAIL_PUBLISH_WITHHOLD=3"}, {"SEGMENT_FAIL_PUBLISH_WITHHOLD=3", "SEGMENT_SEED=9"}} {
		assemblyWith(t, env, func() {
			_, line := cell.FailPublishOmit(t, 10)
			fmt.Fprintf(&b, "%s: fail-publish %v (%q); per-peer 10 keep 4 %v, keep 10 %v\n", assemblyEnvName(env),
				assemblyKeys(cell.FailPublishOmitLogged(t, 10)), line, assemblyKeys(cell.SrcPerPeerOmitLogged(t, 10, 4)), assemblyKeys(cell.SrcPerPeerOmitLogged(t, 10, 10)))
		})
	}

	// The old fork's knobs.
	fmt.Fprintln(&b, "# oldForkKnobs")
	fmt.Fprintf(&b, "%d knobs, %s to %s, digest %s\n", len(cell.OldForkKnobs), cell.OldForkKnobs[0], cell.OldForkKnobs[len(cell.OldForkKnobs)-1],
		dasGoldenDigest([]byte(strings.Join(cell.OldForkKnobs, ","))))

	// The refusals and the lines the pieces log, through a child test binary.
	fmt.Fprintln(&b, "# the refusals and log lines (a child test binary)")
	for _, c := range assemblyChildCases {
		passed, lines := assemblyChild(t, c)
		outcome := "refused"
		if passed {
			outcome = "accepted"
		}
		fmt.Fprintf(&b, "%s, %s: %s\n", c.piece, assemblyEnvName(c.env), outcome)
		for _, l := range lines {
			fmt.Fprintf(&b, "  %s\n", l)
		}
	}

	golden.Check(t, "assembly", "assembly", b.String())
}
