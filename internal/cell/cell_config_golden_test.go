// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell_test

// The network's translation of the environment (cell.NetworkConfigOf, cell.InstrumentedSubstrateOpts) and the
// instruments' registry (instrumentsOpts, instrumentsFor, requestObservation, instruments). Under the knob settings the
// studies' cells use, and under the defaults, this test prints the network config that cell.NetworkConfigOf assembles:
// its plain fields, its latency at fixed node pairs, and its options, the network-wide ones and those of nodes 0, 1 and
// n-1, each by its function's name and by what it changes on a router that no host stands behind, read by reflect. Then
// it prints what the registry does with a router's options: the instruments it finds by router and by node index, the
// request ledger, and the announce rate that every node's instruments share. It compares the result with
// testdata/cell/networkconfig.golden, byte for byte. It was written before the translation and the registry moved out
// of the harness, and it pins what they gave before the move. An option that panics on such a router, or asks for its
// host, is pinned by its name only, and the file says so on its line. What the file cannot pin: the lines
// cell.NetworkConfigOf prints with Logf (it pins their text, by the readers that return it), and the announce line's
// cleanup, which cell.InstrumentedSubstrateOpts registers on the cell's test. The pieces that refuse a setting take a
// cell.TB, and the file pins their refusals through one that records them.
//
// go test -run '^TestCellGolden' ./internal/cell -update-goldens writes the file afresh.

import (
	"fmt"
	"math/rand"
	"net"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/golden"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
	"github.com/marcopolo/simnet"
)

// goldenConfigKnobs is goldenLineKnobs, which also clears the knobs that only the translation reads.
func goldenConfigKnobs(t *testing.T, kv ...string) string {
	t.Helper()
	for _, k := range []string{"SEGMENT_LATENCY_MODEL", "SEGMENT_NO_SIGN", "SEGMENT_DET_RAND",
		"SEGMENT_IDONTWANT_THRESHOLD", "SEGMENT_MESH_D", "SEGMENT_FAIL_QUEUE_SIZE"} {
		t.Setenv(k, "")
	}
	return goldenLineKnobs(t, kv...)
}

// goldenLibrary is the import path of the router's library, whose own structs the router's state is read through.
const goldenLibrary = "github.com/libp2p/go-libp2p-pubsub"

// goldenModule is this module's import path; its types and functions are written by the labels below.
const goldenModule = "github.com/cskiraly/wavetank-simulator/"

// goldenTypeLabels names this module's types that an option leaves on a router, so that a move that renames them
// leaves the file as it is: the move adds the new name beside the old one.
var goldenTypeLabels = map[string]string{
	"*trace.Instruments":       "the instruments",
	"*harness.instrumentHooks": "the instruments' hooks",
	"*trace.InstrumentHooks":   "the instruments' hooks",
}

// goldenFuncLabels names this module's option functions by their normalised names (goldenFuncName), for the same
// reason.
var goldenFuncLabels = map[string]string{
	"(*instrumentRegistry).Options": "the instruments' registration",
	"(*Registry).Options":           "the instruments' registration",
}

// goldenTypeLabel writes a type: by its label when it is this module's, else by its name.
func goldenTypeLabel(t reflect.Type) string {
	e := t
	for e.Kind() == reflect.Pointer {
		e = e.Elem()
	}
	if !strings.HasPrefix(e.PkgPath(), goldenModule) {
		return t.String()
	}
	if l, ok := goldenTypeLabels[t.String()]; ok {
		return l
	}
	return "unlabelled " + t.String()
}

// goldenFuncName writes a function by the innermost function that its code was written in, without the package or a
// closure's number: a closure inlined into another function carries that function's name before its own, the
// caller's package in front, and a number counted among the caller's closures, so none of those says where the
// closure was written. A method is written with its receiver. The functions of goldenFuncLabels are written
// by their labels.
func goldenFuncName(pc uintptr) string {
	f := runtime.FuncForPC(pc)
	if f == nil {
		return "an unknown function"
	}
	full := f.Name()
	parts := strings.Split(full[strings.LastIndex(full, "/")+1:], ".")[1:] // without the package's name
	k := len(parts) - 1
	for k > 0 && (strings.HasPrefix(parts[k], "func") || goldenDigits(parts[k])) {
		k--
	}
	name := parts[k]
	if k > 0 && strings.HasPrefix(parts[k-1], "(") {
		name = parts[k-1] + "." + name
	}
	if l, ok := goldenFuncLabels[name]; ok {
		return l
	}
	return name
}

func goldenDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// goldenFieldOf is the field name of the struct p points to, readable and settable though it is unexported.
func goldenFieldOf(p any, name string) reflect.Value {
	f := reflect.ValueOf(p).Elem().FieldByName(name)
	if !f.IsValid() {
		panic(fmt.Sprintf("golden: %T has no field %s", p, name))
	}
	return reflect.NewAt(f.Type(), unsafe.Pointer(f.UnsafeAddr())).Elem()
}

// goldenZeroRouter is a router that no host stands behind, prepared so that the library's options can run on it: a
// gossipsub router (WithRouterHooks and WithDeterministicRand ask for one), an empty tracer (so that WithRawTracer
// does not ask the host for its id), and the library's default signing policy with an author, so that what
// SEGMENT_NO_SIGN's options change shows.
func goldenZeroRouter(t *testing.T) *pubsub.PubSub {
	ps := new(pubsub.PubSub)
	goldenFieldOf(ps, "rt").Set(reflect.ValueOf(new(pubsub.GossipSubRouter)))
	tr := goldenFieldOf(ps, "tracer")
	tr.Set(reflect.New(tr.Type().Elem()))
	goldenFieldOf(ps, "signPolicy").Set(reflect.ValueOf(pubsub.StrictSign))
	goldenFieldOf(ps, "signID").Set(reflect.ValueOf(peer.ID("author")))
	t.Cleanup(func() { cell.Instruments.Delete(ps) })
	return ps
}

// goldenKV is one field of a router's state, by its path from the router, and its value as written.
type goldenKV struct{ k, v string }

// goldenState reads a router's state field by field: the router's own fields, and through the library's own structs
// it points to (the gossipsub router, the tracer), theirs.
func goldenState(ps *pubsub.PubSub) []goldenKV {
	var out []goldenKV
	seen := map[uintptr]bool{}
	var walk func(prefix string, v reflect.Value)
	walk = func(prefix string, v reflect.Value) {
		for i := 0; i < v.NumField(); i++ {
			sf := v.Type().Field(i)
			f := reflect.NewAt(sf.Type, unsafe.Pointer(v.Field(i).UnsafeAddr())).Elem()
			key := prefix + sf.Name
			d := f
			if d.Kind() == reflect.Interface && !d.IsNil() {
				d = d.Elem()
			}
			switch {
			case d.Kind() == reflect.Pointer && !d.IsNil() && d.Elem().Kind() == reflect.Struct &&
				d.Type().Elem().PkgPath() == goldenLibrary:
				if !seen[d.Pointer()] {
					seen[d.Pointer()] = true
					out = append(out, goldenKV{key, goldenTypeLabel(d.Type())})
					walk(key+".", d.Elem())
				}
			case d.Kind() == reflect.Struct && d.Type().PkgPath() == goldenLibrary && d.CanAddr():
				walk(key+".", d)
			default:
				out = append(out, goldenKV{key, goldenValue(f)})
			}
		}
	}
	walk("", reflect.ValueOf(ps).Elem())
	return out
}

// goldenValue writes one value: plain values as themselves, functions by name, this module's types by label, a
// math/rand generator by its first draws (from a copy of its source), and anything else by its type and whether it
// is set.
func goldenValue(f reflect.Value) string {
	switch f.Kind() {
	case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64, reflect.Uint,
		reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Float32, reflect.Float64:
		return fmt.Sprintf("%v", f.Interface())
	case reflect.String:
		return fmt.Sprintf("%q", f.String())
	case reflect.Pointer:
		if f.IsNil() {
			return "nil"
		}
		if f.Type() == reflect.TypeOf((*rand.Rand)(nil)) {
			return goldenRand(f)
		}
		return goldenTypeLabel(f.Type())
	case reflect.Interface:
		if f.IsNil() {
			return "nil"
		}
		return goldenValue(f.Elem())
	case reflect.Func:
		if f.IsNil() {
			return "nil"
		}
		return "func " + goldenFuncName(f.Pointer())
	case reflect.Slice:
		if f.IsNil() {
			return "nil"
		}
		parts := make([]string, f.Len())
		for i := range parts {
			parts[i] = goldenValue(f.Index(i))
		}
		return "[" + strings.Join(parts, ", ") + "]"
	case reflect.Map, reflect.Chan:
		if f.IsNil() {
			return "nil"
		}
		return fmt.Sprintf("%s of %d", f.Type(), f.Len())
	default:
		if f.IsZero() {
			return "zero " + f.Type().String()
		}
		return "set " + f.Type().String()
	}
}

// goldenRand writes a math/rand generator by its first three draws, taken from a copy of its source, so that the
// router's own generator is left where it was.
func goldenRand(f reflect.Value) string {
	src := goldenFieldOf(f.Interface(), "src")
	if src.IsNil() || src.Elem().Kind() != reflect.Pointer {
		return "a math/rand generator with no source"
	}
	cp := reflect.New(src.Elem().Type().Elem())
	cp.Elem().Set(src.Elem().Elem())
	r := rand.New(cp.Interface().(rand.Source))
	return fmt.Sprintf("a math/rand generator, first draws %d %d %d", r.Int63(), r.Int63(), r.Int63())
}

// goldenRun applies one option, and returns what it panicked with or its error.
func goldenRun(o pubsub.Option, ps *pubsub.PubSub) (panicked string, err error) {
	defer func() {
		if r := recover(); r != nil {
			panicked = fmt.Sprint(r)
		}
	}()
	return "", o(ps)
}

// goldenApply applies opts in order to the router, as the network does when it makes a node, and writes each
// option's name and what it changed. An option that panics is written by its name only, saying so.
func goldenApply(b *strings.Builder, ps *pubsub.PubSub, label string, opts []pubsub.Option) {
	fmt.Fprintf(b, "  %s: %d option(s)\n", label, len(opts))
	for k, o := range opts {
		name := goldenFuncName(reflect.ValueOf(o).Pointer())
		before := goldenState(ps)
		panicked, err := goldenRun(o, ps)
		if panicked != "" {
			fmt.Fprintf(b, "    %d %s: panics on a router without a host (%s), so only its name is pinned\n", k, name,
				panicked)
			continue
		}
		after := goldenState(ps)
		was, now := map[string]string{}, map[string]bool{}
		for _, kv := range before {
			was[kv.k] = kv.v
		}
		var changed []string
		for _, kv := range after {
			now[kv.k] = true
			if v, ok := was[kv.k]; !ok || v != kv.v {
				if !ok {
					v = "absent"
				}
				changed = append(changed, fmt.Sprintf("%s %s -> %s", kv.k, v, kv.v))
			}
		}
		for _, kv := range before {
			if !now[kv.k] {
				changed = append(changed, fmt.Sprintf("%s %s -> absent", kv.k, kv.v))
			}
		}
		fmt.Fprintf(b, "    %d %s: error %v; changes %d field(s)\n", k, name, err, len(changed))
		for _, c := range changed {
			fmt.Fprintf(b, "      %s\n", c)
		}
	}
}

// goldenRouterParts is the router's raw tracers and its hooks.
func goldenRouterParts(ps *pubsub.PubSub) (raw []any, hooks any) {
	tr := goldenFieldOf(ps, "tracer")
	if !tr.IsNil() {
		rs := goldenFieldOf(tr.Interface(), "raw")
		for i := 0; i < rs.Len(); i++ {
			raw = append(raw, rs.Index(i).Interface())
		}
	}
	if gs, ok := goldenFieldOf(ps, "rt").Interface().(*pubsub.GossipSubRouter); ok {
		if h := goldenFieldOf(gs, "hooks"); !h.IsNil() {
			hooks = h.Interface()
		}
	}
	return raw, hooks
}

// goldenHolds reports whether a struct that x points to has a field that points to in.
func goldenHolds(x any, in *trace.Instruments) bool {
	v := reflect.ValueOf(x)
	if v.Kind() != reflect.Pointer || v.IsNil() || v.Elem().Kind() != reflect.Struct {
		return false
	}
	s := v.Elem()
	for i := 0; i < s.NumField(); i++ {
		f := s.Field(i)
		if f.Kind() == reflect.Pointer && !f.IsNil() && f.Pointer() == uintptr(unsafe.Pointer(in)) {
			return true
		}
	}
	return false
}

// goldenRegistryOf writes what the registry holds for node i after its options went onto ps: whether the router's
// first raw tracer is the instruments that instrumentsFor finds and that instruments.Rate() keeps for node i, and
// whether the router's hooks hold them.
func goldenRegistryOf(b *strings.Builder, ps *pubsub.PubSub, i int) {
	raw, hooks := goldenRouterParts(ps)
	var in *trace.Instruments
	if len(raw) > 0 {
		in, _ = raw[0].(*trace.Instruments)
	}
	found := goldenPanics(func() {
		if cell.InstrumentsFor(ps) != in {
			panic("other instruments")
		}
	})
	if found == "" {
		found = "the raw tracer"
	}
	fmt.Fprintf(b, "    node %d's registry: %d raw tracer(s); instrumentsFor finds %s; announceStats.Node(%d) is it %v;"+
		" the hooks hold it %v\n", i, len(raw), found, i, in != nil && cell.Instruments.Rate().Node(i) == in, goldenHolds(hooks, in))
}

// goldenPanics runs f and returns what it panicked with, or "" when it did not.
func goldenPanics(f func()) (panicked string) {
	defer func() {
		if r := recover(); r != nil {
			panicked = fmt.Sprint(r)
		}
	}()
	f()
	return ""
}

// goldenConfigN is the translation's network size: goldenPQ100's, so that SEGMENT_TIER_DELAY has its tiers.
const goldenConfigN = 100

// goldenCallerOpts is the caller's per-node option: a message size limit by node, which shows the per-node options'
// order.
func goldenCallerOpts(i int) []pubsub.Option {
	return []pubsub.Option{pubsub.WithMaxMessageSize(1000 + i)}
}

// goldenCallerConfig is a caller's config: two link blocks, three edges, a latency of 7 ms on every packet, a
// network-wide option, a per-node option and a host hook.
func goldenCallerConfig() cell.NetworkSpec {
	return cell.NetworkSpec{
		Links: []simlibp2p.NodeLinkSettingsAndCount{
			{Count: 90, LinkSettings: simnet.NodeBiDiLinkSettings{
				Downlink: simnet.LinkSettings{BitsPerSecond: 500 * simlibp2p.OneMbps},
				Uplink:   simnet.LinkSettings{BitsPerSecond: 50 * simlibp2p.OneMbps}}},
			{Count: 10, LinkSettings: simnet.NodeBiDiLinkSettings{
				Downlink: simnet.LinkSettings{BitsPerSecond: 20 * simlibp2p.OneMbps},
				Uplink:   simnet.LinkSettings{BitsPerSecond: 10 * simlibp2p.OneMbps}}},
		},
		Edges:       []network.Edge{{A: 0, B: 1}, {A: 1, B: 2}, {A: 98, B: 99}},
		Latency:     func(*simnet.Packet) time.Duration { return 7 * time.Millisecond },
		PubsubOpts:  []pubsub.Option{pubsub.WithPeerOutboundQueueSize(77)},
		PerNodeOpts: goldenCallerOpts,
		OnHost:      func(int, host.Host) {},
	}
}

func TestCellGoldenNetworkConfig(t *testing.T) {
	var b strings.Builder
	goldenConfigKnobs(t)
	// The registry's state is global: keep the nodes' instruments this test replaces, and the announce counts empty.
	kept := map[int]*trace.Instruments{}
	for _, i := range []int{0, 1, 5, 6, goldenConfigN - 1} {
		kept[i] = cell.Instruments.Rate().Node(i)
	}
	cell.Instruments.Rate().Reset()
	t.Cleanup(func() {
		for i, in := range kept {
			cell.Instruments.Rate().Register(i, in)
		}
		cell.Instruments.Rate().Reset()
	})
	goldenTranslation(t, &b)
	goldenRefusals(t, &b)
	goldenRegistry(t, &b)
	goldenFallback(&b)
	golden.Check(t, "cell", "networkconfig", b.String())
}

// goldenFallback shows the line of an option that panics: WithRawTracer on a router that has neither a tracer nor a
// host asks the missing host for its id.
func goldenFallback(b *strings.Builder) {
	fmt.Fprintln(b, "# the name-only fallback, on a router with no tracer and no host")
	goldenApply(b, new(pubsub.PubSub), "a raw tracer", []pubsub.Option{pubsub.WithRawTracer(nil)})
}

func goldenTranslation(t *testing.T, b *strings.Builder) {
	fmt.Fprintln(b, "# the network's translation of the environment (simNetworkConfig)")
	flags := goldenCallerConfig()
	flags.Latency, flags.PubsubOpts, flags.PerNodeOpts = nil, nil, nil
	flags.PubsubHost = func(_ int, h host.Host) host.Host { return h }
	flags.LibraryDefaults, flags.WallClock = true, true
	geo := []string{"SEGMENT_LATENCY_MODEL", "geo", "SEGMENT_SEED", "1024"}
	for _, c := range []struct {
		label string
		cfg   cell.NetworkSpec
		kv    []string
	}{
		{"the caller's config", goldenCallerConfig(), nil},
		{"the caller's config", goldenCallerConfig(), []string{"SEGMENT_LATENCY_MODEL", "uniform"}},
		{"the caller's config", goldenCallerConfig(), []string{"SEGMENT_LATENCY_MODEL", "geo"}},
		{"the caller's config", goldenCallerConfig(), geo},
		{"the caller's config", goldenCallerConfig(), append(append([]string{}, geo...), "SEGMENT_TIERS", goldenPQ100,
			"SEGMENT_TIER_DELAY", "mid:15:5,home:40:10")},
		{"the caller's config", goldenCallerConfig(), []string{"SEGMENT_NO_SIGN", "1"}},
		{"the caller's config", goldenCallerConfig(), []string{"SEGMENT_DET_RAND", "1"}},
		{"the caller's config", goldenCallerConfig(), []string{"SEGMENT_DET_RAND", "1", "SEGMENT_LATENCY_MODEL", "geo",
			"SEGMENT_NO_SIGN", "1", "SEGMENT_SEED", "1024"}},
		{"the caller's config", goldenCallerConfig(), []string{"SEGMENT_IDONTWANT_THRESHOLD", "1000", "SEGMENT_MESH_D",
			"6", "SEGMENT_FAIL_QUEUE_SIZE", "32"}},
		{"the library's defaults, no latency, no options, a pubsub host, the wall clock", flags, nil},
	} {
		fmt.Fprintf(b, "%s, %s:\n", goldenConfigKnobs(t, c.kv...), c.label)
		nc := cell.NetworkConfigOf(t, c.cfg)
		fmt.Fprintf(b, "  links: %s\n", goldenLinkList(nc.Links))
		fmt.Fprintf(b, "  edges: %d %v\n", len(nc.Edges), nc.Edges)
		fmt.Fprintf(b, "  overrides %+v, library defaults %v, wall clock %v, on host nil %v, pubsub host nil %v\n",
			nc.Overrides, nc.LibraryDefaults, nc.WallClock, nc.OnHost == nil, nc.PubsubHost == nil)
		if nc.Latency == nil {
			fmt.Fprintln(b, "  latency: nil (the network's default)")
		} else {
			addr := func(i int) *net.UDPAddr { return &net.UDPAddr{IP: simnet.IntToPublicIPv4(i), Port: 1} }
			var parts []string
			for _, p := range [][2]int{{0, 1}, {1, 0}, {5, 5}, {3, 85}, {85, 3}, {95, 3}, {99, 0}} {
				parts = append(parts, fmt.Sprintf("%d->%d %v", p[0], p[1],
					nc.Latency(&simnet.Packet{From: addr(p[0]), To: addr(p[1])})))
			}
			fmt.Fprintf(b, "  latency: %s\n", strings.Join(parts, ", "))
		}
		// The lines cell.NetworkConfigOf prints, by the readers that return them.
		seed := cell.MeshGraphSeed(t)
		if scenario.Getenv("SEGMENT_LATENCY_MODEL") == "geo" {
			_, summary := network.GeoLatency(t, seed, goldenConfigN)
			fmt.Fprintf(b, "  printed: latency model geo: %s\n", summary)
		}
		if _, summary := cell.TierDelayFromEnv(t, nil, goldenConfigN, seed); summary != "" {
			fmt.Fprintf(b, "  printed: %s\n", summary)
		}
		goldenApply(b, goldenZeroRouter(t), "network-wide", nc.PubsubOpts)
		for _, i := range []int{0, 1, goldenConfigN - 1} {
			ps := goldenZeroRouter(t)
			goldenApply(b, ps, fmt.Sprintf("node %d", i), nc.PerNodeOpts(i))
			goldenRegistryOf(b, ps, i)
		}
	}
}

// goldenTB is a cell.TB that records a refusal: its Fatal and Fatalf end the goroutine they run in, as testing.T's
// do, so goldenRefusal runs the piece in a goroutine of its own, and its cleanups after the piece, last first.
type goldenTB struct {
	refused  string
	cleanups []func()
}

func (g *goldenTB) Helper() {}

// Logf drops the line: the knob readers print nothing (cell.TB).
func (g *goldenTB) Logf(string, ...any) {}

// Errorf records a failure as Fatalf does, without ending the goroutine, as testing.T's does.
func (g *goldenTB) Errorf(format string, args ...any) { g.refused = fmt.Sprintf(format, args...) }

// Cleanup keeps f for goldenRefusal to run when the piece ends.
func (g *goldenTB) Cleanup(f func()) { g.cleanups = append(g.cleanups, f) }

func (g *goldenTB) Fatal(args ...any) {
	g.refused = fmt.Sprint(args...)
	runtime.Goexit()
}

func (g *goldenTB) Fatalf(format string, args ...any) {
	g.refused = fmt.Sprintf(format, args...)
	runtime.Goexit()
}

// goldenRefusal runs f on a goldenTB and writes what it refused, or that it accepted.
func goldenRefusal(f func(t cell.TB)) string {
	g := &goldenTB{}
	done := make(chan struct{})
	go func() {
		defer close(done)
		f(g)
	}()
	<-done
	for i := len(g.cleanups) - 1; i >= 0; i-- {
		g.cleanups[i]()
	}
	if g.refused == "" {
		return "accepted"
	}
	return fmt.Sprintf("refused %q", g.refused)
}

// goldenRefusals writes what the translation's pieces refuse: SEGMENT_NO_SIGN with the library's defaults, and a
// latency model that does not exist.
func goldenRefusals(t *testing.T, b *strings.Builder) {
	fmt.Fprintln(b, "# the translation's refusals, through a cell.TB that records them")
	library := func(t cell.TB) { cell.NetworkConfig(t, network.NetworkConfig{LibraryDefaults: true}) }
	for _, c := range []struct {
		label string
		kv    []string
		f     func(t cell.TB)
	}{
		{"the library's defaults", []string{"SEGMENT_NO_SIGN", "1"}, library},
		{"Prysm's message policy", []string{"SEGMENT_NO_SIGN", "1"},
			func(t cell.TB) { cell.NetworkConfig(t, network.NetworkConfig{}) }},
		{"the library's defaults", nil, library},
		{"the latency model", []string{"SEGMENT_LATENCY_MODEL", "bogus"},
			func(t cell.TB) { cell.LatencyFromEnv(t, nil, goldenConfigN) }},
	} {
		fmt.Fprintf(b, "%s, %s: %s\n", goldenConfigKnobs(t, c.kv...), c.label, goldenRefusal(c.f))
	}
}

func goldenRegistry(t *testing.T, b *strings.Builder) {
	fmt.Fprintln(b, "# the instruments' registry")
	goldenConfigKnobs(t)
	bare := goldenZeroRouter(t)
	fmt.Fprintf(b, "a router without the instruments: instrumentsFor panics %q\n",
		goldenPanics(func() { cell.InstrumentsFor(bare) }))
	fmt.Fprintf(b, "  request observation: error %v\n", cell.Instruments.ObserveRequests()(bare))
	routers := map[int]*pubsub.PubSub{}
	for _, i := range []int{5, 6} {
		ps := goldenZeroRouter(t)
		routers[i] = ps
		fmt.Fprintf(b, "node %d's instruments' options on a router:\n", i)
		goldenApply(b, ps, fmt.Sprintf("node %d", i), cell.InstrumentsOpts(i))
		goldenRegistryOf(b, ps, i)
		fmt.Fprintf(b, "  request ledger nil %v; request observation: error %v; request ledger nil %v, %d records\n",
			cell.InstrumentsFor(ps).Requests() == nil, cell.Instruments.ObserveRequests()(ps), cell.InstrumentsFor(ps).Requests() == nil,
			len(cell.InstrumentsFor(ps).Requests().Records))
	}
	fmt.Fprintln(b, "the announce rate that both nodes share, each node's counts closed by its router's hooks:")
	heartbeat := func(i int) {
		_, hooks := goldenRouterParts(routers[i])
		hooks.(interface{ Heartbeat() }).Heartbeat()
	}
	cell.InstrumentsFor(routers[5]).RecvRPC(golden.Control(&pb.ControlMessage{Ihave: golden.IHave("t", "h1", "h2")}))
	cell.InstrumentsFor(routers[5]).RecvRPC(golden.Control(&pb.ControlMessage{Ihave: golden.IHave("t", "h3")}))
	cell.InstrumentsFor(routers[6]).RecvRPC(golden.Control(&pb.ControlMessage{Iwant: golden.IWant("w1")}))
	counts := func() string {
		pairs, rpcs, ihaves, maxAll, maxIHave := cell.Instruments.Rate().Counts()
		return fmt.Sprintf("pairs %d, rpcs %d, ihaves %d, max %d, max with an IHAVE %d", pairs, rpcs, ihaves, maxAll,
			maxIHave)
	}
	fmt.Fprintf(b, "  before the heartbeats: %s\n", counts())
	heartbeat(5)
	fmt.Fprintf(b, "  after node 5's: %s\n", counts())
	heartbeat(6)
	fmt.Fprintf(b, "  after node 6's: %s\n", counts())
	fmt.Fprintf(b, "  %s\n", cell.AnnounceLine(cell.Instruments.Rate()))
	cell.Instruments.Rate().Reset()
	fmt.Fprintf(b, "  after announceStats.Reset: %s; node 5's instruments kept %v\n", counts(),
		cell.Instruments.Rate().Node(5) == cell.InstrumentsFor(routers[5]))
	fmt.Fprintf(b, "  %s\n", cell.AnnounceLine(cell.Instruments.Rate()))
}
