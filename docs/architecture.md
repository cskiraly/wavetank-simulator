# Architecture

This page follows one cell through Wavetank's packages, as the tree stands. The README gives the layout and
how to run a cell.

## A cell, from its knobs to its lines

1. **The binary starts.** The cells are tests in `internal/cells`, built into one binary. Its `TestMain` is
   `scenario.Main`: it parses `-scenario FILE` and `-set key=value`, checks every key against the registry of knobs
   (`internal/scenario`), and lays the values over the environment's. A bad file or override stops the binary before
   any test runs. The file's key `cell` stays in force with its knobs (`scenario.CellInForce`).
2. **The cell reads its knobs.** `TestCell` runs the cell the file names: the payload cell (`cell.Run`) or the
   small-messages cell (`smallmsg.Run`). Each cell also has a test of its own, `TestQ6RealisticMesh` and
   `TestSmallMessages`, which runs it on the environment's knobs alone. A cell reads its knobs through
   `scenario.Getenv` and the readers in `internal/cell`, which turn the network's knobs into values: the link tiers
   and rates, the graph's degree and seed, the latency model, the fault sets. From them the cell chooses the
   network's sizes and rates and the arm, a `cell.Variant`. The payload cell reads its own knobs and builds its arms'
   wire forms with `cell.ConfigFromEnv`, and `Config.Variant` makes its variant, a `cell.MeshVariant`.
3. **The driver runs it.** For each of its operating points, `cell.Run` hands `cell.RunDiffusion` the parameters
   (`cell.DiffusionParams`: the size, rate, latency, deadline and seed), a `cell.Bubble` (the `testing/synctest`
   bubble, which only the test package can make) and the variant. (The small-messages cell has a driver of its own,
   in `internal/study/smallmsg`.) Inside the bubble, in virtual time, the driver:
   - builds the network (`cell.NewNetwork`, on `internal/network`): libp2p hosts on simnet's links, on its graph (by
     default a random regular one), with each node's pubsub options, the gossipsub settings every router takes
     (`internal/arm/gossipsub`), the instruments and a tracer (`internal/trace`);
   - lets the meshes settle, has the variant join its topics and make its messages (`internal/workload`, with the
     segmentation and Reed-Solomon coding of `internal/segments` where the arm uses them), and publishes;
   - reads every node's instruments at the observation horizon, the deadline after publish, and waits until every
     node completes or the cell times out (the run goes on past the deadline, which the results report against).
4. **The cell prints.** Outside the bubble the driver sums the tracers into the per-message result and the variant
   reports; every line's format is in `internal/report`.

## The arms

An arm is the protocol a cell runs. Stock gossipsub (the whole arm) is the router alone. The seacast-go arm
(`internal/arm/seacastgo`) runs seacast-go's node on each host: on its gossipsub binding, attached to the router
through the router hooks of Wavetank's go-libp2p-pubsub fork, or on its Waggle binding beside the router. The
small-messages cell sends each kind of message (votes, aggregates, a block, a payload, columns, PTC votes) on
gossipsub, or, for the kinds `SMSG_SG_KINDS` names, on seacast-go's Waggle binding.

## Who imports whom

    cmd/wavetank           → scenario
    internal/cells (tests) → cell, golden, scenario, study/smallmsg
    internal/shadow (tests) → arm/gossipsub, cell, diag, network, require, scenario, trace, workload
    internal/study/smallmsg → arm/gossipsub, arm/seacastgo, cell, clp2pinterface, consensus, diag, network, report,
                              scenario, trace, workload
    internal/cell          → arm/gossipsub, arm/seacastgo, clp2pinterface, consensus, diag, network, report, scenario,
                             segments, trace, workload
    internal/diag          → network, report, scenario, trace, workload
    internal/arm/seacastgo → network, scenario, trace
    internal/arm/gossipsub → network, scenario
    internal/network       → clp2pinterface, require, scenario, trace
    internal/workload      → clp2pinterface, consensus, segments
    internal/clp2pinterface → consensus → ssz

`report`, `scenario`, `segments`, `trace`, `require` and `golden` import no other package of Wavetank's.
`internal/cell` and `internal/study/smallmsg` import neither `testing` nor `testing/synctest` nor the tests'
assertions (`internal/require`) outside their tests: the cells' tests hand them the bubble and the test's handle
(`cell.TB`).
`internal/diag`, the diagnostics the cells switch on by their knobs, imports neither those nor `internal/cell`, so
`cell` may call it.

## Where the tests are

Each package's tests are beside it. Many are in an external test package (`package report_test` and the like), which may
import a package that imports its own: `internal/report`'s golden test uses `internal/cell`, which imports `report`.
`internal/cells` holds the cells' entries (`TestCell`, `TestQ6RealisticMesh` and `TestSmallMessages`), the golden
test of the payload cell's entry and its memory sampler, and `TestKnownAnswers`, which runs the check's one-slot cells
and compares what their seeds fix with their answers in `testdata/known` ([scenarios.md](scenarios.md), "Known
answers"); `internal/shadow` holds the Shadow reference nodes. Both binaries' `TestMain` is `scenario.Main`, so both
take `-scenario` and `-set`. `cmd/wavetank`'s `TestScenarioFiles` and `TestScenariosDoc` check every scenario file
against the knobs' registry and against its section in scenarios.md, and `TestCompareKnown` checks `wavetank
compare`'s verdicts on runs of the two examples in its `testdata/compare`. The unit and golden tests of the payload
cell's parts, the pair cell's and the data-availability sampling cell's are in `internal/cell`.

The golden tests pin the printed lines and the values behind them, each in the package whose code it pins, with its
files in that package's `testdata/`. `internal/golden` holds their check, with its `-update-goldens` flag, and the
gossipsub RPCs their fixtures feed the tracers; only test files import it. The small-messages cell is in
`internal/study/smallmsg`, with its tests and its golden, which keeps a check of its own.
