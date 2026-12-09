# Architecture

This page follows one cell through Wavetank's packages, as the tree stands at v0.2.0. The README gives the layout and
how to run a cell.

## A cell, from its knobs to its lines

1. **The binary starts.** The cells are tests in `internal/harness`, built into one binary. Its `TestMain` is
   `scenario.Main`: it parses `-scenario FILE` and `-set key=value`, checks every key against the registry of knobs
   (`internal/scenario`), and lays the values over the environment's. A bad file or override stops the binary before
   any test runs.
2. **The test reads its knobs.** `TestQ6RealisticMesh` (the payload cell) and `TestSmallMessages` (the small-messages
   cell) read their knobs through `scenario.Getenv` and the readers in `internal/cell`, which turn the network's
   knobs into values: the link tiers and rates, the graph's degree and seed, the latency model, the fault sets. From
   them the test chooses the network's sizes and rates and the arm, a `cell.Variant`.
3. **The driver runs it.** The test hands `cell.RunDiffusion` the parameters (`cell.DiffusionParams`: the size, rate,
   latency, deadline and seed, and the harness's functions that build the network and read it), a `cell.Bubble`
   (the `testing/synctest` bubble, which only the test package can make) and the variant. Inside the bubble, in
   virtual time, the driver:
   - builds the network (`internal/network`): libp2p hosts on simnet's links, on its graph (by default a random
     regular one), with each node's pubsub options, the gossipsub settings every router takes
     (`internal/arm/gossipsub`) and a tracer (`internal/trace`);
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
    internal/harness       → every package below
    internal/cell          → arm/gossipsub, clp2pinterface, network, report, scenario, segments, trace, workload
    internal/arm/seacastgo → network, scenario, trace
    internal/arm/gossipsub → network, scenario
    internal/network       → clp2pinterface, require, scenario, trace
    internal/workload      → clp2pinterface, consensus, segments
    internal/clp2pinterface → consensus → ssz

`report`, `scenario`, `segments`, `trace` and `require` import no other package of Wavetank's. `internal/cell`
imports neither `testing` nor `testing/synctest`: the harness hands it the bubble and the test's handle (`cell.TB`).

## What the test package still holds

The harness's tests hold the cells themselves and what only they use: the small-messages slots and their kinds, the
data-availability sampling cell, the Shadow reference nodes, the diagnostics (memory and heap profiles, mesh and
topology dumps, ask and peer traces), and the golden tests that pin the printed lines. Later releases go on moving
these parts into packages, each move checked to leave every cell's output as it was.
