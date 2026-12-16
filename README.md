# Wavetank

Wavetank is a discrete-event simulator for gossip and broadcast protocols, built on Marco Munizaga's
simnet and simlibp2p and run in virtual time under Go's `testing/synctest`.

## Status

**v0.3.1.** Wavetank moved out of the research branch where it grew in v0.1.0, and v0.2.0 was its first public
version. Since v0.1.0:

- **v0.1.0 was checked against the research branch.** Six stages of cells ran on a server with both builds:
  stock gossipsub and seacast-go (on its gossipsub and its Waggle binding) carrying a payload, and slots of small
  messages over one slot at 100 nodes, and in the sixth stage over four slots at 100 nodes and one at 1000. The cells
  gave the research branch's results, with a few counts that vary from run to run inside their spread.
- **v0.2.0 restructures the code and adds a front end.** The parts every cell shares (the diffusion driver, the
  network's settings, the per-message result, the observation horizon, the printed lines' formats, the arms'
  settings, the tracers) moved out of the test package into packages of their own under `internal/`, in seventeen
  steps. The `wavetank` program and scenario files (below) are new. The restructuring is meant to change no cell's
  output, and the checks below found no change.
- **How v0.2.0 was checked.** After each step (the first three together), the first five stages, the one-slot cells
  at 100 nodes, ran on a server against v0.1.0. Every value a seed fixes stayed the same. A few values that vary from
  run to run (announce counts and upload of the stock gossipsub cell, some delivery fractions) fell outside the band
  drawn from v0.1.0's runs at times; ten repeats each of v0.1.0 and of two steps' builds showed no shift in them.
- **After v0.2.0, the restructuring ended.** Six more steps moved the diagnostics (`internal/diag`), the
  data-availability sampling cell, the payload cell's assembly and the pair cell (`internal/cell`), the
  small-messages study (`internal/study/smallmsg`), and the cells' entries (`internal/cells`, where `TestCell` runs
  any cell) out of the test package, and its tests to the packages they test; the test package is gone. After each
  step the first five stages ran against v0.1.0 as before. A few values that vary from run to run fell outside their
  bands at times, as before. Every value a seed fixes stayed the same, but for two outcomes that vary between runs at
  one seed: the payload cell prints its duplicate and cancel lines at the deadline only when a node has completed by
  then, and in one of v0.1.0's runs the small-messages cell's payload reached its last node 25 ms past its cutoff.
- **The sixth stage ran once the restructuring ended**, on one server, against v0.1.0: four slots at 100 nodes at
  three seeds, and one slot at 1000 nodes. Every value a seed fixes was the same. In the four-slot cell, which
  publishes a node admitted to no peer, and in which slots, varies between runs of either build at one seed.
- **The check's cells are scenario files with known answers.** [scenarios/](scenarios/) holds them, with fourteen more
  cells that take paths the check's never take, and [docs/scenarios.md](docs/scenarios.md) says what each runs, what
  to read in its output, and what one run took. `TestKnownAnswers` runs the seven one-slot cells and compares what
  their seeds fix with their answers in `internal/cells/testdata/known`. For the other cells, `wavetank compare`
  compares a run with two runs of an earlier build.
- **The link-level warm-up's protocol is now `/wavetank/transport-warmup/1.0.0`** (it was
  `/prysm/harness/transport-warmup/1.0.0`). Only Wavetank's nodes speak it, on the streams that
  `SEGMENT_WARMUP_BYTES` opens before the measured publish, so a cell without that knob sends and prints the same as
  before.
- **v0.3.1 requires seacast-go v0.8.1 and its Waggle binding v0.6.0** (v0.3.0 required v0.8.0 and v0.5.0).
  seacast-go v0.8.1 changes only what a node asks for and retries in a group whose gate is closed, and both of
  Wavetank's object types keep their gates open. The binding's changes act only when a node selects the EIP-8529 wire,
  which no Wavetank cell does. The check's seven one-slot cells ran on a server, twice on v0.3.0's modules and once on
  v0.3.1's: every value a seed fixes matched its answer, and `wavetank compare` passed six of them. In the seventh,
  stock gossipsub, it flagged only lines that vary between runs of one build: the order in which skipped aggregates
  print, and a tier's maximum that some runs print as censored.

## Quick start

Wavetank is built from a checkout with Go 1.26.6 or later (`go.mod`'s `replace` lines keep `go install …@version`
from working):

```sh
git clone https://github.com/cskiraly/wavetank-simulator
cd wavetank-simulator
go run ./cmd/wavetank run scenarios/examples/gossipsub-payload.toml
```

`wavetank run` builds the cell binary, runs the scenario file's cell with `-test.v`, and exits with its status. A
scenario file is flat TOML, one knob a line; its key `cell` names the cell. The other commands:

- `wavetank knobs [WORD]...` lists the knobs (every setting a cell reads) whose name or description holds the words;
  [docs/knobs.md](docs/knobs.md) is the whole list.
- `wavetank check FILE` prints the knobs a file sets, and the ones the environment sets beyond them.
- `wavetank convert` turns `KEY=value` lines into a scenario file, and back with `-env`.
- `wavetank run -set key=value FILE` changes one knob over the file's; `-bin PATH` runs a cell binary built before;
  `-n` prints the command and runs nothing; flags after `--` go to the cell binary.
- `wavetank compare NEW REF [REF2]` compares what a run printed (`wavetank run FILE > new.log`) with what one or two
  reference runs printed. Two runs at one seed differ in a few lines, so a verdict on a change needs two references
  ([docs/scenarios.md](docs/scenarios.md), "Comparing runs").

[scenarios/](scenarios/) holds two examples, each knob explained, the nine cells the restructuring was checked with,
and fourteen regression cells; [docs/scenarios.md](docs/scenarios.md) describes each.

## Running a cell by hand

The cells are tests, built into one binary. Its test `TestCell` runs the cell a scenario file names, as `wavetank run`
does:

    go test -c -o wavetank.test ./internal/cells
    ./wavetank.test -test.run '^TestCell$' -test.v -scenario scenarios/check/m1.toml

A cell's knobs come from the environment, from a scenario file (`-scenario FILE`) and from `-set key=value`, in that
order of precedence, so `SEGMENT_SEED=7 ./wavetank.test …` sets the seed as `-set segment_seed=7` does.

A scenario file's key `cell` names one of two cells today: `payload`, which diffuses payloads through one network on
the arm its knobs choose, and `small`, which runs slots of small messages (aggregates, votes, columns) on one network.
Each also has a test of its own, which runs it on the environment's knobs alone: `TestQ6RealisticMesh` for the payload
cell (it keeps its old name, as do a few identifiers and printed lines that say Q6, until a later version renames
them) and `TestSmallMessages` for the small one. The payload cell is also the data-availability sampling cell, when
`SEGMENT_DAS` is set. The Shadow reference nodes are tests of their own binary, built with
`go test -c -o shadow.test ./internal/shadow`; they run by name, and take their knobs from the same three places.

The WOOF arm (`SMSG_SG_WOOF`) runs on seacast-go v0.8.1's names for its settings (`AskOrder: AskRarest`,
`PushTieBreak: TieHash`); so far only its unit test, `TestSmallSGWoofConfig`, checks it on this version.

## Layout

The module follows Go's guidance for a repository of commands and packages that nobody imports
("Organizing a Go module"): the program is under `cmd/`, every package under `internal/`, one package per concern,
with its tests beside it. [docs/architecture.md](docs/architecture.md) shows how a cell runs through them.

- `cmd/wavetank`: the program above.
- `internal/cells`: the cells' entries, as tests: `TestCell`, `TestQ6RealisticMesh` and `TestSmallMessages`.
- `internal/shadow`: the Shadow reference nodes, as tests.
- `internal/cell`: what every cell shares: the diffusion driver, the network layer and the network's settings read
  from the knobs, the instruments, the observation horizon, the per-message result; the payload cell (its knobs, arms,
  variant and run) and the pair cell; and the data-availability sampling cell's column proxy.
- `internal/study/smallmsg`: the small-messages cell: its slots, its kinds on gossipsub and seacast-go, and its lines.
- `internal/scenario`: the registry of every knob, and the scenario files that set them.
- `internal/network`: the simulated networks: libp2p hosts on simnet's links, latency models, topologies, partitions,
  background traffic.
- `internal/arm/gossipsub`, `internal/arm/seacastgo`: the arms' settings: gossipsub's for every router, and the
  seacast-go arm on its gossipsub or Waggle binding.
- `internal/workload`, `internal/segments`: how a payload becomes gossip messages: segmentation, Merkle commitments,
  Reed-Solomon coding, and the data-availability sampling cell's columns.
- `internal/trace`, `internal/report`: what each router does, recorded, and the lines a cell prints.
- `internal/diag`: the diagnostics the cells switch on by their knobs: the ask, pull and peer traces, the per-segment
  diffusion curves, the heap profile, the mesh and topology dumps.
- `internal/clp2pinterface`, `internal/consensus`, `internal/ssz`: the Ethereum networking and consensus definitions
  the cells use (topics, message ids, encodings, fork digests, custody, containers), written from the consensus
  specifications.
- `internal/require`, `internal/golden`: the assertions the tests use, and the golden tests' check and fixtures.
- `scenarios/`: scenario files. `docs/`: the knobs' list, the architecture, and the scenario files' descriptions.

Two choices depart from a plain Go layout:

- **The cells run in a test binary.** Each cell runs in virtual time inside a `testing/synctest` bubble, which needs
  a `*testing.T`, so the cells are tests, built with `go test -c` and run one at a time with `-test.run`.
- **simnet, go-libp2p-pubsub and go-waggle come from forks**, reached by `replace` lines, so that the modified code
  links under the upstream import paths: simnet with the changes THIRD_PARTY_NOTICES lists; go-libp2p-pubsub with the
  router hooks seacast-go's gossipsub binding drives; and go-waggle with one option, `WithOutboundSendStreams`, on
  which a node writes on the streams it opens and reads those its peers open (as proposed in the review of
  libp2p/specs#732), which Wavetank's Waggle cells use.

Wavetank uses seacast-go v0.8.1 and its gossipsub (v0.4.0) and Waggle (v0.6.0) bindings.

## License

Copyright (C) 2026 Csaba Kiraly.

Wavetank is free software: you can redistribute it and/or modify it under the terms of the GNU General Public
License as published by the Free Software Foundation, either version 3 of the License, or (at your option) any
later version. See [COPYING](COPYING). The code it carries from other projects keeps its own license: see
[THIRD_PARTY_NOTICES](THIRD_PARTY_NOTICES).
