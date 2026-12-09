# Wavetank

Wavetank is a discrete-event simulator for gossip and broadcast protocols on libp2p, built on Marco Munizaga's
simnet and simlibp2p and run in virtual time under Go's `testing/synctest`.

## Status

**v0.2.0.** Wavetank moved out of the research branch where it grew in v0.1.0. Since then:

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
  drawn from v0.1.0's runs at times; ten repeats each of v0.1.0 and of two steps' builds showed no shift in them. The
  sixth stage has not run since v0.1.0; it runs once the restructuring ends.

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

[scenarios/](scenarios/) holds two examples, each knob explained, and the seven cells v0.2.0 was checked with.

## Running a cell by hand

The cells are tests, built into one binary and run by name:

    go test -c -o wavetank.test ./internal/harness
    ./wavetank.test -test.run '^TestQ6RealisticMesh$' -test.v -scenario scenarios/check/m1.toml

A cell's knobs come from the environment, from a scenario file (`-scenario FILE`) and from `-set key=value`, in that
order of precedence, so `SEGMENT_SEED=7 ./wavetank.test …` sets the seed as `-set segment_seed=7` does.

A scenario file's key `cell` names one of two cells today: `payload` (`TestQ6RealisticMesh`), which diffuses payloads
through one network on the arm its knobs choose, and `small` (`TestSmallMessages`), which runs slots of small messages
(aggregates, votes, columns) on one network. The test package holds more cells (the data-availability sampling cell,
the Shadow reference nodes, the diagnostics); they run by name, and take their knobs from the same three places.
The payload cell's test keeps its old name, `TestQ6RealisticMesh`, and so do a few identifiers and printed lines that
say Q6; a later version renames them.

The WOOF arm (`SMSG_SG_WOOF`) runs on seacast-go v0.8.0's names for its settings (`AskOrder: AskRarest`,
`PushTieBreak: TieHash`); so far only its unit test, `TestSmallSGWoofConfig`, checks it on this version.

## Layout

The module follows Go's guidance for a repository of commands and packages that nobody imports
("Organizing a Go module"): the program is under `cmd/`, every package under `internal/`, one package per concern,
with its tests beside it. [docs/architecture.md](docs/architecture.md) shows how a cell runs through them.

- `cmd/wavetank`: the program above.
- `internal/harness`: the cells, as tests.
- `internal/cell`: what every cell shares: the diffusion driver, the network's settings read from the knobs, the
  observation horizon, the per-message result.
- `internal/scenario`: the registry of every knob, and the scenario files that set them.
- `internal/network`: the simulated networks: libp2p hosts on simnet's links, latency models, topologies, partitions,
  background traffic.
- `internal/arm/gossipsub`, `internal/arm/seacastgo`: the arms' settings: gossipsub's for every router, and the
  seacast-go arm on its gossipsub or Waggle binding.
- `internal/workload`, `internal/segments`: how a payload becomes gossip messages: segmentation, Merkle commitments and
  Reed-Solomon coding.
- `internal/trace`, `internal/report`: what each router does, recorded, and the lines a cell prints.
- `internal/clp2pinterface`, `internal/consensus`, `internal/ssz`: the Ethereum networking and consensus definitions
  the cells use (topics, message ids, encodings, fork digests, custody, containers), written from the consensus
  specifications.
- `internal/require`: the assertions the tests use.
- `scenarios/`: scenario files. `docs/`: the knobs' list and the architecture.

Two choices depart from a plain Go layout:

- **The cells run in a test binary.** Each cell runs in virtual time inside a `testing/synctest` bubble, which needs
  a `*testing.T`, so the cells are tests, built with `go test -c` and run one at a time with `-test.run`.
- **simnet, go-libp2p-pubsub and go-waggle come from forks**, reached by `replace` lines, so that the modified code
  links under the upstream import paths: simnet with the changes THIRD_PARTY_NOTICES lists; go-libp2p-pubsub with the
  router hooks seacast-go's gossipsub binding drives; and go-waggle with one option, `WithOutboundSendStreams`, on
  which a node writes on the streams it opens and reads those its peers open (as proposed in the review of
  libp2p/specs#732), which Wavetank's Waggle cells use.

Wavetank uses seacast-go v0.8.0 and its gossipsub (v0.4.0) and Waggle (v0.5.0) bindings.

## License

Copyright (C) 2026 Csaba Kiraly.

Wavetank is free software: you can redistribute it and/or modify it under the terms of the GNU General Public
License as published by the Free Software Foundation, either version 3 of the License, or (at your option) any
later version. See [COPYING](COPYING). The code it carries from other projects keeps its own license: see
[THIRD_PARTY_NOTICES](THIRD_PARTY_NOTICES).
