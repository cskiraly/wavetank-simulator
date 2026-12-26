# Wavetank

Wavetank is a discrete-event simulator for gossip and broadcast protocols, built on Marco Munizaga's
simnet and simlibp2p and run in virtual time under Go's `testing/synctest`.

## Status

Wavetank v0.7.0 is a working research tool. Its knobs, printed lines and packages can still change between versions;
[CHANGELOG.md](CHANGELOG.md) says what each version changed.

**What it simulates**

- **Protocols:** stock gossipsub; Gossipsub-Plus and Gossipsub-PushPull, on a fork of go-libp2p-pubsub; SEACAST, on
  [seacast-go](https://github.com/cskiraly/seacast-go); and EIP-8529, on seacast-go or on sukunrt's go-waggle package.
- **Traffic:** an execution payload crossing one network, data-availability sampling of columns, and whole slots of
  payload, block, columns, votes and aggregates together.
- **A published comparison:** `scenarios/pq-slot/` reruns the post "Efficient networking for a post-quantum slot"
  (ethresear.ch topic 26514) at 1,000 nodes, and `wavetank shares -table` prints its table.

**How far to trust it**

- **Known answers.** Seven small cells have known answers, and `TestKnownAnswers` checks what their seeds fix.
- **Repeat runs differ a little.** Two runs of one seed can differ in a few values, such as announce counts. Compare a
  change with two runs of the earlier build: `wavetank compare` does it.
- **The published comparison is reproduced in part.** The post's cells ran on the research code Wavetank grew from.
  SEACAST, with one setting added, matches the cells whose columns carry no coded chunks, at all three seeds.
  Gossipsub misses six readings, EIP-8529 seven and Gossipsub-Plus three. SEACAST with whole messages does not match
  yet. [docs/scenarios.md](docs/scenarios.md), "The post-quantum slot", gives the differences.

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

[scenarios/](scenarios/) holds two examples with each knob explained, nine check cells, fourteen regression cells, the
five cells of the post-quantum slot comparison and five of PQ-Orbit's slot. The last ten need a large server.
[docs/scenarios.md](docs/scenarios.md) describes each.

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

The WOOF arm (`SMSG_SG_WOOF`) runs on seacast-go's settings for EIP-8529 (`AskOrder: AskRarest`, `PushTieBreak:
TieHash` and others); the unit test `TestSmallSGWoofConfig` checks which.

With `SMSG_WOOF_ENGINE=sukunrt` the WOOF arm's aggregates run on sukunrt's go-waggle woof package, an implementation
of EIP-8529 that Wavetank carries in `internal/thirdparty/woof`, in place of seacast-go: each node runs one woof node
on its own go-waggle, at EIP-8529's recommended values unless the WOOF arm's timing knobs set others
(`SMSG_SG_WOOF_PUSH_PHASE_MS`, `SMSG_SG_WOOF_REQUEST_DELAY_MS`). `SMSG_WOOF_STOPFETCH=1` adds the EIP's option to stop
fetching an aggregate that a held one covers. The package draws from a random source that the runtime seeds, so two
runs of one seed differ in the aggregates' timings.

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
- `internal/thirdparty/woof`: sukunrt's go-waggle woof package (EIP-8529), carried unchanged under its MIT license.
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
  router hooks seacast-go's gossipsub binding drives, and with the options of Gossipsub-Plus and Gossipsub-PushPull,
  which the whole arm runs when their knobs are set (`internal/arm/gossipsub/plus.go`); and go-waggle with one option,
  `WithOutboundSendStreams`, on which a node writes on the streams it opens and reads those its peers open (as
  proposed in the review of libp2p/specs#732), which Wavetank's Waggle cells use, but for the woof nodes of
  `SMSG_WOOF_ENGINE`, which run in go-waggle's default mode.

Wavetank uses seacast-go v0.9.0 and its gossipsub (v0.4.0) and Waggle (v0.8.0) bindings.

Gossipsub-Plus is stock gossipsub with options of the pubsub fork, each set by its own knob. A node asks one announcer
of a message at a time and the next one after a window, fixed or measured from the answers it gets (the disciplined
IWANT). It remembers the announcers it hasn't asked (the offer table), ignores or asks last a peer that left a request
unanswered (the parking), and spreads its heartbeat's IHAVEs over the next heartbeat (paced gossip).
Gossipsub-PushPull runs on top of it, on the kinds of messages a cell names: a node pushes a message to two mesh peers
and announces it to the others at once. `scenarios/pq-orbit/` compares the three on one slot. The disciplined pulls
are card 5 of *Informed Diffusion: making home builders publish fast* (ethresear.ch topic 26151), which builds on
go-libp2p-pubsub issue #606 (*Sending only one IWANT at a time*) and pull request #625 (*Limit the number of
outstanding IWANTs per messageid and per heartbeat*), the one-ask-per-id window of the das-simulator-nim, and the post
*EIP-8411: What segmented payload diffusion is made of* (ethresear.ch topic 26025).

## License

Copyright (C) 2026 Csaba Kiraly.

Wavetank is free software: you can redistribute it and/or modify it under the terms of the GNU General Public
License as published by the Free Software Foundation, either version 3 of the License, or (at your option) any
later version. See [COPYING](COPYING). The code it carries from other projects keeps its own license: see
[THIRD_PARTY_NOTICES](THIRD_PARTY_NOTICES).
