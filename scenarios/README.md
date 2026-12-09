# Scenarios

A scenario file sets a cell's knobs: flat TOML, one `key = value` a line, each key a knob's name in lower case
(`docs/knobs.md`, or `go run ./cmd/wavetank knobs`). Its key `cell` names the cell the file is for:
`payload` (`TestQ6RealisticMesh`, payloads diffused through one network) or `small` (`TestSmallMessages`, slots of small
messages on one network). Run one from the repository's root with

```sh
go run ./cmd/wavetank run scenarios/examples/gossipsub-payload.toml
```

which builds the cell binary, runs the file's cell with `-test.v`, and exits with its status. `-set key=value`
changes one knob over the file's; the environment still sets the knobs a file leaves alone, and `wavetank run` names
them when it starts. `wavetank check FILE` prints what a file sets, and `wavetank convert` turns `KEY=value` lines
(an environment) into a scenario file and back.

- `examples/`: two cells to start from, each knob explained: `gossipsub-payload.toml` (one 1 MiB payload through 100
  nodes on stock gossipsub) and `small-messages.toml` (one slot of small messages on 100 nodes in five uplink tiers).
- `check/`: the seven cells each structural change of the tree was checked with against v0.1.0, at seed 1024
  (README.md, "Status"). Each file's header says what the cell is and what the check's runner set beyond the knobs:
  Go's `GOMAXPROCS` (2 for the payload cells, 4 for the small-messages ones) and, for the small-messages cells,
  `GOMEMLIMIT` and `GODEBUG=disablethp=1`. Set those in the environment to run a cell as the check ran it.
