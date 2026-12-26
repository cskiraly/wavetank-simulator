# Scenarios

A scenario file sets a cell's knobs: flat TOML, one `key = value` a line, each key a knob's name in lower case
(`docs/knobs.md`, or `go run ./cmd/wavetank knobs`). Its key `cell` names the cell the file is for:
`payload` (payloads diffused through one network) or `small` (slots of small messages on one network). Run one from
the repository's root with

```sh
go run ./cmd/wavetank run scenarios/examples/gossipsub-payload.toml
```

which builds the cell binary, runs its test `TestCell` with `-test.v` on the file (`TestCell` runs the cell the file
names), and exits with its status. `-set key=value`
changes one knob over the file's; the environment still sets the knobs a file leaves alone, and `wavetank run` names
them when it starts. `wavetank check FILE` prints what a file sets, and `wavetank convert` turns `KEY=value` lines
(an environment) into a scenario file and back.

- `examples/`: two cells to start from, each knob explained: `gossipsub-payload.toml` (one 1 MiB payload through 100
  nodes on stock gossipsub) and `small-messages.toml` (one slot of small messages on 100 nodes in five uplink tiers).
- `check/`: the cells the restructuring of the tree was checked with against v0.1.0, at seed 1024 (CHANGELOG.md):
  the seven that ran after each structural change (`m1` to `m5off`), and the two larger ones, which ran once at its
  end: `m6sg4`, four slots on 100 nodes, and `m6sgt1`, one slot on 1000 nodes. Each file's header
  says what the cell is and what the check's runner set beyond the knobs: Go's `GOMAXPROCS` (2 for the payload
  cells, 4 for the small-messages ones, 8 for `m6sgt1`) and, for the small-messages cells, `GOMEMLIMIT` and
  `GODEBUG=disablethp=1`. Set those in the environment to run a cell as the check ran it.
- `regression/`: fourteen cells, at seed 1024, that take paths the check's cells never take: data-availability
  sampling (`das1`, `das2`, `xcdas`), two payloads a slot (`p1`, `p2`), the warm-up (`warm`), QUIC's initial
  congestion window (`qf`, which needs the `quicfork` build tag), the diagnostics and the memory sampler (`dgm1`,
  `mp`), the peer traces (`peer`, and `peerfo`, which exits 1 by design), the arrival order and the timeline
  (`sgord`, `tl`), and seacast-go configured as WOOF (`woof`). Each file's header says what the cell is, what its
  runner set beyond the knobs, and the files it writes. They have no known answers: `wavetank compare NEW REF REF2`
  compares a run with two runs of the build before a change.

- `pq-slot/`: the post-quantum slot comparison of the post "Efficient networking for a post-quantum slot", at
  1,000 nodes and four slots, one file a protocol: `gossipsub`, `gossipsub-plus`, `eip8529`, `seacast` and `whole`.
  `whole` sends every message as one chunk. Each file's header says what the cell runs and what it reruns.
  `wavetank shares -table -arm NAME LOG... -arm NAME LOG...` prints the post's table from the runs' logs, three seeds
  an arm: each row's least share in time at the slowest tiers. From the research's logs it prints the post's table
  exactly.

- `pq-orbit/`: the messages of a PQ-Orbit slot at 1,000 nodes and four slots, one file a protocol: `plain` (stock
  gossipsub), `plus` (Gossipsub-Plus), `pushpull` (Gossipsub-PushPull for the block and the payload) and `pushpull-all`
  (for every message); and `one-request`, a slot and request rules after Anton Nashatyrev's simulations.
  docs/scenarios.md, "PQ-Orbit's slot", has the settings of the runs that these files don't cover.

[docs/scenarios.md](../docs/scenarios.md) has a section for each file: what the cell runs, the lines to read first,
and what one run took; for the check's cells, their known answers; and how to compare runs.
