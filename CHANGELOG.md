# Changelog

## v0.5.0

- Adds `SEGMENT_SHARE_CHUNKS=1`, off by default: the nodes of a small-messages cell on seacast-go keep one copy of each
  received chunk between them instead of one each. The payload cell on Waggle takes it too. It cut the peak memory of a
  1,000-node SEACAST run from 175 to 131 GiB. docs/scenarios.md, "Sharing chunks between nodes", says what it costs and
  how far it is tested.
- Requires seacast-go's Waggle binding v0.8.0. seacast-go itself stays at v0.9.0.

## v0.4.0

- Adds the post-quantum slot comparison of the post "Efficient networking for a post-quantum slot" (ethresear.ch topic
  26514): four scenario files in `scenarios/pq-slot/`, and `wavetank shares`, whose `-table` prints the post's table
  from the runs' logs. docs/scenarios.md, "The post-quantum slot", says how close each file comes to the post's cells.
- Carries sukunrt's go-waggle woof package, an implementation of EIP-8529 (`SMSG_WOOF_ENGINE=sukunrt`).
- Runs SEACAST with whole messages, each sent as one chunk.
- Adds `SEGMENT_SG_SOURCE_OWES_REFUSED`: a source offers a chunk to a peer whose send queue refused its push.
- Counts a publish that no peer admits, on each slot's `seacast-go on Waggle` line, when the node has links. Such a
  publish failed the small-messages cell before; a node without links still fails it.
- Requires seacast-go v0.9.0 and its Waggle binding v0.7.0.

## v0.3.1

- Requires seacast-go v0.8.1 and its Waggle binding v0.6.0. No cell's known answer changed.

## v0.3.0

- Ends the move of the cells out of the test package into packages under `internal/`. `TestCell` runs any cell.
- Adds fourteen regression cells and the check's two larger cells as scenario files, `TestKnownAnswers`, and
  `wavetank compare`.
- Renames the link-level warm-up's protocol to `/wavetank/transport-warmup/1.0.0`, from
  `/prysm/harness/transport-warmup/1.0.0`. Only cells that set `SEGMENT_WARMUP_BYTES` use it.
- After each step of the move, the check's one-slot cells at 100 nodes ran against v0.1.0; the two larger ones, `m6sg4`
  and `m6sgt1`, ran once at its end. Every value a seed fixes stayed the same.

## v0.2.0

The first public version.

- Moves the parts every cell shares into packages under `internal/`, checked against v0.1.0 in the same way.
- Adds the `wavetank` program and scenario files: two examples and the check's seven one-slot cells at 100 nodes.

## v0.1.0

Not published. Wavetank moved out of the research branch it grew in, and the check's cells gave that branch's results,
with a few counts that vary from run to run inside their spread.
