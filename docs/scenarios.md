# Scenarios

Every scenario file under [`scenarios/`](../scenarios/) has a section here: what the cell runs and what it is for, the
knobs that make it what it is, the lines to read first, and what one run took. The check's cells also have their
known answers and how to check them. Two tests of `cmd/wavetank` keep the files and this page together:
`TestScenarioFiles` checks every file against the knobs' registry, and `TestScenariosDoc` checks that each file has
its section here, that each section names a file, and that the header of each file of `check/` and `regression/`
names the seed the file sets.

## Running one

```sh
go run ./cmd/wavetank run scenarios/check/m1.toml
```

A file sets the cell's knobs. Go's runtime settings (`GOMAXPROCS`, `GOMEMLIMIT`, `GODEBUG`) change how fast a run
goes and how much memory it takes, and a file can't set them: each file's header names the ones its runner used, and
the timeout it passed. Set them in the environment to run a cell as it was run here. `wavetank run` passes the cell
binary no timeout, so a run has no time limit unless you pass one after `--`:

```sh
GOMAXPROCS=2 go run ./cmd/wavetank run scenarios/check/m1.toml -- -test.timeout=30m
```

A cell that writes files writes them in the directory it runs in, under the names its header lists.

**Wall and peak** below are from one run at seed 1024 with those settings, on the machine named, by GNU time (the
wall clock, and the largest resident set). They tell you what a run needs, and are not a benchmark: another run, or
another machine, takes a different time. The same cell on two sets of four cores of one server took 12 to 14 % longer
on one set than on the other. Memory varies less, by a few percent between runs.

## Reading a run

The cells print their results as lines of the test's log, after `t.Logf`'s `file.go:line:` prefix.

- **A payload cell** (`cell = "payload"`): first its settings and setup (the latency model, the announce rate, the
  setup timeline, and for seacast-go its binding and source stripes); then one **result line** per network size,
  such as

      50Mbps L=25ms  n=100 whole       99/99  virtual    5.011s (D-copy floor    955ms)  p50 4.059s p90 4.475s p99 5.011s rate@3s 17/99 ...

  that is: the arm (`whole`, stock gossipsub; `phase`, seacast-go), the nodes that completed of those that should,
  the virtual time to the last completion, its percentiles, and how many completed by the deadline
  (`SEGMENT_DEADLINE_MS`). The lines after it break the run down: the publisher's control, the upload of the
  publisher and of the honest nodes by message type, `link rx/node` and `socket rx/node` (each node's intake), the
  `wire:` line (messages, the count needed, unit and total bytes), and the lines at the deadline (`bytes@3000ms`,
  `dups@`, `codel@`, `requests@`, `outbound@` and others).
- **A small-messages cell** (`cell = "small"`): first the tiers (`link tiers (down/up)`), the slot's messages and its
  background kinds, the partitions and the mesh once settled; then, per slot, a **slot header** (`=== slot 1/1: …`)
  and one line per group of receivers: `all nodes (100): 702 pairs; from release p50 … by the cutoff (…) 702/702`
  gives the latencies from each message's release and the share delivered by the cutoff, then by subnet and by tier.
  Each background kind has the same lines (`kind block, all members: …`, `kind block, tier pools: …`), and the
  aggregates also by their votes. A seacast-go cell adds its counts per slot (`seacast-go on Waggle, slot 1 …`,
  `seacast-go refusals, slot 1 …`). The run's last line, `partitions (SMSG_PARTS): 8, window 6ms: … windows, …
  packets crossed, 0 dropped (…), 0 due within a window, 0 delivered late`, should read 0, 0 and 0; anything else
  means the partitioned run lost or delayed a packet that crossed partitions.

A percentile reads `censored` when its rank falls among the pairs that were never delivered; a line of 0 pairs reads
`censored` throughout.

## Known answers

`TestKnownAnswers` (`internal/cells`) runs the check's seven one-slot cells, m1 to m5off, and compares what the seed
fixes in each, and its outcomes, with the cell's answer in `internal/cells/testdata/known/<cell>.txt`:

```sh
SEGMENT_SLOW_TESTS=1 go test -run TestKnownAnswers -timeout 30m ./internal/cells
```

It runs each cell as the check's runner did, under its header's runtime settings, one after another. On a 48-core AMD
EPYC 9454 server it took 5.7 minutes in each of two runs, at a peak of 8.0 and 7.9 GiB.

- **What a seed fixes** is read the way the check against v0.1.0 read it:
  - on the payload cells, the latency model line, the `wire:` line and the completion (nodes, arm, completed of
    total); on the seacast-go cells also the binding line, the payload's wire line and the count completed by the
    deadline;
  - on the small-messages cells, the tiers, the latency model, the partitions and each background kind's setting
    line; each slot's header, the votes' pairs and each kind's messages, publishers and pairs; and the outcomes: the
    votes, each kind and the aggregates' votes delivered by the cutoff, and the partitions' end at 0, 0 and 0; on the
    seacast-go cell also the votes' custody, the votes' line of the kinds, and its violations since setup at the last
    slot;
  - whether a publish was admitted to no peer, but not which ones or how many (from the release's error lines up to
    v0.3.1, and from the last slot's `seacast-go on Waggle` line since);
  - how many lines of each kind the run prints, for the kinds that every run prints;
  - the test's status, `PASS` or `FAIL`.
- **What it leaves out** varies between runs of one binary at one seed: the latencies, byte counts, duplicates and
  announce counts, which only a band drawn from many runs can judge; and five outcomes that have varied, or may vary,
  at one seed (the comment at the top of `internal/cells/knownitems_test.go` lists them).
- `-update-known` writes the answers from the runs; `-known-logs FILE` reads logs (one `CELL PATH` line each) in place
  of running the cells.

The sixth stage's two cells, m6sg4 and m6sgt1, have no known-answer test: four slots take about 4 to 5 minutes a run,
and 1,000 nodes about a quarter of an hour and about 100 GiB.

## Sharing chunks between nodes

All nodes of a cell run in one process, and each keeps its own copy of every chunk it receives. With
`SEGMENT_SHARE_CHUNKS=1` the nodes that run seacast-go over Waggle keep one copy between them. Use it for a network that
doesn't fit in memory otherwise. The chunk bytes on the wire and the simulated clock don't depend on it.

| SEACAST cell | sharing off | sharing on |
|---|---|---|
| 100 nodes, one slot (means of two runs each) | 6.2 GiB, 39.0 s | 3.8 GiB, 40.5 s |
| 1,000 nodes, four slots (one run each) | 174.6 GiB, 16.5 min | 130.7 GiB, 17.5 min |

It is off by default, for these reasons:

- **The nodes are less isolated.** If a bug has one node write into a received chunk, every node that holds the chunk sees
  the change. At each slot's end the cell hashes the shared copies again and fails if one changed. This check can't be
  turned off while sharing is on, but it can't see a copy that was already freed.
- **A run takes a little longer,** because each received chunk is hashed and looked up.
- **Memory readings change their meaning.** A run's heap and peak no longer show what its nodes would hold separately, so
  don't compare them with those of a run without sharing.
- **It is tested on few runs:** two at 100 nodes and one at 1,000, all of one kind of slot. No shared copy had changed in
  them, and their results show no effect of sharing beyond what runs of one seed differ by anyway.

## Comparing runs

`wavetank compare` checks a change on a cell that has no known answer, such as the regression set's, by comparing
what the new build's run printed with what runs of the build before printed, at the same seed and settings:

```sh
go run ./cmd/wavetank run scenarios/regression/p1.toml > new.log
go run ./cmd/wavetank compare new.log ref1.log ref2.log
```

Each line first loses its `file.go:line:` prefix; go test's timings, the wall times and the real heap's figures are
masked, and an absolute path reads as its last element. The exit status is 0 for PASS, 1 for FAIL, 3 for STOP and 2
for an error.

**With one reference** the comparison is exact: compare lists every line in which the two runs differ, and fails on
any. But two runs of one build at one seed differ in a few lines, and with one reference those read as changes:

- the payload cell's `dups@` and `cancel@` lines at the deadline, which it prints only when a node has completed by
  then, and their counts;
- the tier lines' percentiles, which a run prints as a value or as `censored`;
- the PTC votes' duplicate counts;
- the first-hop counts;
- the order of the skipped aggregates' lines, which their aggregators print at one virtual instant;
- the virtual time at which the slots start (`slots start at 15s` in one run, `15.1s` in another).

So one reference shows what changed or varied, and gives no verdict on a change. **For a verdict, give two
references**, two runs of the build before the change. A line both print byte for byte must then be in the new run,
or the verdict is STOP. The new run's other lines must keep the shape the references print (their numbers read as N),
or the verdict is FAIL. When the three logs have the same number of lines, compare reads them line by line, and does
not judge a line the references print in two shapes. Otherwise it reads them by kind (a line's shape): a kind both
references print and the new run does not, a kind neither prints, or another order of the lines of the kinds both
print, where the two print them in one order, is a FAIL.

Two references can still agree by chance on a line of the list above: then that line gives a STOP, or a FAIL when
both print a percentile censored. Read the lines compare lists before taking them as a change.
`cmd/wavetank/testdata/compare` holds four runs of the two examples' cells, each with two runs of an earlier build
that printed the same lines: one gives PASS, one a STOP on a `cancel@` line's count, and two a FAIL on a `tier mid`
line's censored percentile, with STOPs on the skipped aggregates' order and the slots' start.

## Examples

### gossipsub-payload (`scenarios/examples/gossipsub-payload.toml`)

One 1 MiB payload diffused through 100 nodes by stock gossipsub, with geographic latencies and 50/100 Mbps links: the
knobs of m1, each explained in the file, to start from.

- **Knobs:** `segment_arms = "whole"`, `segment_payload_bytes = 1048576`, `segment_mesh_sizes = 100`,
  `segment_degree = 70`, `segment_latency_model = "geo"`, `segment_up_mbps = 50`, `segment_down_mbps = 100`,
  `segment_deadline_ms = 3000`.
- **Read first:** the result line (`n=100 whole 99/99 …`).
- **Wall and peak:** 43 s and 4.7 GiB (GOMAXPROCS=2, on a 48-core AMD EPYC 9454 server).

### small-messages (`scenarios/examples/small-messages.toml`)

One slot of small messages (16 votes of 2548 bytes in each of two subnets) on 100 nodes in five uplink tiers, every
message whole on stock gossipsub, over the slot's background traffic (a block, a payload, 128 column topics,
aggregates and PTC votes): the knobs of m5off, each explained in the file, to start from.

- **Knobs:** `segment_tiers`, `smsg_count`, `smsg_bytes`, `smsg_subnets`, `smsg_members`, `smsg_bg` (the background
  kinds), `smsg_parts` (the partitions).
- **Read first:** the slot header and `all nodes (100): …`, then each background kind's `all members` line.
- **Wall and peak:** 64 s and 8.2 GiB (GODEBUG=disablethp=1 GOMAXPROCS=4 GOMEMLIMIT=262144MiB, on a 48-core AMD EPYC
  9454 server).

## The check's cells

The cells each structural change of the tree was checked with against v0.1.0 (CHANGELOG.md). Each ran at seeds
1024, 1025 and 1026 in the check, but m6sgt1, which ran at 1024 alone; the files are at 1024.

### m1 (`scenarios/check/m1.toml`)

Stock gossipsub diffusing one 1 MiB payload through 100 nodes: the payload cell's baseline.

- **Knobs:** as the gossipsub-payload example.
- **Read first:** the result line; then the upload lines and `wire:`.
- **Known answer:** `internal/cells/testdata/known/m1.txt`: 99 of 99 complete.
- **Wall and peak:** 54 s and 4.7 GiB (GOMAXPROCS=2, on a 48-core AMD EPYC 9454 server).

### m1on (`scenarios/check/m1on.toml`)

m1 with the memory savers on: interned payloads, streamed reads and chunked writes. No byte on a wire changes, so
everything a seed fixes is m1's; the run takes less memory.

- **Knobs:** m1's, and `segment_intern`, `segment_streamed_read`, `segment_chunked_write`.
- **Read first:** the result line, and the peak beside m1's.
- **Known answer:** `internal/cells/testdata/known/m1on.txt`.
- **Wall and peak:** 50 s and 3.4 GiB (GOMAXPROCS=2, on a 48-core AMD EPYC 9454 server).

### m2gs (`scenarios/check/m2gs.toml`)

The small-messages slot of the example, every message whole on stock gossipsub, with the memory savers on.

- **Knobs:** the small-messages example's, and the savers (`segment_intern`, `segment_intern_early`,
  `segment_streamed_read`, `segment_chunked_write`).
- **Read first:** the slot header, `all nodes (100)`, and each kind's `all members` line with its `by the cutoff`.
- **Known answer:** `internal/cells/testdata/known/m2gs.txt`: every vote, the block and the columns by their cutoffs.
- **Wall and peak:** 40 s and 3.1 GiB (GODEBUG=disablethp=1 GOMAXPROCS=4 GOMEMLIMIT=262144MiB, on a 48-core AMD EPYC
  9454 server).

### m3sg (`scenarios/check/m3sg.toml`)

m2gs's slot with every kind of message on seacast-go's Waggle binding, each cut into chunks.

- **Knobs:** m2gs's, and `smsg_sg_kinds` (the kinds on seacast-go), `smsg_seg_shapes` (each kind's chunks, data and
  parity), `segment_arms = "phase"` with its `segment_a_phase_*` settings, `segment_rs_code`.
- **Read first:** the slot header and `all nodes (100)`, the kinds' lines, `seacast-go on Waggle, slot 1 …` (links
  up, relations) and `seacast-go refusals, slot 1 …`.
- **Known answer:** `internal/cells/testdata/known/m3sg.txt`.
- **Wall and peak:** 60 s and 6.0 GiB (GODEBUG=disablethp=1 GOMAXPROCS=4 GOMEMLIMIT=262144MiB, on a 48-core AMD EPYC
  9454 server).

### m4gsb (`scenarios/check/m4gsb.toml`)

seacast-go carrying one 1 MiB payload through 100 nodes on its gossipsub binding, published by a 1 Gbps builder, the
other nodes at 50/100 Mbps.

- **Knobs:** `segment_arms = "phase"`, `segment_builder_up_mbps = 1000`, the payload's coding (`segment_fixed_count`,
  `segment_parity`), and seacast-go's pull and push settings (`segment_have_*`, `segment_hose*`,
  `segment_ihave_park*`).
- **Read first:** the binding line (`seacast-go's binding: …`), the result line (`n=100 phase 99/99 …`) and `wire:`
  (messages, the count needed, chunk size).
- **Known answer:** `internal/cells/testdata/known/m4gsb.txt`.
- **Wall and peak:** 54 s and 1.7 GiB (GOMAXPROCS=2, on a 48-core AMD EPYC 9454 server).

### m4wag (`scenarios/check/m4wag.toml`)

m4gsb's payload cell with seacast-go on its Waggle binding.

- **Knobs:** m4gsb's, and `segment_seacastgo_waggle`.
- **Read first:** as m4gsb; the binding line reads `waggle`.
- **Known answer:** `internal/cells/testdata/known/m4wag.txt`.
- **Wall and peak:** 38 s and 1.7 GiB (GOMAXPROCS=2, on a 48-core AMD EPYC 9454 server).

### m5off (`scenarios/check/m5off.toml`)

m2gs with the memory savers off: the same messages and outcomes, at about two and a half times the memory.

- **Knobs:** m2gs's, without the savers.
- **Read first:** as m2gs.
- **Known answer:** `internal/cells/testdata/known/m5off.txt`.
- **Wall and peak:** 41 s and 8.2 GiB (GODEBUG=disablethp=1 GOMAXPROCS=4 GOMEMLIMIT=262144MiB, on a 48-core AMD EPYC
  9454 server).

### m6sg4 (`scenarios/check/m6sg4.toml`)

m3sg over four slots. In every four-slot run so far, a node's publish or two was admitted to no peer: seacast-go's
writer admitted none of its pushes, and the node kept the chunks, which it may still announce or offer
(`PublishNoPeer`). Each slot's `seacast-go on Waggle` line counts these publishes since setup and names their
messages (`admitted to no peer N [...]`). Builds up to v0.3.1 failed the cell on each, with the line `message N:
SMSG_SG_KINDS: message N's publish admitted to no peer`, and exited 1. The error stays for a node with no link. In
which slots, and which messages, varies from run to run.

- **Knobs:** m3sg's, and `smsg_slots = 4`.
- **Read first:** each slot's header and `all nodes (100)`, and the `seacast-go on Waggle` lines' `admitted to no
  peer`.
- **Known answer:** none in the tree (see "Known answers").
- **Wall and peak:** 4.5 min and 12.2 GiB (GODEBUG=disablethp=1 GOMAXPROCS=4 GOMEMLIMIT=262144MiB, on a 24-core AMD
  EPYC 9254 server; 4.0 to 4.6 min and 11.9 to 12.7 GiB over five runs on two sets of its cores).

### m6sgt1 (`scenarios/check/m6sgt1.toml`)

m3sg's slot on 1000 nodes: 1953 votes in each of two subnets, on five uplink tiers of 100 to 600 nodes.

- **Knobs:** m3sg's, and `segment_mesh_sizes = 1000`, `segment_degree = 100`, `segment_tiers` (the tiers' sizes),
  `smsg_count = 1953`, `smsg_parts = 8`.
- **Read first:** the slot header and `all nodes (1000)`.
- **Known answer:** none in the tree (see "Known answers").
- **Wall and peak:** 15 min and 103 GiB (GODEBUG=disablethp=1 GOMAXPROCS=8 GOMEMLIMIT=262144MiB, on a 24-core AMD EPYC
  9254 server).

## The regression set

Cells that take paths the check's cells never take, as the steps after v0.2.0 ran them (CHANGELOG.md, v0.3.0). None
has a known-answer test: check a change on one with `wavetank compare` and two runs of the build before it as
references ("Comparing runs").

### das1 (`scenarios/regression/das1.toml`)

The data-availability sampling cell: two 1 MiB blocks as 128 column sidecars on stock gossipsub through 100 nodes,
published by a 1 Gbps builder. A tenth of the other nodes are supernodes on datacenter links; half the others hold
every blob in advance and a tenth all but the block's last; verification is batched and adaptive. It writes its
per-block trace (`das-trace`) and its network for the specification's toy simulator (`xcdump.json`).

- **Knobs:** `segment_das = "columns"`, `segment_das_supernodes`, `segment_datacenter_pct`, `segment_das_preseed`,
  `segment_das_verify_*`, `segment_das_trace`, `segment_xc_dump`.
- **Read first:** the `das proxy` setting line, then `das peerdas` (columns complete at every custodian), `das checks`,
  `das verification` and `das losses`.
- **Wall and peak:** 102 s and 3.9 GiB (GOMAXPROCS=2, on a 64-core AMD EPYC 7C13 server).

### das2 (`scenarios/regression/das2.toml`)

das1's two blocks from its 1 Gbps builder, without the preseeding and the verification costs: a fifth of the other
nodes are supernodes, each node keeps 16 custody columns, the source withholds its last 4 columns, and the
supernodes rebuild the missing cells and publish them column by column.

- **Knobs:** das1's, with `segment_das_supernodes = 20`, `segment_das_cgc = 16` (custody groups),
  `segment_das_withhold = 4`, `segment_das_recon_order = "column"`.
- **Read first:** `das withholding` (what can complete without repair, and what did), `das reconstruction`, and
  `das peerdas`.
- **Wall and peak:** 169 s and 5.5 GiB (GOMAXPROCS=2, on a 64-core AMD EPYC 7C13 server).

### xcdas (`scenarios/regression/xcdas.toml`)

The data-availability sampling cell's network written for the specification's toy simulator, and nothing run: 100
nodes, a tenth of them row reconstructors, one row subnet a node, and a repair floor of one custodian link a column.
It ends once `xcdump.json` is written, before the network is built.

- **Knobs:** `segment_xc_dump_only`, `segment_xc_dump`, and the sampling cell's settings it writes.
- **Read first:** `xcheck dump only: the resolved network (…) and the assignment, no run` and
  `xcheck dump: the network and 0 meshes -> …/xcdump.json`.
- **Wall and peak:** 0.1 s and 0.1 GiB (GOMAXPROCS=2, on a 64-core AMD EPYC 7C13 server).

### p1 (`scenarios/regression/p1.toml`)

The pair cell: two 512 KiB payloads a slot, a then b in one batch, both on the segment topic, on stock gossipsub
through 100 nodes at 50/100 Mbps.

- **Knobs:** `segment_pair = "one"`, `segment_payload_bytes = 524288`.
- **Read first:** `pair one: a p50 … ms; b p50 … ms`, each payload's completion percentiles.
- **Wall and peak:** 52 s and 3.8 GiB (GOMAXPROCS=2, on a 64-core AMD EPYC 7C13 server).

### p2 (`scenarios/regression/p2.toml`)

p1 with b on a second topic that every node joins.

- **Knobs:** `segment_pair = "topics"`.
- **Read first:** `pair topics: a p50 … ms; b p50 … ms`, as p1's pair line.
- **Wall and peak:** 44 s and 2.9 GiB (GOMAXPROCS=2, on a 64-core AMD EPYC 7C13 server).

### warm (`scenarios/regression/warm.toml`)

m1 with the warm-up: an unrelated payload of the same shape first, so that every QUIC connection has left slow start,
then the measured one. It writes the measured payload's diffusion curves (`diffusion.json`) and each node's settled
mesh (`meshdump.txt`). Its check also wrote a heap profile, which only the environment can ask for:
`SEGMENT_HEAP_PROFILE=heap`.

- **Knobs:** `segment_warmup`, `segment_diffusion_out`, `segment_mesh_dump`.
- **Read first:** the result line beside m1's, `mesh dump: … mesh ends over 100 nodes …`, and
  `per-segment curves: …`.
- **Wall and peak:** 96 s and 5.4 GiB (GOMAXPROCS=2, on a 64-core AMD EPYC 7C13 server).

### qf (`scenarios/regression/qf.toml`)

m4gsb with QUIC's initial congestion window set to 32 packets. It needs the `quicfork` build tag and a quic-go fork
that adds `SetDefaultInitialCongestionWindow` (`docs/knobs.md`, `SEGMENT_INITIAL_CWND_PACKETS`); on the default build
the cell fails.

- **Knobs:** m4gsb's, and `segment_initial_cwnd_packets = 32`.
- **Read first:** `initial congestion window: 32 packets …`, then the result line beside m4gsb's.
- **Wall and peak:** 60 s and 1.7 GiB (GOMAXPROCS=2, on a 64-core AMD EPYC 7C13 server, built with the tag).

### dgm1 (`scenarios/regression/dgm1.toml`)

m1 with the diagnostics: the diffusion curves (`diffusion.json`), every IWANT a node receives, nodes 5 and 3's pulls
of the payload (`pull.tsv`), and the connection graph once the mesh has settled (`topo.csv`).

- **Knobs:** `segment_diffusion_out`, `segment_ask_trace`, `segment_pull_trace`, `segment_pull_trace_out`,
  `segment_topo_dump`.
- **Read first:** `topology dump: …`, `pull trace node 3: …` and `pull trace node 5: …`, and
  `per-segment curves: …`.
- **Wall and peak:** 36 s and 4.7 GiB (GOMAXPROCS=2, on an AMD Ryzen 9 8945HS mini PC).

### mp (`scenarios/regression/mp.toml`)

m1 with the memory sampler: the Go runtime's memory classes and the resident set, sampled into the directory `memprof`,
with a heap profile at each new high of the live heap.

- **Knobs:** `segment_memprof`.
- **Read first:** `SEGMENT_MEMPROF: samples and heap profiles in … (high live heap … MiB)`.
- **Wall and peak:** 43 s and 4.3 GiB (GOMAXPROCS=2, on a 48-core AMD EPYC 9454 server).

### peer (`scenarios/regression/peer.toml`)

m3sg's slot with each node's peer lifecycle traced: connections, identify, and the streams each side opens.

- **Knobs:** m3sg's, and `smsg_peer_trace`.
- **Read first:** `peer trace (SMSG_PEER_TRACE): events over every node: …` and `peers at the check`.
- **Wall and peak:** 88 s and 5.6 GiB (GODEBUG=disablethp=1 GOMAXPROCS=4 GOMEMLIMIT=6144MiB, on an AMD Ryzen 9 8945HS
  mini PC).

### peerfo (`scenarios/regression/peerfo.toml`)

peer with node 7's first stream open failing: the positive control of the subnets' membership check. It exits 1 by
design: the check fails on node 7's one edge, and the peer trace names it.

- **Knobs:** peer's, and `smsg_fail_first_open = 7`.
- **Read first:** `an edge whose listed peers differ: node 7 about node …`, and the peer trace's
  `error opening new stream … injected (SMSG_FAIL_FIRST_OPEN)`.
- **Wall and peak:** 161 s and 5.6 GiB (GODEBUG=disablethp=1 GOMAXPROCS=4 GOMEMLIMIT=6144MiB, on a 48-core AMD EPYC
  9454 server).

### sgord (`scenarios/regression/sgord.toml`)

m3sg's slot with the arrivals of the aggregates' and the PTC votes' chunks recorded, one line an arrival, in
`order.tsv`.

- **Knobs:** m3sg's, and `smsg_order = "aggregates,ptc"`, `smsg_order_dump`.
- **Read first:** `arrival order, slot 1: kind aggregates (seacast-go): … pairs, … without the K-th …`.
- **Wall and peak:** 160 s and 5.8 GiB (GODEBUG=disablethp=1 GOMAXPROCS=4 GOMEMLIMIT=6144MiB, on a 48-core AMD EPYC
  9454 server).

### tl (`scenarios/regression/tl.toml`)

The small-messages example's slot with the block's and the PTC votes' arrivals recorded (`order.tsv`) and a 50 ms
timeline of data, control and arrivals per tier (`timeline.csv`).

- **Knobs:** m5off's, and `smsg_order`, `smsg_timeline_ms = 50`, `smsg_timeline_out`.
- **Read first:** `timeline (SMSG_TIMELINE_MS): …`, the `timeline, slot 1, tier …` lines and the `arrival order` lines.
- **Wall and peak:** 116 s and 8.1 GiB (GODEBUG=disablethp=1 GOMAXPROCS=4 GOMEMLIMIT=262144MiB, on a 48-core AMD EPYC
  9454 server).

### woof (`scenarios/regression/woof.toml`)

One slot's aggregates on seacast-go configured as WOOF, on 24 nodes in three tiers (down/up in Mbps: 17 at 1000/1000,
4 at 100/50, 3 at 50/15), with 8 small messages in each of 16 vote subnets on stock gossipsub, and the aggregates'
arrivals in `order.tsv`.

- **Knobs:** `smsg_sg_woof`, `smsg_sg_kinds = "aggregates"`, `segment_tiers`, `smsg_subnets = 16`, `smsg_order`.
- **Read first:** `seacast-go configured as WOOF …`, `seacast-go on Waggle, slot 1 …` and the aggregates' `arrival
  order` line.
- **Wall and peak:** 25 s and 0.7 GiB (GODEBUG=disablethp=1 GOMAXPROCS=4 GOMEMLIMIT=6144MiB, on a 48-core AMD EPYC
  9454 server).
- **On sukunrt's woof package:** `-set smsg_woof_engine=sukunrt` runs the aggregates on that package instead
  (`SMSG_WOOF_ENGINE`). The engine refuses the file's `smsg_sg_gossip_pace` and `smsg_order`, so the run clears them
  too: `-set smsg_sg_gossip_pace= -set smsg_order= -set smsg_order_dump=`. Clearing `smsg_sg_woof_push_phase_ms` and
  `smsg_sg_woof_request_delay_ms` as well runs it at EIP-8529's recommended values; read `sukunrt's woof, slot 1 …`.

## The post-quantum slot

Files that rerun the post-quantum slot comparison of the post "Efficient networking for a post-quantum slot"
(ethresear.ch topic 26514) on Wavetank, one file a protocol, each at 1,000 nodes and four slots. They take 60 to 200
GiB of memory a run: run them on a server. `wavetank shares -table` prints the post's table from their logs.

The post's cells ran on the research code Wavetank grew from. Rerun on Wavetank, each slot, kind of message and tier was
compared with those cells' logs. A reading differs when its share in time or its 99th-percentile delay falls outside
the limits set before the run: a share of 99 % or more must stay there, any other may move by 10 to 20 points
depending on the protocol, and the delay must stay between half and twice the research's. For
`gossipsub` and `whole`, a delay counts only where both shares are 90 % or more.

| file | seeds run | result |
|---|---|---|
| `seacast` | 1024, 2048, 3072 | Matches the research's cells with 21+0 columns at every seed, with one setting added (`segment_sg_source_owes_refused`). |
| `gossipsub` | 2048, 3072 | Matches at 2048. At 3072 six readings differ, in a run where other backup aggregators sent than in the research's. |
| `eip8529` | 1024, 2048, 3072 | Gives the post's column. Seven readings differ, six of them at the home tier. |
| `whole` | 1024, 2048, 3072 | Doesn't match: readings differ at every seed. In one slot 97.8 % of the payload-timeliness votes reach the home tier in time, where the post's cells have 99.8 %. |
| `gossipsub-plus` | 1024, 2048, 3072 | Gives the post's column. Three readings differ, all at the home tier: shares of 99.0 to 99.3 % that fell to 97.0 to 98.7 %. The runs came before the last changes to the request rules in v0.6.0. |

### gossipsub (`scenarios/pq-slot/gossipsub.toml`)

Every kind on stock gossipsub, with the knobs of the post's Gossipsub cells. The tiers from 100/50 Mbps down
saturate: the home tier's payload, block and votes in the aggregates fall to a few percent from slot 2 on.

- **Knobs:** `segment_arms = "whole"` (stock gossipsub, its stock heartbeat limits), `smsg_bg` (the slot's five
  kinds), `smsg_members`, `segment_tiers`; `segment_seed` for the other two seeds (2048, 3072).
- **Read first:** the `pairing digests` line, `kind aggregates, aggregators: … sent of 64` (16, more when backup
  aggregators fire), and in each slot the `by the cutoff` shares of every kind and tier.
- **Wall and peak:** Wavetank's runs took 21:35 and 24:01, and 79 and 84 GiB, at
  `smsg_parts = 40` and `GOMAXPROCS=40`.

### eip8529 (`scenarios/pq-slot/eip8529.toml`)

The aggregates on EIP-8529 at its recommended values, on sukunrt's go-waggle `woof` package, and every other kind on
stock gossipsub, with the knobs of the post's "EIP-8529 + gossipsub" cells. The engine draws at random apart from the
seed, so two runs of one seed send different aggregates (24-32 of 64 a slot at 1,000 nodes); the gossipsub kinds
saturate below 100/50 Mbps as in `gossipsub.toml`.

- **Knobs:** `gossipsub.toml`'s, plus `smsg_sg_kinds = "aggregates"`, `smsg_sg_woof = 1`, `smsg_woof_engine =
  "sukunrt"` and `smsg_seg_shapes = "aggregates:64+0"`; `segment_seed` for the other two seeds (2048, 3072).
- **Read first:** the `pairing digests` line, `seacast-go configured as WOOF …`, the engine's line `sukunrt's woof,
  slot N …` (its delivered pairs and the undelivered ones by cause), and in each slot the `by the cutoff` shares of
  every kind and tier, with `kind aggregates, votes, tier home` for the post's aggregates reading.
- **Wall and peak:** Wavetank's runs of these knobs at `smsg_parts = 96` took 9:50 to 10:05 and 127-136 GiB on 48
  threads; the research's took 8:48 to 13:07 and 125-142 GiB.

### seacast (`scenarios/pq-slot/seacast.toml`)

Every kind on seacast-go's Waggle binding configured as SEACAST, with the settings the post's SEACAST column ran with
on the old pubsub fork: push degree 2 (6 at a node of 500 Mbps or more, 2 at the source), every publisher striping
its pushes over its topic peers, and no hold on the aggregates. A source also owes each push its queue refuses as an
offer to that peer: without it a striping source at push degree 2 can leave a column chunk neither pushed nor offered,
and every member of the column then misses it. The columns are 21+0, where the post's main rows ran 21+21.

- **Knobs:** `smsg_sg_kinds` (all six kinds), `smsg_seg_shapes`, `segment_a_phase_r`, `segment_a_phase_r_fast`,
  `segment_sg_source_r = 2`, `segment_sg_source_owes_refused = "1"`, `smsg_sg_stripe_mbps = 0`,
  `smsg_sg_agg_rule = "off"`; `segment_seed` for the other two seeds (2048, 3072), and without
  `smsg_sg_agg_rule` seacast-go's own reference with pq-silver's hold.
- **Read first:** the `pairing digests` line, `seacast-go's sources stripe …`, and in each slot the `by the cutoff`
  shares of every kind and tier, and `kind aggregates, aggregators: 16 sent of 64`.
- **Wall and peak:** Wavetank's runs took 16:22 to 16:43 and 170-174 GiB at `smsg_parts = 40` and
  `GOMAXPROCS=40`.

### whole (`scenarios/pq-slot/whole.toml`)

The post's whole-message SEACAST arm: seacast.toml's settings with every message one uncoded chunk (every shape at
1+0), the heartbeat limits of 13,836 and 18,448 offer groups a peer, and every node dropping a slot's votes,
aggregates and ptc at 12 s. The payload, the block, the aggregates and the columns go in the simulation's own
encoding, a whole column with its 21 cells and their proof placeholders, and the bindings read frames up to the
longest (`waggle.Config.MaxFrameLen`, in seacast-go's Waggle binding since v0.7.0).

- **Knobs:** `smsg_seg_shapes` (every kind at 1+0), `segment_fixed_count = 1`, `smsg_expire`,
  `segment_max_ihave_messages`, `segment_max_idontwant_messages`, `segment_sg_offer_groups`; `segment_seed` for the
  other two seeds (2048, 3072).
- **Read first:** the `pairing digests` line, the `seacast-go on Waggle (SMSG_SG_KINDS)` line (each kind `as whole
  messages`, the frame bound), in each slot the `by the cutoff` shares of every kind and tier, and `seacast-go's drop
  (SMSG_EXPIRE)` with its expiries.
- **Wall and peak:** Wavetank's runs took 12:44 to 13:56 and 160-173 GiB at `smsg_parts = 40` and
  `GOMAXPROCS=40`; the research's took 11:52 to 12:58 and 120-125 GiB.

### gossipsub-plus (`scenarios/pq-slot/gossipsub-plus.toml`)

Every kind on Gossipsub-Plus: stock gossipsub with the disciplined IWANT (one announcer of an id asked at a time, the
next 200 ms later), the offer table, the commitment park (a peer that leaves an ask unanswered for 400 ms has its
IHAVEs ignored for 30 s) and paced gossip (the heartbeat's IHAVEs one per tick, 16 ticks a heartbeat), with the knobs
of the research's Gossipsub-Plus cells without the 12 s drop of late votes and ptc messages. Their headers also set
the heartbeat limits to 13,836, which neither the research build nor Wavetank reads on the whole arm: the file leaves
them out, and the arm runs at gossipsub's stock limits, as the research's did.

- **Knobs:** `segment_arms = "whole"`, `segment_iwant_discipline_ms = 200`, `segment_offer_table`,
  `segment_offer_per_peer = 18448`, `segment_ihave_park` with `_k = 1`, `_promise_ms = 400` and `_ttl_ms = 30000`,
  `segment_gossip_pace = 16`; `smsg_bg`, `smsg_members`, `segment_tiers` as in `gossipsub.toml`; `segment_seed` for
  the other two seeds (2048, 3072). Without its nine `segment_gossip_pace`, `segment_ihave_park*`,
  `segment_iwant_discipline_ms` and `segment_offer_*` lines the file is `gossipsub.toml`, but for `smsg_parts` (96
  here, as in the research's cells).
- **Read first:** the `gossipsub-plus:` setup line, the `pairing digests` line, and in each slot the `by the cutoff`
  shares of every kind and tier and the `gossipsub-plus (cell so far)` lines: the offer table's retries and what it
  recorded and refused, the broken promises and parked peers, and what paced gossip released.
- **Wall and peak:** Wavetank's runs took 9:28 to 10:15 and 60 to 63 GiB at 40 to 48 partitions on as many threads; the
  research's took 8:48 to 9:16 and 63 to 67 GiB at 96 partitions.

## PQ-Orbit's slot

Files that rerun the comparison of stock gossipsub, Gossipsub-Plus and Gossipsub-PushPull on the messages of a PQ-Orbit
slot, at 1,000 nodes and four slots. Slots 2 to 4 are read: slot 1 is the network's first and differs from the others.
Six seeds were run (1024 to 6144 in steps of 1024). A run of these files takes 28 to 58 GiB of memory, and plain gossipsub
with a missed slot up to 84 GiB: run them on a server.

One node in ten of each class is cut off (`smsg_cutoff_pct = 10`): its mesh peers send it nothing. The report has
separate lines for these nodes and the others of a class (`cut-off home, …` and `other home, …`).

**Other windows and limits.** `plus.toml`, `pushpull.toml` and `pushpull-all.toml` wait 800 ms before they ask the next
peer. `-set` changes that and the limit on announcements:

| Variant | `-set` |
|---|---|
| a window of 200 ms | `segment_iwant_discipline_ms=200`, `segment_ihave_park_promise_ms=400` |
| a measured window | the two above, and `segment_request_rules=all` |
| a window measured for each topic, from 800 ms on | `segment_request_rules=all,topics` |
| a repeated request goes to a random announcer, or to the one expected to answer soonest | `segment_ask_order=random`, or `soonest` |
| a limit of N announcements a heartbeat (`pushpull`, `pushpull-all`) | `segment_max_ihave_messages=N`, `smsg_pp_limit=N` |
| the operators and the VPS nodes ask for pushes, and every node pushes to all that ask (`pushpull-all`) | `smsg_pp_want=pools,vps` |
| the same, and a slower node pushes to two of them at most | `smsg_pp_want=pools,vps`, `smsg_pp_want_all=pools,vps` |
| the same, on top of push-pull's own two pushes | the two above, and `smsg_pp_others=share` |
| only the publisher pushes (`pushpull-all`) | `smsg_pp_r=0` |
| half of the nodes have push-pull and say so, the others run stock gossipsub (`pushpull-all`) | `smsg_adopt=50`, `smsg_pp_extension=1` |
| the same, and the others follow Gossipsub-Plus | the two above, and `smsg_adopt_others=plus` |
| the same, and every node says that it takes announcements | the three above, and `smsg_pp_say=all` |
| the same, and only the nodes below 500 Mbps say it | `smsg_adopt=50`, `smsg_adopt_others=plus`, `smsg_pp_extension=count`, `smsg_pp_say=home,mid,upper` |

**Other situations:**

| Situation | `-set` |
|---|---|
| Nobody is cut off | `smsg_cutoff_pct=` |
| One node in ten answers no request | `smsg_silent_pct=10` |
| One node in five leaves half of the requests unanswered | `smsg_failing=20:50` |
| Twelve slots, for routers that learn from their requests (slots 5 to 12 are read) | `smsg_slots=12` |
| Only one node in ten follows Gossipsub-Plus, the others run stock gossipsub (`plus.toml`) | `smsg_adopt=10` |
| Latencies 2.65 times as long | `segment_latency_scale=2.65` |
| A home node proposes the block; the operator sends the payload and the columns once it has the block | `smsg_proposer_own=1`, and in `smsg_bg` `pubs=proposer:home` for the block and `after=block` for the payload and the columns |
| Slots 2 to 4 have no block, and slot 5 has a block of 2,326,324 B; slot 5 is read | `smsg_slots=5`, and in `smsg_bg` `slots=1,5` for every kind and `slotbytes=5:2326324` for the block |

### plain (`scenarios/pq-orbit/plain.toml`)

The slot on stock gossipsub.

- **Knobs:** `smsg_bg` (the slot's other four kinds), `smsg_vote_rules = "arrival,hold"`, `smsg_publishers`,
  `smsg_cutoff_pct = 10`, `segment_tiers`; `segment_seed` for the other seeds.
- **Read first:** the `pairing digests` line, and in each slot the `by the cutoff` shares of every kind and tier, and
  the `nodes [other home]` lines with one figure a node (`smsg_node_lines`).
- **Wall and peak:** 6 min 47 s and 54.7 GiB (GODEBUG=disablethp=1 GOMAXPROCS=20 GOMEMLIMIT=262144MiB, on a 24-core AMD
  EPYC 9254 server, beside one other run).

### plus (`scenarios/pq-orbit/plus.toml`)

The slot on Gossipsub-Plus.

- **Knobs:** plain's, plus `segment_iwant_discipline_ms = 800`, `segment_offer_table`, `segment_offer_per_id = "none"`,
  `segment_request_rules`, `segment_ask_order = "last"`, `segment_ihave_park*`, `segment_gossip_pace = 16`,
  `segment_gossip_pace_peers = "spread"`, `segment_gossip_own_after_push` and `segment_gossip_own_wait = "10:1"`.
- **Read first:** plain's lines, the `gossipsub-plus:` setup line, the `gossipsub-plus (cell so far)` lines and
  `requests by kind [other home] in the slot`.
- **Wall and peak:** 4 min 58 s and 44.4 GiB (GODEBUG=disablethp=1 GOMAXPROCS=20 GOMEMLIMIT=262144MiB, on a 24-core AMD
  EPYC 9254 server, beside one other run).

### pushpull (`scenarios/pq-orbit/pushpull.toml`)

The slot on Gossipsub-Plus, with Gossipsub-PushPull for the block and the payload.

- **Knobs:** plus's, plus `smsg_pp_kinds = "block,payload"`, `smsg_pp_r = 2`, and gossipsub's limit of 10 announcements a
  heartbeat, which the sender knows (`segment_max_ihave_messages`, `smsg_pp_limit`, `segment_ihave_count = "ihave"`).
- **Read first:** plus's lines, the `gossipsub-pushpull on …` setup line, and `push-pull (cell so far)`: the pushes made
  because the limit on announcements was reached.
- **Wall and peak:** 4 min 3 s and 41.6 GiB (GODEBUG=disablethp=1 GOMAXPROCS=20 GOMEMLIMIT=262144MiB, on a 24-core AMD
  EPYC 9254 server, beside one other run).

### pushpull-all (`scenarios/pq-orbit/pushpull-all.toml`)

The slot on Gossipsub-Plus, with Gossipsub-PushPull for every message.

- **Knobs:** pushpull's, with `smsg_pp_kinds = "votes,block,payload,columns,ptc"` and a limit of 512.
- **Read first:** pushpull's lines.
- **Wall and peak:** 2 min 59 s and 28.2 GiB (GODEBUG=disablethp=1 GOMAXPROCS=20 GOMEMLIMIT=262144MiB, on a 24-core AMD
  EPYC 9254 server, beside one other run).

### one-request (`scenarios/pq-orbit/one-request.toml`)

The request rules and the slot of the PQ-Orbit simulations in Anton Nashatyrev's fork of jvm-libp2p, as near as Wavetank
gets: longer latencies, votes at 3 s from operators and VPS nodes only, the payload in 64 parts, no payload votes, and
nobody cut off. Three seeds were run (1024, 2048, 3072).

- **Knobs:** `segment_iwant_discipline_ms = 200`, `segment_offer_table`, `segment_ihave_park` with a promise of 400 ms and
  30 s without requests, `segment_idontwant_threshold = 16384`, `segment_latency_scale = 2.65`, `smsg_bg`,
  `smsg_publishers`.
- **Read first:** the second slot's lines, as Nashatyrev's report does.
- **Wall and peak:** 7 min 29 s and 56.9 GiB (GODEBUG=disablethp=1 GOMAXPROCS=20 GOMEMLIMIT=262144MiB, on a 24-core AMD
  EPYC 9254 server, beside one other run).
