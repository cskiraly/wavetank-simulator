# Changelog

## v0.9.0

- Adds Gossipsub-PushPull as an extension of gossipsub v1.3 (`SMSG_PP_EXTENSION`): a node says in its `Extensions` control
  message that it takes announcements in place of pushes, and the nodes with push-pull push to every peer that hasn't said
  so. `SMSG_PP_SAY` names the nodes that say it, with push-pull or without. The messages are really sent, when the nodes
  connect, and each slot's report checks who knows what of whom.
- Adds networks where only some nodes have push-pull and the others follow Gossipsub-Plus (`SMSG_ADOPT_OTHERS`). The
  report names the nodes with push-pull in the order of its one-figure-a-node lines.
- `SMSG_PP_LIMIT_COUNTS=control` lets a node count every RPC with a control message towards the announcement limit.
- docs/scenarios.md, "PQ-Orbit's slot", has the settings of the runs that compare who says it. All of these are off by
  default.

## v0.8.0

- Adds Gossipsub-PushPull where each node tells its peers whether it wants pushes or only announcements:
  `SMSG_PP_WANT` names the link classes whose nodes ask for pushes, `SMSG_PP_WANT_ALL` those whose nodes push to every
  mesh peer that asked, and `SMSG_PP_OTHERS=share` lets the other peers have their share of the `SMSG_PP_R` pushes. All
  are off by default. Every node knows its peers' wishes from the start, so the messages that would carry them aren't
  simulated.
- docs/scenarios.md, "PQ-Orbit's slot", has the settings of the runs that compare three ways to act on these wishes, and
  of a network where only the publisher pushes.

## v0.7.0

- Adds two orders in which a router asks the next announcer of a message (`SEGMENT_ASK_ORDER`): `random`, and `soonest`,
  which prefers the peer whose answer it expects first, from the delays and speeds of that peer's earlier answers.
- Adds nodes that leave a share of the requests made of them unanswered (`SMSG_FAILING`).
- Adds a request window measured for each topic apart (`topics` in `SEGMENT_REQUEST_RULES`).
- With an order set, each slot's report compares the routers' choices with random ones and counts the repeated requests
  that the busiest node of each class gets.
- docs/scenarios.md, "PQ-Orbit's slot", has the settings of the runs that compare the orders over twelve slots.

## v0.6.0

- Runs the rules of the Gossipsub-Plus and Gossipsub-PushPull specifications on the whole arm. New for Gossipsub-Plus: a
  request window measured from the answers a node gets (`SEGMENT_REQUEST_RULES`), a choice of the announcer to ask next
  that leaves peers that failed for last (`SEGMENT_ASK_ORDER`), offer tables that keep every announcer
  (`SEGMENT_OFFER_PER_ID`), gossip spread over the heartbeat by peer (`SEGMENT_GOSSIP_PACE_PEERS`), and a node's own
  messages announced after their pushes (`SEGMENT_GOSSIP_OWN_AFTER_PUSH`, `SEGMENT_GOSSIP_OWN_WAIT`). For
  Gossipsub-PushPull: `SMSG_PP_KINDS`, `SMSG_PP_R` and `SMSG_PP_LIMIT`. All are off by default.
- Adds what the comparison of the two needs in the small-messages cell: nodes that get no pushes (`SMSG_CUTOFF_PCT`),
  nodes that don't answer requests (`SMSG_SILENT_PCT`), votes that leave when their voter has the block
  (`SMSG_VOTE_RULES`), publishers drawn by weight over the link classes, slots without a block, a block's size in one
  slot, a proposer and a builder in different classes (`SMSG_PROPOSER_OWN`), latencies multiplied by a factor
  (`SEGMENT_LATENCY_SCALE`), and lines with one figure a node (`SMSG_NODE_LINES`).
- Adds networks where only some nodes follow the rules and the others run stock gossipsub (`SMSG_ADOPT`), with report
  lines for both groups.
- Adds PQ-Orbit's slot in `scenarios/pq-orbit/`: stock gossipsub, Gossipsub-Plus, Gossipsub-PushPull for the block and
  the payload, and for every message. docs/scenarios.md, "PQ-Orbit's slot", has the settings of the other runs.
- Adds `scenarios/pq-slot/gossipsub-plus.toml`, the Gossipsub-Plus column of the post "Efficient networking for a
  post-quantum slot". It gives the post's column. Of the readings behind it, one for each slot, kind of message and
  tier, three differ, all at the home tier.
- With the new knobs unset, the check's seven one-slot cells and `TestKnownAnswers` gave v0.5.0's results.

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
