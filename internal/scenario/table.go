// The knob table was drafted from the source by a script when the registry began, and is kept by hand.

package scenario

// table declares every knob a cell reads, once, sorted by name. The comment above each entry names its read
// sites when the table was drafted, or the refusal lists that name it.
var table = []Knob{
	// internal/harness/topology_test.go:155
	{Env: "SEGMENT_ANNOUNCE_EXTRA", Kind: "text", Doc: "the announce width beyond the mesh: sample (default; the mesh plus heartbeat gossip), none (Dlazy and GossipFactor 0: offers only along the mesh) or all (as none, and each forwarded message offered to every joined peer outside the mesh)"},
	// internal/harness/q6cell_test.go:124
	{Env: "SEGMENT_ARMS", Kind: "text", Doc: "the arms to run, comma-separated: whole (the default; stock gossipsub, refuses the old fork's knobs) or phase (only as the base of the seacast-go cells); segmented is refused"},
	// internal/harness/q6_mesh_test.go:414
	{Env: "SEGMENT_ASK_TRACE", Kind: "flag", Doc: "when set, each node logs every IWANT id it receives, classed against the message in flight (current group, a repeat ask, already queued to the asker), and the cell prints the publisher's and the relays' ask lines"},
	// internal/harness/q6cell_test.go:142
	{Env: "SEGMENT_A_PHASE_R", Kind: "text", Doc: "the phase arm's push degree r, an integer >= 0 (2): each relay pushes to r peers and announces to the rest, 0 announces everything and pushes nothing; on seacast-go it is each node's RNode"},
	// internal/harness/q6cell_test.go:160
	{Env: "SEGMENT_A_PHASE_R_FAST", Kind: "text", Doc: "a push degree r >= 1 for the relays whose own configured uplink is at least SEGMENT_A_PHASE_R_FAST_MBPS, in place of SEGMENT_A_PHASE_R (phase arm); node 0 keeps the slow degree unless the driver counts it a relay"},
	// internal/harness/q6cell_test.go:166
	{Env: "SEGMENT_A_PHASE_R_FAST_MBPS", Kind: "text", Doc: "the uplink in Mbps, an integer >= 1, at or above which a relay pushes at SEGMENT_A_PHASE_R_FAST (500); read only with SEGMENT_A_PHASE_R_FAST set"},
	// internal/harness/q6cell_test.go:89
	{Env: "SEGMENT_A_PHASE_R_SOURCE", Kind: "refused", Doc: "refused: the publisher's push degree r (>= 1) for its own messages in place of SEGMENT_A_PHASE_R, the other mesh peers announced; whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/q6cell_test.go:89
	{Env: "SEGMENT_A_PHASE_R_SOURCE_QUOTA", Kind: "refused", Doc: "refused: at most q frames of a group the publisher pushes to each mesh peer, the rest offered to the least-loaded peers; whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/payload_seacastgo_test.go:262
	{Env: "SEGMENT_A_PHASE_SRC_CONNS", Kind: "flag", Doc: "when set, on seacast-go's gossipsub binding every node is a striping source: it pushes each chunk it publishes to peers among every subscribed topic peer, not its mesh; unused on Waggle, refused on the whole arm"},
	// internal/harness/q6cell_test.go:89
	{Env: "SEGMENT_A_PHASE_SRC_OFFER_PACE_MS", Kind: "refused", Doc: "refused: ms after publish at which the publisher's held offers have named the group's need, as a relay's holding grows; whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/topology_test.go:525
	{Env: "SEGMENT_A_REGIME_RTT_MS", Kind: "duration", Default: "50*time.Millisecond", Doc: "the round trip in ms over which SEGMENT_A_REGIME_RULE divides a node's wire time for the payload (50)"},
	// internal/harness/topology_test.go:518
	{Env: "SEGMENT_A_REGIME_RULE", Kind: "flag", Doc: "when set, each phase-arm node picks its push degree from R, the payload's wire time on its own uplink over SEGMENT_A_REGIME_RTT_MS: 4 for R <= 0.85, 3 for R <= 1.3, 2 above; needs SEGMENT_PAYLOAD_BYTES"},
	// internal/segments/cpu_bench_test.go:231
	{Env: "SEGMENT_BENCH_ANY_PROCS", Kind: "flag", Doc: "when set, BenchmarkCPU runs at any GOMAXPROCS; unset, it fails unless GOMAXPROCS is 1, since its CPU column is measured on one thread"},
	// internal/segments/cpu_bench_test.go:246, internal/segments/cpu_bench_test.go:318
	{Env: "SEGMENT_BENCH_CODES", Kind: "list", Doc: "the codes BenchmarkCPU runs, comma-separated: table, gf8lib, leo8, leo16, plain (unset: all)"},
	// internal/segments/cpu_bench_test.go:240
	{Env: "SEGMENT_BENCH_SHAPES", Kind: "list", Doc: "the shapes of the tuning grid BenchmarkCPU runs, comma-separated as <payload KiB>:<K>, for example 1024:64 (unset: all)"},
	// internal/segments/cpu_bench_test.go:363
	{Env: "SEGMENT_BENCH_TABLES", Kind: "flag", Doc: "when set, run TestLeopardTables, which reports what the Leopard library's GF(2^16) tables cost at first use; unset, it is skipped"},
	// internal/harness/q6_mesh_test.go:397, internal/harness/topology_test.go:125
	{Env: "SEGMENT_BG_INTERVAL_MS", Kind: "duration", Default: "0", Doc: "background traffic: every node publishes a random message of SEGMENT_BG_MSG_BYTES on a topic of its own every this many ms (unset or 0: none); refused beside the seacast-go payload"},
	// internal/harness/q6_mesh_test.go:812
	{Env: "SEGMENT_BG_LEADIN_MS", Kind: "duration", Default: "0", Doc: "with background traffic on, wait this many ms of virtual time after it starts before the measured publish, so the payload meets loaded queues (0)"},
	// internal/harness/topology_test.go:119
	{Env: "SEGMENT_BG_MSG_BYTES", Kind: "text", Doc: "the size in bytes of each background message, an integer > 0 (8192), random so compression cannot shrink it; read with SEGMENT_BG_INTERVAL_MS"},
	// internal/harness/topology_test.go:465
	{Env: "SEGMENT_BUILDER_UP_MBPS", Kind: "mbps", Default: "0", Doc: "give node 0, the publisher, a symmetric link of this many Mbps (the builder class); 0 or unset leaves it on the other nodes' link"},
	// internal/harness/memprof_test.go:203
	{Env: "SEGMENT_CHUNKED_WRITE", Kind: "text", Doc: "1 or unset: with 1, each outbound RPC over 512 KiB is written in pieces of at most 512 KiB, each marshalled just before its write, and smaller ones from a buffer of their exact size; the stream's bytes are the same"},
	// internal/harness/payload_seacastgo_test.go:259, internal/harness/q6cell_test.go:193, internal/harness/smallmsg_test.go:1186
	{Env: "SEGMENT_COMPRESS_FIRST", Kind: "flag", Doc: "when set, snappy-compress the payload before it is segmented and coded, so parity is over compressed bytes (seacast-go's descriptor says snappy); the whole arm keeps the raw payload"},
	// internal/harness/payload_seacastgo_test.go:81, internal/harness/q6cell_test.go:98
	{Env: "SEGMENT_CONTROL_COALESCE", Kind: "refused", Doc: "refused: when set, a control-only RPC folds into the control-only RPC already queued for that peer; whole-arm and SEGMENT_SEACASTGO_PAYLOAD cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/das_test.go:155
	{Env: "SEGMENT_DAS", Kind: "text", Doc: "columns or unset: with columns, a block runs as 128 column sidecars on stock gossipsub, a topic each, every node subscribed to its custody columns; whole arm only (SEGMENT_ARMS=whole)"},
	// internal/harness/das_test.go:201
	{Env: "SEGMENT_DAS_CELL_BYTES", Kind: "int", Default: "2048", Doc: "the bytes of each cell of the SEGMENT_DAS block (2048)"},
	// internal/harness/das_test.go:202
	{Env: "SEGMENT_DAS_CGC", Kind: "int", Default: "8", Doc: "custody columns per node (one column per custody group)"},
	// internal/harness/das_test.go:218
	{Env: "SEGMENT_DAS_CONTROL", Kind: "refused", Doc: "refused: when set, the source also publishes one tampered cell of column 0 per block, which the stub verifiers must reject; DAS cells refuse it (a setting of the phase arm's cells or old SEACAST's path, which stay in the simulator's Prysm checkout)"},
	// internal/harness/das_test.go:219
	{Env: "SEGMENT_DAS_FAULT", Kind: "refused", Doc: "refused: claim, hoard or hoardm: old SEACAST's faults on the SEGMENT_FAIL_WITHHOLD_PCT set (a liar also withholds, a hoarder does not); DAS cells refuse it (a setting of old SEACAST's path, which stays in the simulator's Prysm checkout)"},
	// internal/harness/das_test.go:203
	{Env: "SEGMENT_DAS_FLOOR", Kind: "int", Default: "6", Doc: "custodian links a node keeps per custody column, or all there are"},
	// internal/harness/das_test.go:218
	{Env: "SEGMENT_DAS_PAYLOAD", Kind: "refused", Doc: "refused: 1 or first: the segmented payload published on the segment topic beside the block's columns (first: that topic joined before the columns); DAS cells refuse it (a setting of the phase arm's cells, which stay in the simulator's Prysm checkout)"},
	// internal/harness/das_test.go:296
	{Env: "SEGMENT_DAS_PRESEED", Kind: "text", Doc: "full,miss1 in percent (summing to at most 100): the share of the other nodes holding every blob, and every blob but the block's last; each publishes its own columns SEGMENT_DAS_PRESEED_MS after the block"},
	// internal/harness/das_test.go:207
	{Env: "SEGMENT_DAS_PRESEED_MS", Kind: "int", Default: "100", Doc: "the delay in ms after the block at which a pre-seeded node publishes its own columns (100); must stay below the deadline, SEGMENT_DEADLINE_MS"},
	// internal/harness/das_test.go:233
	{Env: "SEGMENT_DAS_PULL_TRACE", Kind: "flag", Doc: "refused under SEGMENT_DAS: the column pull trace's tracer stays in the simulator's Prysm checkout, so Wavetank writes no pull trace"},
	// internal/harness/das_test.go:243
	{Env: "SEGMENT_DAS_RECONSTRUCTORS", Kind: "int", Default: "0", Doc: "percent of the other nodes custodying 64 columns (row reconstructors)"},
	// internal/harness/das_test.go:209
	{Env: "SEGMENT_DAS_RECON_JITTER_MS", Kind: "int", Default: "200", Doc: "the most a supernode's reconstruction publish is delayed in ms beyond SEGMENT_DAS_RECON_MS (200); their sum must stay below the deadline"},
	// internal/harness/das_test.go:208
	{Env: "SEGMENT_DAS_RECON_MS", Kind: "int", Default: "1000", Doc: "the delay in ms after the block at which a supernode holding half the columns publishes the cells of the rest, plus up to SEGMENT_DAS_RECON_JITTER_MS, or when it reaches half if later (1000)"},
	// internal/harness/das_test.go:260
	{Env: "SEGMENT_DAS_RECON_ORDER", Kind: "text", Doc: "row (default) or column: the order in which a supernode publishes its rebuilt cells, row by row as it rebuilds them or column by column"},
	// internal/harness/das_test.go:224
	{Env: "SEGMENT_DAS_RECON_PUSH", Kind: "refused", Doc: "refused: the supernodes' own push degree (0: the arm's); DAS cells refuse a value above 0 (a setting of the phase arm's cells or old SEACAST's path, which stay in the simulator's Prysm checkout)"},
	// internal/harness/das_test.go:218
	{Env: "SEGMENT_DAS_REPAIR_BUDGET", Kind: "refused", Doc: "refused: when set, a rebuilt chunk of an eager type is pushed to RNode of the peers lacking it and offered to the rest, as its source does; DAS cells refuse it (a setting of old SEACAST's path, which stays in the simulator's Prysm checkout)"},
	// internal/harness/das_test.go:244
	{Env: "SEGMENT_DAS_REPAIR_FLOOR", Kind: "int", Default: "0", Doc: "custodian links a row member keeps per column it does not custody (the rebuilders' fanout, protocol-v2.md §4.6), drawn after the floors"},
	// internal/harness/das_test.go:218
	{Env: "SEGMENT_DAS_REPAIR_REASK", Kind: "refused", Doc: "refused: when set, the repair sample re-asks a lost cell of another custodian; DAS cells refuse it (a setting of old SEACAST's path, which stays in the simulator's Prysm checkout)"},
	// internal/harness/das_test.go:218
	{Env: "SEGMENT_DAS_REPAIR_SAMPLE", Kind: "refused", Doc: "refused: the repair sample's steps S1:L1,S2:L2,...: S cells of a row the member lacks asked of custodians, at most L missing ending the duty (unset: off); DAS cells refuse it (a setting of old SEACAST's path, which stays in the simulator's Prysm checkout)"},
	// internal/harness/das_test.go:239
	{Env: "SEGMENT_DAS_REPAIR_TO", Kind: "text", Doc: "push or unset: where old SEACAST's path sent rebuilt cells; under SEGMENT_DAS any other value is refused, since that path stays in the simulator's Prysm checkout"},
	// internal/harness/das_test.go:200
	{Env: "SEGMENT_DAS_ROWS", Kind: "int", Default: "32", Doc: "blobs per block of SEGMENT_DAS, so cells per column (32)"},
	// internal/harness/das_test.go:245
	{Env: "SEGMENT_DAS_ROWS_MODE", Kind: "text", Doc: "live (default) or floors, the latter needing SEGMENT_DAS_ROW_SUBNETS; Wavetank checks the value and reads it no further"},
	// internal/harness/das_test.go:242
	{Env: "SEGMENT_DAS_ROW_SUBNETS", Kind: "int", Default: "0", Doc: "one designated row subnet per node (EIP-8371's get_row_subnet over the node id), none for the source"},
	// internal/harness/das_test.go:224
	{Env: "SEGMENT_DAS_SAMPLERS", Kind: "refused", Doc: "refused: percent of nodes that sample instead of custodying (0: none); DAS cells refuse a value above 0 (the samplers ran on old SEACAST's path, which stays in the simulator's Prysm checkout)"},
	// internal/harness/das_test.go:236
	{Env: "SEGMENT_DAS_SAMPLE_COVER", Kind: "int", Default: "0", Doc: "a coverage floor for the samplers, which stay in the simulator's Prysm checkout: under SEGMENT_DAS a value above 0 is refused (0)"},
	// internal/harness/das_test.go:204
	{Env: "SEGMENT_DAS_SOURCE_FLOOR", Kind: "int", Default: "2", Doc: "custodian links the source keeps per column"},
	// internal/harness/das_test.go:206
	{Env: "SEGMENT_DAS_SUPERNODES", Kind: "int", Default: "0", Doc: "that share of the other nodes, the first by index (the datacenter block, when SEGMENT_DATACENTER_PCT is the same), custodies every column and, holding half of them, publishes the cells of the rest SEGMENT_DAS_RECON_MS (1000) after the block plus up to SEGMENT_DAS_RECON_JITTER_MS (200), or when it reaches half if later"},
	// internal/harness/das_test.go:212
	{Env: "SEGMENT_DAS_TRACE", Kind: "text", Doc: "per block, write prefix.m<block>.tsv.gz: each node's first copy of each message (its validator's entry, its verdict, its sender), each reconstruction, each column's completion (dasTrace)"},
	// internal/harness/das_test.go:283
	{Env: "SEGMENT_DAS_VERIFY_ADAPT", Kind: "text", Doc: "the wait only while another call of the node runs: an idle CPU starts at once, a busy one batches what queues behind it"},
	// internal/harness/das_test.go:278
	{Env: "SEGMENT_DAS_VERIFY_BATCH", Kind: "int", Default: "0", Doc: "0: one message a call (Prysm's per-sidecar check); n: a free worker takes every waiting message while their cells fit in n"},
	// internal/harness/das_test.go:267
	{Env: "SEGMENT_DAS_VERIFY_US", Kind: "text", Doc: "price KZG verification: a call costs f + p per cell (µs of virtual time), c-kzg's verify_cell_kzg_proof_batch; unset is free"},
	// internal/harness/das_test.go:279
	{Env: "SEGMENT_DAS_VERIFY_WAIT_US", Kind: "int", Default: "0", Doc: "with a batch, a call starts this long after its oldest message arrived unless a full batch waits: CPU for latency"},
	// internal/harness/das_test.go:277
	{Env: "SEGMENT_DAS_VERIFY_WORKERS", Kind: "int", Default: "4", Doc: "calls a node runs at once"},
	// internal/harness/das_test.go:205
	{Env: "SEGMENT_DAS_WITHHOLD", Kind: "int", Default: "0", Doc: "the source does not publish the last k columns"},
	// internal/harness/topology_test.go:488
	{Env: "SEGMENT_DATACENTER_MBPS", Kind: "mbps", Default: "1000*simlibp2p.OneMbps", Doc: "the symmetric link in Mbps of the datacenter block set by SEGMENT_DATACENTER_PCT (1000)"},
	// internal/harness/topology_test.go:567
	{Env: "SEGMENT_DATACENTER_PCT", Kind: "text", Doc: "the percent (0-100) of the non-publisher nodes in the datacenter block, the first by index from node 1, on SEGMENT_DATACENTER_MBPS links; not with SEGMENT_TIERS"},
	// internal/harness/topology_test.go:1050
	{Env: "SEGMENT_DEADLINE_MS", Kind: "text", Doc: "the completion deadline in ms (4000) that the rate@ readings report against; it does not stop the run, and the SEGMENT_DAS delays must stay below it"},
	// internal/harness/topology_test.go:861
	{Env: "SEGMENT_DEGREE", Kind: "text", Doc: "the degree of the random regular connectivity graph (20), clamped below n, lowered by one to keep n times d even, at least 2; it must exceed gossipsub's Dhi"},
	// internal/harness/q6cell_test.go:99
	{Env: "SEGMENT_DELAY_SPLIT", Kind: "refused", Doc: "refused: when set, report the hose window's delay per frame split into forward (pop to arrival) and reverse (arrival to ack); whole-arm cells refuse it (a report on the old pubsub fork's dispatch ledger, kept in the simulator's Prysm checkout)"},
	// internal/harness/topology_test.go:328
	{Env: "SEGMENT_DET_RAND", Kind: "flag", Doc: "when set, pin gossipsub's mesh draw to the topology seed: each node gets a shuffle source seeded from the seed and its index"},
	// internal/harness/diffusioncurve_test.go:28
	{Env: "SEGMENT_DIFFUSION", Kind: "flag", Doc: "when set, record per node and segment when it first held the segment and when it first heard of it (delivery, IHAVE, IWANT or IDONTWANT naming its id); refused under SEGMENT_DAS"},
	// internal/harness/diffusioncurve_test.go:32
	{Env: "SEGMENT_DIFFUSION_OUT", Kind: "text", Doc: "with SEGMENT_DIFFUSION, write the cell's curves as JSON to this path (path.m<msg> for messages after the first), one row per node of first-held and first-heard seconds"},
	// internal/harness/payload_seacastgo_test.go:82, internal/harness/q6cell_test.go:96
	{Env: "SEGMENT_DISPATCH_CREDITS", Kind: "refused", Doc: "refused: A[,sticky]: a node feeds at most A peers at a time, a slot kept while the peer's queue has data (sticky) or rotated to the longest waiter; whole-arm and SEGMENT_SEACASTGO_PAYLOAD cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/multimessage_test.go:96, internal/harness/payload_seacastgo_test.go:82, internal/harness/q6cell_test.go:97, internal/harness/smallmsg_test.go:492
	{Env: "SEGMENT_DISPATCH_CREDITS_SOURCE", Kind: "refused", Doc: "refused: A[,sticky]: SEGMENT_DISPATCH_CREDITS for the publisher alone; whole-arm, SEGMENT_SEACASTGO_PAYLOAD and small-messages cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/q6_mesh_test.go:85, internal/harness/topology_test.go:450, internal/harness/topology_test.go:452
	{Env: "SEGMENT_DOWN_MBPS", Kind: "mbps", Default: "0", Doc: "the nodes' downlink in Mbps: with it or SEGMENT_UP_MBPS set the link is asymmetric, an unset uplink falling back to SEGMENT_MESH_MBPS and an unset downlink to 10 times the uplink"},
	// internal/harness/das_test.go:179, internal/harness/topology_test.go:906
	{Env: "SEGMENT_FAIL_IDW_SPOOF_PCT", Kind: "int", Doc: "percent (1 to 99) of the non-publisher nodes drawn as IDONTWANT spoofers, which in the old pubsub fork claimed every id announced to them; the set is drawn (not waited for, counted as attackers) but no node spoofs; DAS, SEGMENT_SEACASTGO_PAYLOAD and small-messages cells refuse it"},
	// internal/harness/xcheck_test.go:250, internal/harness/xcheck_test.go:356, internal/harness/xcheck_test.go:515
	{Env: "SEGMENT_FAIL_MUTE", Kind: "flag", Doc: "when set, the cross-check dump marks the withholder set (SEGMENT_FAIL_WITHHOLD_PCT) mute, and inv_fault counts the HAVE bitmaps and IDONTWANT ids they send; Wavetank itself mutes no node"},
	// internal/harness/xcheck_test.go:252, internal/harness/xcheck_test.go:358
	{Env: "SEGMENT_FAIL_NO_ACK", Kind: "flag", Doc: "when set, the cross-check dump's records mark the withholder set (SEGMENT_FAIL_WITHHOLD_PCT) as sending no acks (noack); Wavetank itself withholds no ack"},
	// internal/harness/topology_test.go:915
	{Env: "SEGMENT_FAIL_PUBLISH_NARROW", Kind: "text", Doc: "w:h: the publisher does not send the last w ids; h honest holders publish them right after the batch, the first of the slow block if the cell has one, else of all nodes"},
	// internal/harness/topology_test.go:949
	{Env: "SEGMENT_FAIL_PUBLISH_WITHHOLD", Kind: "text", Doc: "an integer w from 1 to the frame count minus 1: the publisher never sends w frame indices, ranked by a hash of the seed, so the set is the same across arms"},
	// internal/harness/topology_test.go:180
	{Env: "SEGMENT_FAIL_QUEUE_SIZE", Kind: "text", Doc: "gossipsub's per-peer outbound queue depth, an integer > 0 (production's 600), lowered so slowed writers overflow it; unlike the other SEGMENT_FAIL_ knobs it runs beside seacast-go"},
	// internal/harness/xcheck_test.go:249, internal/harness/xcheck_test.go:355, internal/harness/xcheck_test.go:514
	{Env: "SEGMENT_FAIL_RELAY_SILENCE", Kind: "flag", Doc: "when set, the cross-check dump marks the withholder set (SEGMENT_FAIL_WITHHOLD_PCT) silent, and inv_fault counts every push and answer they send; Wavetank itself silences no relay"},
	// internal/harness/xcheck_test.go:251, internal/harness/xcheck_test.go:357
	{Env: "SEGMENT_FAIL_UNDERREPORT", Kind: "flag", Doc: "when set, the cross-check dump's records mark the withholder set (SEGMENT_FAIL_WITHHOLD_PCT) as under-reporting; Wavetank itself makes no node under-report"},
	// internal/harness/das_test.go:179, internal/harness/das_test.go:182, internal/harness/topology_test.go:900
	{Env: "SEGMENT_FAIL_WITHHOLD_PCT", Kind: "int", Doc: "percent (1 to 99) of the non-publisher nodes drawn as withholders, which in the old pubsub fork answered no IWANT (or late); the set is drawn (counted as attackers and as the dump's faulty nodes) but no node withholds; DAS, SEGMENT_SEACASTGO_PAYLOAD and small-messages cells refuse it"},
	// internal/harness/xcheck_test.go:516
	{Env: "SEGMENT_FAIL_WITHHOLD_SLOW_MS", Kind: "flag", Doc: "when set, inv_fault does not count the withholders' answers as faults (slow withholding answers late); its value is not read"},
	// internal/harness/q6cell_test.go:203
	{Env: "SEGMENT_FIXED_COUNT", Kind: "text", Doc: "an integer K > 0: cut the payload into exactly K segments whatever its length, in place of SEGMENT_SIZE_BYTES; read only when a segmented form is built (the phase arm or SEGMENT_WARMUP)"},
	// internal/network/links.go:30
	{Env: "SEGMENT_FLOW_BUCKETS", Kind: "text", Doc: "the FQ-CoDel queues simnet gives each link, an integer > 0; unset leaves simnet's 128, and 1 makes one CoDel queue per link, as Shadow's one queue per host socket"},
	// internal/harness/smallmsg_test.go:503
	{Env: "SEGMENT_GATE", Kind: "refused", Doc: "refused: the prefix of the old receiver authority gate's knobs; TestSmallMessages refuses every variable whose name starts with SEGMENT_GATE, this one included, and no Wavetank cell reads them"},
	// internal/harness/payload_seacastgo_test.go:252
	{Env: "SEGMENT_GOSSIP_PACE", Kind: "text", Doc: "paced gossip on seacast-go's payload path: an integer k >= 1, a node queues its offers and sends one each heartbeat/k (unset: unpaced); refused on the whole arm"},
	// internal/harness/payload_seacastgo_test.go:84, internal/harness/q6cell_test.go:95
	{Env: "SEGMENT_GOSSIP_PACE_HOSE", Kind: "refused", Doc: "refused: when set, a paced IHAVE goes out only while the node's hose window has a free data slot (with SEGMENT_GOSSIP_PACE and SEGMENT_HOSE); whole-arm and SEGMENT_SEACASTGO_PAYLOAD cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/pair_test.go:92, internal/harness/payload_seacastgo_test.go:83, internal/harness/q6cell_test.go:93
	{Env: "SEGMENT_GROUP_PUSH", Kind: "refused", Doc: "refused: when set, a node stops pushing a group's members to a peer whose IDONTWANTs show enough distinct members to complete, and announces instead; whole-arm and SEGMENT_SEACASTGO_PAYLOAD cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/q6cell_test.go:94
	{Env: "SEGMENT_GROUP_PUSH_PROJECT", Kind: "refused", Doc: "refused: when set, SEGMENT_GROUP_PUSH's veto also counts the pusher's own frames in flight to the peer; whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/q6cell_test.go:90
	{Env: "SEGMENT_HAVE_BITMAP", Kind: "refused", Doc: "refused: 1, idontwant, ihave or both: one HAVE bitmap per group, keyed by its root, in place of one IDONTWANT (or IHAVE) per segment; whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/q6cell_test.go:90
	{Env: "SEGMENT_HAVE_COMPLETE", Kind: "refused", Doc: "refused: when set, a node that completed a group announces a HAVE of every index, the frames it never received included; whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/q6cell_test.go:90
	{Env: "SEGMENT_HAVE_DISPATCH", Kind: "refused", Doc: "refused: cancel, attach or both: the writer drops a queued frame the peer has since announced, and/or carries a pending HAVE on the next RPC out; whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/payload_seacastgo_test.go:84, internal/harness/q6cell_test.go:92
	{Env: "SEGMENT_HAVE_PAIR_ORDER", Kind: "refused", Doc: "refused: tie, first, ntie or nfirst: each writer pops by a hash of (frame, self, peer), or (frame, self) in the n-modes, as rarest-first's tie-break or as the primary key; whole-arm and SEGMENT_SEACASTGO_PAYLOAD cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/das_test.go:177, internal/harness/pair_test.go:91, internal/harness/payload_seacastgo_test.go:84, internal/harness/q6cell_test.go:91
	{Env: "SEGMENT_HAVE_PREDICT_MS", Kind: "refused", Doc: "refused: H ms: a node sends its full IDONTWANT bitmap once the frames it still needs are what its arrival rate delivers in H ms; whole-arm, SEGMENT_SEACASTGO_PAYLOAD and DAS cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/das_test.go:177, internal/harness/pair_test.go:91, internal/harness/q6cell_test.go:91
	{Env: "SEGMENT_HAVE_PREDICT_PEER", Kind: "refused", Doc: "refused: f > 0: SEGMENT_HAVE_PREDICT_MS's claim timed per pusher, at f × that pusher's one-way delay (half its minimum RTT); whole-arm and DAS cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/payload_seacastgo_test.go:83, internal/harness/q6cell_test.go:91
	{Env: "SEGMENT_HAVE_PROJECT", Kind: "refused", Doc: "refused: fan-in f: the writer drops a queued frame when the peer's announced indices plus f times the frames sent beyond them reach the completion count; whole-arm and SEGMENT_SEACASTGO_PAYLOAD cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/q6cell_test.go:91
	{Env: "SEGMENT_HAVE_RAREST", Kind: "refused", Doc: "refused: when set, the writer pops the rarest queued frame first (with SEGMENT_HAVE_DISPATCH); whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/heapprof_test.go:26, internal/harness/heapprof_test.go:53
	{Env: "SEGMENT_HEAP_PROFILE", Kind: "text", Doc: "a path prefix: after each message's report, force a collection and write <prefix>.m<msg>.heap; a real-time watcher also writes <prefix>.peak.heap at each new live-heap peak (by 5 %)", EnvOnly: true},
	// internal/harness/gossippace_test.go:46, internal/harness/gossippace_test.go:69, internal/harness/payload_seacastgo_waggle_test.go:371, internal/harness/smallmsg_test.go:2093, internal/harness/smallsg_
	{Env: "SEGMENT_HEARTBEAT_PHASE", Kind: "text", Doc: "(default) each node's first heartbeat at a phase in [0, heartbeat), drawn from the seed and the node index"},
	// internal/harness/q6cell_test.go:94
	{Env: "SEGMENT_HOSE", Kind: "refused", Doc: "refused: passive or on: the hose rate control's window records only, or gates data pops, every node acknowledging the frames it receives; whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/smallmsg_test.go:431
	{Env: "SEGMENT_HOSE_SHARE", Kind: "refused", Doc: "refused: fifo, strict, fair or edf: a sharing rule at the hose window between the kinds of SMSG_T0_KINDS or SMSG_SEG_KINDS, by each message's deadline; TestSmallMessages refuses it (the old pubsub fork's per-kind mechanisms stay in the simulator's Prysm checkout)"},
	// internal/harness/multimessage_test.go:96, internal/harness/smallmsg_test.go:492
	{Env: "SEGMENT_HOSE_SOURCE_ONLY", Kind: "refused", Doc: "refused: when set with SEGMENT_HOSE, only the publisher has a hose window, every node acknowledging; small-messages cells and cells whose publisher is not node 0 refuse it (it is about node 0 as the source); no other cell reads it"},
	// internal/harness/topology_test.go:167
	{Env: "SEGMENT_IDONTWANT_THRESHOLD", Kind: "text", Doc: "the message size in bytes above which gossipsub emits IDONTWANT, an integer >= 0 (unset: the Prysm value, 1024); 0 removes the size floor"},
	// internal/harness/payload_seacastgo_test.go:81, internal/harness/q6cell_test.go:96
	{Env: "SEGMENT_IDW_PRUNE", Kind: "refused", Doc: "refused: when set, an IDONTWANT also removes the copies already queued to its sender and not yet written; whole-arm and SEGMENT_SEACASTGO_PAYLOAD cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/q6cell_test.go:96
	{Env: "SEGMENT_IHAVE_PARK", Kind: "refused", Doc: "refused: when set, with SEGMENT_IWANT_DISCIPLINE_MS, each ask is a promise with a deadline, and a peer that breaks k of them has its announcements parked for a time; whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/payload_seacastgo_test.go:481, internal/harness/payload_seacastgo_test.go:537
	{Env: "SEGMENT_IHAVE_PARK_PROMISE_MS", Kind: "duration", Doc: "seacast-go's PROMISE in ms: if an asked chunk has not arrived this long after the ask, the peer is parked for the group (unset: 3/4 of the ask window, SEGMENT_IWANT_DISCIPLINE_MS)"},
	// internal/harness/payload_seacastgo_test.go:482
	{Env: "SEGMENT_IHAVE_PARK_TTL_MS", Kind: "duration", Default: "30*time.Second", Doc: "PARK_TTL of seacast-go's nodes, in ms (30 s): how long a peer that broke a promise to answer an ask stays parked for that chunk's group; the WOOF arm (SMSG_SG_WOOF) sets its own"},
	// internal/harness/transportwarmup_test.go:76
	{Env: "SEGMENT_INITIAL_CWND_PACKETS", Kind: "text", Doc: "set QUIC's initial congestion window, in packets (a whole number >= 1; 32, 40 KiB, is quic-go's own); unset leaves quic-go's value. Needs the quic-go fork and the quicfork build tag, else the cell fails"},
	// internal/harness/memprof_test.go:210
	{Env: "SEGMENT_INTERN", Kind: "text", Doc: "1: one canonical copy of each received payload's content, shared by every node, in the pubsub fork (no byte on a wire changes); each slot's end reports the table and fails the cell if a shared copy was written. Unset: off"},
	// internal/harness/memprof_test.go:196
	{Env: "SEGMENT_INTERN_EARLY", Kind: "text", Doc: "1: look each payload up by its length and first bytes as they arrive, so one equal to a canonical copy never gets a buffer of its own; needs SEGMENT_INTERN=1 and SEGMENT_STREAMED_READ (1 or check). Unset: off"},
	// internal/harness/payload_seacastgo_test.go:440, internal/harness/payload_seacastgo_test.go:536, internal/harness/xcheck_test.go:415
	{Env: "SEGMENT_IWANT_DISCIPLINE_MS", Kind: "text", Doc: "the ask window (IWANT_WINDOW) of seacast-go's nodes, in ms (200), which also sets the promise's default (3/4 of it); the cross-check's overlap count uses it as its window (unset or 0: none). The whole arm refuses it; the WOOF arm sets its own"},
	// internal/harness/shadow_node_test.go:392, internal/harness/smallparts_test.go:67, internal/harness/topodump_test.go:46, internal/harness/topology_test.go:274, internal/harness/topology_test.go:281, in
	{Env: "SEGMENT_LATENCY_MODEL", Kind: "text", Doc: "the one-way latency between nodes: uniform (default; every pair at the cell's delay, 25 ms) or geo (nodes in five regions drawn by SEGMENT_SEED, inter-region delays plus up to +/-20% per-pair jitter, pair mean near 62 ms)"},
	// internal/harness/q6_mesh_test.go:61
	{Env: "SEGMENT_LATENCY_SWEEP", Kind: "flag", Doc: "when set, TestQ6RealisticMesh runs each point at a one-way latency of 5 ms as well as the default 25 ms"},
	// internal/harness/das_test.go:179, internal/harness/payload_seacastgo_test.go:83, internal/harness/q6cell_test.go:92
	{Env: "SEGMENT_LINK_DISCLOSE", Kind: "refused", Doc: "refused: budget B: every node tells each peer at most B frames of a group beyond those they exchanged, until it completes the group; whole-arm, SEGMENT_SEACASTGO_PAYLOAD and DAS cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/q6cell_test.go:94
	{Env: "SEGMENT_LINK_ENFORCE", Kind: "refused", Doc: "refused: when set, SEGMENT_LINK_MOD's link filter is bilateral: announcements over inactive mesh links are declined and pushes over them counted; whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/q6cell_test.go:94
	{Env: "SEGMENT_LINK_MOD", Kind: "refused", Doc: "refused: m >= 2: each (segment, mesh link) pair is active with probability 1/m by a symmetric hash, for an effective degree of mesh/m per segment; whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/topology_test.go:643
	{Env: "SEGMENT_MAX_IDONTWANT_MESSAGES", Kind: "text", Doc: "the IDONTWANT frames a peer may send in a heartbeat on the phase arm's gossipsub (a whole number >= 1; unset: stock 1,000); a frame past it is ignored whole"},
	// internal/harness/payload_seacastgo_test.go:437, internal/harness/topology_test.go:632
	{Env: "SEGMENT_MAX_IHAVE_MESSAGES", Kind: "text", Doc: "the IHAVE frames accepted from a peer in a heartbeat (a whole number >= 1; unset: 4096, raised from gossipsub's 10), on the phase arm's gossipsub and as seacast-go's nodes' MAX_IHAVE_MESSAGES; the WOOF arm sets its own"},
	// internal/harness/memprof_test.go:56
	{Env: "SEGMENT_MEMPROF", Kind: "text", Doc: "a directory: sample the Go runtime's memory classes and the RSS every SEGMENT_MEMPROF_MS of wall time into mem.tsv, with heap profiles at each new high of the live heap (heap-max.pprof) and at each named phase (heap-<n>-<phase>.pprof)"},
	// internal/harness/memprof_test.go:61
	{Env: "SEGMENT_MEMPROF_MS", Kind: "text", Doc: "the memory sampler's interval under SEGMENT_MEMPROF, in ms of wall time (1000; at least 10)"},
	// internal/harness/topology_test.go:174
	{Env: "SEGMENT_MESH_D", Kind: "text", Doc: "the gossipsub mesh degree D (a whole number >= 1), with Dlo, Dhi and Dout derived from it; Dlazy stays at its default. Unset: production's D (8)"},
	// internal/harness/meshdump_test.go:29
	{Env: "SEGMENT_MESH_DUMP", Kind: "text", Doc: "a path or log: write each node's settled mesh as a gzip'd CSV (node,peer,owd_ms,graft_ms,node_region,peer_region,mutual), one row per mesh end, with summary lines; log writes the summary lines alone"},
	// internal/harness/q6_mesh_test.go:74, internal/harness/topology_test.go:454, internal/harness/topology_test.go:460
	{Env: "SEGMENT_MESH_MBPS", Kind: "text", Doc: "every node's symmetric link rate, in Mbps (50); TestQ6RealisticMesh takes a comma-separated list and runs each rate. Also the uplink when only SEGMENT_DOWN_MBPS is set; SEGMENT_TIERS refuses it"},
	// internal/harness/q6_mesh_test.go:64, internal/harness/shadow_node_test.go:39, internal/harness/smallmsg_test.go:338, internal/harness/smallmsg_test.go:341
	{Env: "SEGMENT_MESH_SIZES", Kind: "text", Doc: "the network size in nodes: TestQ6RealisticMesh takes a comma-separated list and runs each (unset: 30, or 30 and 500 with SEGMENT_SLOW_TESTS); TestSmallMessages and a Shadow cell take one size, at least 2"},
	// internal/harness/multimessage_test.go:63
	{Env: "SEGMENT_MESSAGES", Kind: "text", Doc: "messages per cell (1)"},
	// internal/harness/multimessage_test.go:71
	{Env: "SEGMENT_MESSAGE_GAP_MS", Kind: "text", Doc: "the gap between the publishes of a multi-message cell (SEGMENT_MESSAGES), in ms (12000); with more than one message it must exceed the deadline"},
	// internal/harness/payload_seacastgo_test.go:114, internal/harness/topology_test.go:291, internal/harness/topology_test.go:320
	{Env: "SEGMENT_NO_SIGN", Kind: "flag", Doc: "when set, messages are unsigned and authorless (StrictNoSign and no author, Prysm's policy), so no relay can skip the source; needs Prysm's message id, and SEGMENT_SEACASTGO_PAYLOAD needs it"},
	// internal/harness/q6cell_test.go:95
	{Env: "SEGMENT_OFFER_PER_PEER", Kind: "refused", Doc: "refused: a number n, or group: the offer table's bound on the undelivered ids one peer is recorded for (unset: 256), or that bound by group; whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/q6cell_test.go:95
	{Env: "SEGMENT_OFFER_TABLE", Kind: "refused", Doc: "refused: when set, the IWANT discipline keeps every announcement in a standing table and re-asks the best untried announcer one window after each ask; whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/payload_seacastgo_test.go:83, internal/harness/q6cell_test.go:92
	{Env: "SEGMENT_ORIGIN_HAVE", Kind: "refused", Doc: "refused: when set, the publisher sends its HAVE for each group it batch-publishes, as a receiver does; whole-arm and SEGMENT_SEACASTGO_PAYLOAD cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/q6cell_test.go:100
	{Env: "SEGMENT_OVERLAP", Kind: "refused", Doc: "refused: when set, report for each receiver the pool of frames its feeders held when it held K/2 distinct ones; whole-arm cells refuse it (one of the old pubsub fork's reports, kept in the simulator's Prysm checkout)"},
	// internal/harness/pair_test.go:76
	{Env: "SEGMENT_PAIR", Kind: "text", Doc: "each slot publishes two payloads, a then b, in one batch: one (both on the segment topic), topics (b on a second topic every node joins) or joint (both coded as one group: a's systematic frames, b's, then parity); unset: no pair"},
	// internal/harness/pair_test.go:105
	{Env: "SEGMENT_PAIR_ORDER", Kind: "text", Doc: "window: publish a joint group (SEGMENT_PAIR=joint) window-first, a's systematic frames and a's own parity before b's frames and the joint parity; unset: index order"},
	// internal/harness/pair_test.go:80
	{Env: "SEGMENT_PAIR_PRIO", Kind: "refused", Doc: "refused: 1 or hose: pair message a's frames take the lower priority class at every writer's pop (hose: each freed hose slot also goes to the lowest class waiting); every cell refuses it (the old pubsub fork's frame classes are not in Wavetank)"},
	// internal/harness/pair_test.go:80
	{Env: "SEGMENT_PAIR_PRIO_SCOPE", Kind: "refused", Doc: "refused: source: SEGMENT_PAIR_PRIO's classes at the publisher alone, the relays neutral; every cell refuses it (the old pubsub fork's frame classes are not in Wavetank)"},
	// internal/harness/pair_test.go:80
	{Env: "SEGMENT_PAIR_RELEASE", Kind: "refused", Doc: "refused: m >= 1: pair message a's frames lose their priority toward a peer the dispatch projection takes to within m frames of completing a; every cell refuses it (the old pubsub fork's frame classes are not in Wavetank)"},
	// internal/harness/pair_test.go:98
	{Env: "SEGMENT_PAIR_UEP", Kind: "text", Doc: "u >= 1, with SEGMENT_PAIR=joint: the first u parity frames are a's own (unequal protection, a's window inside the whole's), the rest over both payloads; at most the group's parity frames"},
	// internal/harness/q6cell_test.go:210
	{Env: "SEGMENT_PARITY", Kind: "text", Doc: "Reed-Solomon parity frames added to each segmented group (a whole number >= 1), any K of the frames completing a node; read only when the cell builds segments (a non-whole arm or SEGMENT_WARMUP). Unset: uncoded"},
	// internal/harness/q6cell_test.go:181, internal/harness/topology_test.go:521, internal/harness/topology_test.go:523
	{Env: "SEGMENT_PAYLOAD_BYTES", Kind: "text", Doc: "each message's payload in bytes (a whole number >= 1; unset: 1 MiB); SEGMENT_A_REGIME_RULE needs it set"},
	// internal/harness/q6_mesh_test.go:635
	{Env: "SEGMENT_PER_SEGMENT_STATS", Kind: "flag", Doc: "when set, log each arm's per-segment last arrival (min, median, p90, max over its frames) and how many frames did not reach every node; only on an arm of more than one frame"},
	// internal/harness/q6cell_test.go:87
	{Env: "SEGMENT_PHASE_ANNOUNCE_HOLDERS", Kind: "refused", Doc: "refused: when set, received IHAVEs feed phase forwarding's holder estimate; whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/q6cell_test.go:87
	{Env: "SEGMENT_PHASE_FIXED_BUDGET", Kind: "refused", Doc: "refused: when set, phase forwarding pushes to r non-holders and announces the rest, with no IDONTWANT-driven decay of r; whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/q6cell_test.go:88
	{Env: "SEGMENT_PHASE_MESHLESS", Kind: "refused", Doc: "refused: announce width a (0: all): phase forwarding's candidates widen from the mesh to every connected topic peer, a of those not pushed announced per message; whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/q6cell_test.go:87
	{Env: "SEGMENT_PHASE_SEL", Kind: "refused", Doc: "refused: rank (the default), rr or fewest: how phase forwarding picks the peers it pushes to (fewest: those known to hold the fewest frames of the group); whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/q6cell_test.go:88
	{Env: "SEGMENT_PHASE_SEL_BACKLOG_BYTES", Kind: "refused", Doc: "refused: n bytes: SEGMENT_PHASE_SEL=fewest ranks a peer with more than n bytes queued to it after the rest; whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/q6cell_test.go:88
	{Env: "SEGMENT_PHASE_SEL_GUARD_MS", Kind: "refused", Doc: "refused: ms: SEGMENT_PHASE_SEL=fewest ranks last a peer pushed r frames of a group, the first over ms ago, with no HAVE or hose ack for it; whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/q6cell_test.go:88
	{Env: "SEGMENT_PHASE_SEL_TOLERANT", Kind: "refused", Doc: "refused: lowerhalf or prop: SEGMENT_PHASE_SEL=fewest draws its pushes among the peers at or below the median holding, or in proportion to what each lacks; whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/q6cell_test.go:89
	{Env: "SEGMENT_PHASE_SRC", Kind: "refused", Doc: "refused: immediate (the default), delay, rotate or wide: the publisher's staggering policy under phase forwarding; whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/topology_test.go:203
	{Env: "SEGMENT_PROC_US", Kind: "text", Doc: "price each received data message: a node holds it in a topic validator for this many µs of virtual time before acting on it, SEGMENT_PROC_WORKERS at once (unset or 0: free)"},
	// internal/harness/topology_test.go:218
	{Env: "SEGMENT_PROC_WORKERS", Kind: "text", Doc: "the validators a node runs at once under SEGMENT_PROC_US (4), fixed so the result does not depend on the host's CPU count"},
	// internal/harness/multimessage_test.go:78, internal/harness/multimessage_test.go:95
	{Env: "SEGMENT_PUBLISHER", Kind: "text", Doc: "each message's publisher: fixed (default, node 0), rotate (message k of m at node k*n/m), or a node index; rotate or another node refuses the knobs that read node 0 as the source"},
	// internal/harness/q6_mesh_test.go:983
	{Env: "SEGMENT_PUBLISH_MODE", Kind: "text", Doc: "fcfs: the source publishes its frames one by one in index order, each to its whole mesh before the next, instead of as one batch (unset or any other value)"},
	// internal/harness/das_test.go:176, internal/harness/payload_seacastgo_test.go:85, internal/harness/q6cell_test.go:99, internal/harness/smallmsg_test.go:491
	{Env: "SEGMENT_PUBLISH_REPLAY", Kind: "refused", Doc: "refused: a spy trace's path: the publisher releases each message's frames at the offsets the stem received them in that trace; whole-arm, SEGMENT_SEACASTGO_PAYLOAD, DAS and small-messages cells refuse it (an old source privacy card, kept in the simulator's Prysm checkout)"},
	// internal/harness/q6cell_test.go:97
	{Env: "SEGMENT_PULL_BUDGET", Kind: "refused", Doc: "refused: n >= 1: at most n pulled ids outstanding at once, across all peers; whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/asktrace_test.go:201
	{Env: "SEGMENT_PULL_TRACE", Kind: "text", Doc: "node indices, comma-separated: log each one's pulls of the payload (offers received, asks sent and to whom, copies arriving and from whom, asks received) to SEGMENT_PULL_TRACE_OUT, which it needs, with a summary line per node"},
	// internal/harness/asktrace_test.go:213, internal/harness/asktrace_test.go:313
	{Env: "SEGMENT_PULL_TRACE_OUT", Kind: "text", Doc: "the file SEGMENT_PULL_TRACE's events are appended to: node, ms since the publish, kind, the peer's node index, indices"},
	// internal/harness/q6cell_test.go:97
	{Env: "SEGMENT_RAREST_FIRST", Kind: "refused", Doc: "refused: when set, each IHAVE's pull candidates are asked fewest-announcers first; whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/payload_seacastgo_test.go:82, internal/harness/q6cell_test.go:97
	{Env: "SEGMENT_RARITY_DRAIN", Kind: "refused", Doc: "refused: any value, or delivered: each peer's queued data RPCs drain least-diffused first, by announcers (delivered: by the peers that sent an IDONTWANT); whole-arm and SEGMENT_SEACASTGO_PAYLOAD cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/das_test.go:177, internal/harness/payload_seacastgo_test.go:84, internal/harness/q6cell_test.go:96, internal/harness/smallmsg_test.go:493
	{Env: "SEGMENT_REBUILT", Kind: "refused", Doc: "refused: hold, announce or push: after its decode claim a node is handed the group's frames it did not receive, and holds, announces or pushes them; whole-arm, SEGMENT_SEACASTGO_PAYLOAD, DAS and small-messages cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/repairlate_test.go:24
	{Env: "SEGMENT_REPAIR_LATE", Kind: "flag", Doc: "when set, log each rebuilt chunk a seacast-go node writes (push_rebuilt) with its receiver and time, and report each write against its receiver's completion; measurement only"},
	// internal/harness/q6cell_test.go:222, internal/harness/q6cell_test.go:413
	{Env: "SEGMENT_RS_CODE", Kind: "text", Doc: "the Reed-Solomon code of every coded group: gf8 (default, the GF(2^8) matrix code, up to 256 chunks), leo8 (Leopard-RS over GF(2^8), 256) or leo16 (Leopard-RS over GF(2^16), 8192); needs SEGMENT_PARITY and a segmented arm"},
	// internal/harness/das_test.go:217, internal/harness/q6cell_test.go:98
	{Env: "SEGMENT_SEACAST", Kind: "refused", Doc: "refused: when set, the DAS column topics run on old SEACAST's path; whole-arm and DAS cells refuse it (old SEACAST stays in the simulator's Prysm checkout)"},
	// internal/harness/payload_seacastgo_test.go:43
	{Env: "SEGMENT_SEACASTGO_PAYLOAD", Kind: "text", Doc: "1: carry the payload's topic on seacast-go's node through its gossipsub binding, on the phase arm of the payload-only cell; needs SEGMENT_NO_SIGN and refuses the knobs it cannot run with (seacastGoRefused). Unset: off"},
	// internal/harness/payload_seacastgo_waggle_test.go:50
	{Env: "SEGMENT_SEACASTGO_WAGGLE", Kind: "text", Doc: "1: run the seacast-go arm on the Waggle binding (go-waggle's streams, the node's own relations) instead of gossipsub's RPCs, with or without SEGMENT_SEACASTGO_PAYLOAD; unset: the gossipsub binding"},
	// internal/harness/das_test.go:217
	{Env: "SEGMENT_SEACAST_DECODE", Kind: "refused", Doc: "refused: when set, old SEACAST's group machine (claims, probe, member check, decode, push of rebuilt chunks) replaces the proxy's reconstruction; DAS cells refuse it (old SEACAST's path stays in the simulator's Prysm checkout)"},
	// internal/harness/das_test.go:217
	{Env: "SEGMENT_SEACAST_JOIN_PUSH", Kind: "refused", Doc: "refused: when set, a peer entering a column topic's mesh is offered what the node holds of it, on old SEACAST's path; DAS cells refuse it (old SEACAST's path stays in the simulator's Prysm checkout)"},
	// internal/harness/payload_seacastgo_test.go:81, internal/harness/q6cell_test.go:98
	{Env: "SEGMENT_SEACAST_PAYLOAD", Kind: "refused", Doc: "refused: when set, the payload's topic runs on old SEACAST's path; whole-arm and SEGMENT_SEACASTGO_PAYLOAD cells refuse it (old SEACAST stays in the simulator's Prysm checkout)"},
	// internal/harness/das_test.go:217
	{Env: "SEGMENT_SEACAST_REBUILT_SEEN", Kind: "refused", Doc: "refused: when set, a node marks the chunks it rebuilt seen, so a pushed copy of one is a duplicate; DAS cells refuse it (old SEACAST's path stays in the simulator's Prysm checkout)"},
	// internal/harness/topology_test.go:1073
	{Env: "SEGMENT_SEED", Kind: "text", Doc: "the cell's seed, a whole number (7): the topology and the draws keyed to the seed come from it, so a multi-seed sweep varies it alone"},
	// internal/harness/payload_seacastgo_test.go:517
	{Env: "SEGMENT_SG_ASK_CAP_H", Kind: "text", Doc: "h >= 0: cap a group's new asks on seacast-go's nodes; no index is asked while the chunks held and those asked within the ask window number K + h or more (Config.AskCap). Unset: no cap"},
	// internal/harness/payload_seacastgo_test.go:521
	{Env: "SEGMENT_SG_CANCEL_CLAIMED", Kind: "text", Doc: "1: the seacast-go writer cancels every chunk queued to a peer whose holding claims the whole group (Config.CancelClaimed); unset: only the chunks the holding names"},
	// internal/harness/payload_seacastgo_test.go:523
	{Env: "SEGMENT_SG_NO_REPAIR_PUSH", Kind: "text", Doc: "1: keep the push of rebuilt chunks off even with SEGMENT_SG_REPAIR_PUSH=1 (set by earlier cells, when the push was the default)"},
	// internal/harness/payload_seacastgo_test.go:510, internal/harness/payload_seacastgo_test.go:539
	{Env: "SEGMENT_SG_OFFER_GROUPS", Kind: "text", Doc: "the most groups whose offers a seacast-go node keeps per peer (Config.OfferGroupsPerPeer), a whole number: unset, 64; 0, no bound"},
	// internal/harness/payload_seacastgo_test.go:516
	{Env: "SEGMENT_SG_ONE_ASK", Kind: "text", Doc: "1: a seacast-go node keeps one ask of a group open at each peer, holding the other indices back (Config.OneAskPerPeer); unset: off"},
	// internal/harness/payload_seacastgo_test.go:523
	{Env: "SEGMENT_SG_REPAIR_PUSH", Kind: "text", Doc: "1: a seacast-go node pushes the chunks a decode rebuilt to its peers short of the threshold (Config.PushRebuilt); unset: it announces them and serves them when asked"},
	// internal/harness/payload_seacastgo_test.go:407
	{Env: "SEGMENT_SG_ROOM_RTT_MS", Kind: "text", Doc: "the round trip, in ms, the seacast-go writer's room is sized for: the uplink's bytes in that time, in 12,000-byte chunks (unset: 132 ms)"},
	// internal/harness/payload_seacastgo_test.go:522
	{Env: "SEGMENT_SG_SOURCE_POOL_LINKS", Kind: "text", Doc: "1: a source with relations of its own (the Waggle arm) offers to every link (Config.SourcePoolLinks); unset: to its out-pushees"},
	// internal/harness/payload_seacastgo_test.go:513
	{Env: "SEGMENT_SG_SOURCE_R", Kind: "text", Doc: "r >= 1: the source's own push degree on seacast-go (Config.SourceR), the other nodes pushing at SEGMENT_A_PHASE_R; unset: the same as theirs"},
	// internal/harness/payload_seacastgo_test.go:520
	{Env: "SEGMENT_SG_SRC_OFFERS_PUBLISH", Kind: "text", Doc: "1: the seacast-go source offers each peer of its pool, at publish, the chunks it did not plan to push that peer (Config.SourceOffersPublish); unset: a chunk is offered at its acknowledgement"},
	// internal/harness/payload_seacastgo_test.go:524, internal/harness/payload_seacastgo_test.go:545
	{Env: "SEGMENT_SG_WINDOW_REF_MBPS", Kind: "text", Doc: "ref, in Mbps: stretch the ask window of a seacast-go node whose uplink is below ref by ref / its uplink, the promise left as set; unset: no stretch"},
	// internal/harness/topology_test.go:592
	{Env: "SEGMENT_SIZE_BYTES", Kind: "text", Doc: "each segment's size in bytes when the cell cuts segments (a whole number >= 1; unset: 32 KiB), unless SEGMENT_FIXED_COUNT sets the count; SEGMENT_STRICT needs one of the two set"},
	// internal/harness/topology_test.go:493
	{Env: "SEGMENT_SLOW_DOWN_MBPS", Kind: "mbps", Default: "2*slowUp", Doc: "the downlink of the SEGMENT_SLOW_PCT nodes, in Mbps (twice SEGMENT_SLOW_UP_MBPS)"},
	// internal/harness/topology_test.go:574
	{Env: "SEGMENT_SLOW_PCT", Kind: "text", Doc: "percent (0-100) of the nodes other than the publisher on a thin link (SEGMENT_SLOW_UP_MBPS, SEGMENT_SLOW_DOWN_MBPS), placed by index after the datacenter block; SEGMENT_TIERS refuses it"},
	// internal/harness/q6_mesh_test.go:48
	{Env: "SEGMENT_SLOW_TESTS", Kind: "flag", Doc: "when set, TestQ6RealisticMesh runs 30 and 500 nodes at 20, 50 and 500 Mbps instead of 30 nodes at 50 Mbps (SEGMENT_MESH_SIZES and SEGMENT_MESH_MBPS still override)"},
	// internal/harness/topology_test.go:492
	{Env: "SEGMENT_SLOW_UP_MBPS", Kind: "mbps", Default: "10*simlibp2p.OneMbps", Doc: "the uplink of the SEGMENT_SLOW_PCT nodes, in Mbps (10)"},
	// internal/harness/das_test.go:178, internal/harness/q6cell_test.go:99, internal/harness/smallmsg_test.go:493
	{Env: "SEGMENT_SPY_TRACE", Kind: "refused", Doc: "refused: a path: write gzip'd CSV of every node's first delivery of each frame per link, what each link sender has named, and the mesh; whole-arm, DAS and small-messages cells refuse it (an old source privacy instrument, kept in the simulator's Prysm checkout)"},
	// internal/harness/payload_seacastgo_test.go:86, internal/harness/q6cell_test.go:99, internal/harness/smallmsg_test.go:492
	{Env: "SEGMENT_SRC_ADMIT", Kind: "refused", Doc: "refused: rate:<ms> or relay:<trace>: the publisher admits its own frames into its router on the schedule a hop-1 relay would receive them; whole-arm, SEGMENT_SEACASTGO_PAYLOAD and small-messages cells refuse it (an old source privacy card, kept in the simulator's Prysm checkout)"},
	// internal/harness/das_test.go:178, internal/harness/payload_seacastgo_test.go:83, internal/harness/q6cell_test.go:92
	{Env: "SEGMENT_SRC_HAVE", Kind: "refused", Doc: "refused: paced, none, sent or dilute:<ms>: what the publisher's HAVE says of its own group, in place of every frame at publish; whole-arm, SEGMENT_SEACASTGO_PAYLOAD and DAS cells refuse it (an old source privacy card, kept in the simulator's Prysm checkout)"},
	// internal/harness/topology_test.go:978
	{Env: "SEGMENT_SRC_PER_PEER", Kind: "text", Doc: "v >= 1: the publisher injects v frames per mesh peer of each message (v times its mesh size at publish), the rest omitted by a seeded rank; unset: every frame"},
	// internal/harness/das_test.go:175, internal/harness/payload_seacastgo_test.go:85, internal/harness/q6cell_test.go:98, internal/harness/smallmsg_test.go:491, internal/harness/smallparts_test.go:57
	{Env: "SEGMENT_SRC_ROUTES", Kind: "refused", Doc: "refused: k: the source reaches k publishers over node-disjoint routes on which no node knows it is next to the origin; whole-arm, SEGMENT_SEACASTGO_PAYLOAD, DAS and small-messages cells refuse it (an old source privacy card, kept in the simulator's Prysm checkout)"},
	// internal/harness/das_test.go:175, internal/harness/payload_seacastgo_test.go:85, internal/harness/q6cell_test.go:99, internal/harness/smallmsg_test.go:491, internal/harness/smallparts_test.go:57
	{Env: "SEGMENT_SRC_STAGGER", Kind: "refused", Doc: "refused: k:ms: for ms from each message's start the publisher sends data only to k of its mesh peers, drawn per message; whole-arm, SEGMENT_SEACASTGO_PAYLOAD, DAS and small-messages cells refuse it (an old source privacy card, kept in the simulator's Prysm checkout)"},
	// internal/harness/das_test.go:175, internal/harness/payload_seacastgo_test.go:85, internal/harness/q6cell_test.go:98, internal/harness/smallmsg_test.go:491, internal/harness/smallparts_test.go:57
	{Env: "SEGMENT_SRC_STEM", Kind: "refused", Doc: "refused: msg, epoch or a node index: the source hands the payload to one connected peer, the stem, which publishes it as its own; whole-arm, SEGMENT_SEACASTGO_PAYLOAD, DAS and small-messages cells refuse it (an old source privacy card, kept in the simulator's Prysm checkout)"},
	// internal/harness/q6cell_test.go:154
	{Env: "SEGMENT_STOP_PULL", Kind: "flag", Doc: "when set, keep the harness's side of the decline-on-complete gate and print its line; the gate that read it is not in Wavetank, so nothing is declined. Needs SEGMENT_STRUCTURED_IDS"},
	// internal/harness/das_test.go:178, internal/harness/pair_test.go:92, internal/harness/q6cell_test.go:92
	{Env: "SEGMENT_STOP_PULL_H", Kind: "refused", Doc: "refused: h >= 1, with SEGMENT_STOP_PULL: the gate declines an ask while held shards plus asks in flight would exceed K + h; whole-arm and DAS cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/memprof_test.go:217, internal/harness/memprof_test.go:279
	{Env: "SEGMENT_STREAMED_READ", Kind: "text", Doc: "1: the pubsub fork parses each inbound RPC as it arrives instead of reading it whole first; check: also parses it the stock way and fails the cell where the two differ. Unset: off"},
	// internal/harness/wireform_test.go:47
	{Env: "SEGMENT_STRICT", Kind: "flag", Doc: "when set (a measurement run), a wire-affecting knob left to its code default fails the cell instead of defaulting: a segmented arm then needs SEGMENT_SIZE_BYTES or SEGMENT_FIXED_COUNT"},
	// internal/harness/segmentid_test.go:131, internal/harness/smallsg_test.go:263
	{Env: "SEGMENT_STRUCTURED_IDS", Kind: "flag", Doc: "when set, each segment carries an 81-byte prefix (slot, block root, group, index) and its message id is that prefix plus the consensus specs' 20-byte id; unset, the specs' id alone. SEGMENT_STOP_PULL needs it; DAS on the whole arm refuses it"},
	// internal/harness/q6cell_test.go:93
	{Env: "SEGMENT_TAIL_BOUNDS", Kind: "refused", Doc: "refused: perID,perGroup,perPeer: bounds on SEGMENT_TAIL_HEDGE_K's tail hedge (0: off); whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/das_test.go:177, internal/harness/pair_test.go:91, internal/harness/q6cell_test.go:93
	{Env: "SEGMENT_TAIL_HEDGE_K", Kind: "refused", Doc: "refused: k >= 2, with SEGMENT_TAIL_H=h: within h messages of completing, a node asks up to k announcers per missing id at once; whole-arm and DAS cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/q6cell_test.go:93
	{Env: "SEGMENT_TAIL_SCHEDULE", Kind: "refused", Doc: "refused: when set, the tail hedge's fan-out follows the pieces still missing, k(m) = 1 + ceil(h/m) capped at k; whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/driver_test.go:490
	{Env: "SEGMENT_TEST_COMP_TRACE", Kind: "flag", Doc: "test only: when set, log after each message how many nodes completed and the five latest completions (node, time), for the completion gate's smoke"},
	// internal/harness/payload_seacastgo_test.go:74
	{Env: "SEGMENT_TEST_SEACASTGO_UNATTACHED", Kind: "text", Doc: "test only: 1 makes every node's seacast-go driver and leaves it unattached to the router, so that the cell shows the arm fails with an error rather than running the payload on another path"},
	// internal/harness/q6_mesh_test.go:860, internal/harness/q6_mesh_test.go:895
	{Env: "SEGMENT_TEST_SILENT_FAULTY", Kind: "text", Doc: "test only (the honest-only gate's smoke): when set, the lowest-numbered faulty node other than the publisher never signals its completion, so the gate's wait ends on the honest nodes; hold also keeps that node's watcher until the cell's context ends"},
	// internal/harness/q6_mesh_test.go:867
	{Env: "SEGMENT_TEST_SILENT_NODE", Kind: "text", Doc: "test only: with SEGMENT_TEST_SILENT_FAULTY set, the index of the node (any class) whose completion is held back instead of the lowest faulty one; a value that is not a number is ignored"},
	// internal/harness/smallmsg_test.go:353, internal/harness/smallmsg_test.go:2205, internal/harness/smallmsg_test.go:2561, internal/harness/tiers_test.go:41, internal/harness/topology_test.go:444, interna
	{Env: "SEGMENT_TIERS", Kind: "text", Doc: "the network as tiers, name:count:down/up,... (down and up in whole Mbps): each tier's nodes on one access link, placed by index in blocks in the order given from node 0, the counts summing to the network's size; every other link knob (SEGMENT_UP_MBPS, SEGMENT_DATACENTER_PCT, ...) is refused with it"},
	// internal/harness/tiers_test.go:164
	{Env: "SEGMENT_TIER_DELAY", Kind: "text", Doc: "add delay to what a tier's nodes send, <tier>:<ms>[:<jitter ms>],... (whole ms, jitter at most the delay): drawn once per ordered pair, uniform over ms ± jitter, from the seed, as netem on a node's egress; tiers not named add nothing. Needs SEGMENT_TIERS"},
	// internal/harness/topodump_test.go:33
	{Env: "SEGMENT_TOPO_DUMP", Kind: "text", Doc: "write the cell's connection graph to this path once the mesh has settled: gzip'd CSV, one row per connection end (node, peer, dir, owd_ms, rtt_ms, node_up_mbps, peer_up_mbps, node_region, peer_region)"},
	// internal/harness/topology_test.go:1135
	{Env: "SEGMENT_UPLINK_CLAMP", Kind: "text", Doc: "clamp SEGMENT_UPLINK_SIGMA's drawn uplinks to [rate/c, rate×c] about the validator rate, c a float >= 1 (20); the population is renormalised to its mean after the clamp"},
	// internal/harness/topology_test.go:1124
	{Env: "SEGMENT_UPLINK_MEAN", Kind: "text", Doc: "which mean of SEGMENT_UPLINK_SIGMA's population is held at the validator rate: arithmetic (default; the sum of capacity) or harmonic (the effective capacity, the sharper control)"},
	// internal/harness/topology_test.go:1112
	{Env: "SEGMENT_UPLINK_SIGMA", Kind: "text", Doc: "draw every node's uplink but node 0's from a log-normal about the validator rate with this spread (natural-log units, a float >= 0), from SEGMENT_SEED; the downlink scales with it. Unset or 0: the class links as before"},
	// internal/harness/q6_mesh_test.go:85, internal/harness/q6_mesh_test.go:86, internal/harness/shadow_node_test.go:114, internal/harness/shadow_reference_test.go:23, internal/harness/shadow_star_test.go:3
	{Env: "SEGMENT_UP_MBPS", Kind: "mbps", Doc: "the validator nodes' uplink in Mbps; it or SEGMENT_DOWN_MBPS set makes the link asymmetric (downlink 10× the uplink unless SEGMENT_DOWN_MBPS gives it; uplink SEGMENT_MESH_MBPS's when this is unset); both unset, symmetric at SEGMENT_MESH_MBPS (50). Also the Shadow and small-message cells' rate"},
	// internal/harness/payload_seacastgo_test.go:81, internal/harness/q6cell_test.go:96
	{Env: "SEGMENT_V05", Kind: "refused", Doc: "refused: all, or a comma-separated subset of e, a, b, conn, c and d: the rules version 0.5 of the protocol text added; whole-arm and SEGMENT_SEACASTGO_PAYLOAD cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/driver_test.go:348, internal/harness/q6cell_test.go:196, internal/harness/q6cell_test.go:311
	{Env: "SEGMENT_WARMUP", Kind: "flag", Doc: "when set, diffuse an unrelated payload of the same shape before the measured publish, so that every QUIC connection has left slow start, then reset the tracers' counters (the mesh stays); refused under Shadow, DAS and seacast-go"},
	// internal/harness/transportwarmup_test.go:94
	{Env: "SEGMENT_WARMUP_BYTES", Kind: "text", Doc: "link-level warm-up: bytes every node pushes to each peer on a raw stream of a dummy protocol (invisible to gossipsub) before the measured publish, then 5 s of virtual time to drain; unset or 0: none (320 KiB, about the BDP at 50 Mbps and 50 ms RTT, is the suggested size)"},
	// internal/harness/driver_test.go:335
	{Env: "SEGMENT_WARMUP_ONLY", Kind: "flag", Doc: "when set with SEGMENT_WARMUP_BYTES, end the cell once the link warm-up has drained, before anything is published, so that a qlog (QLOGDIR) holds each connection's state at publish time"},
	// internal/harness/q6cell_test.go:87, internal/harness/smallsg_test.go:277, internal/harness/smallsgwhole_test.go:38, internal/harness/smallsgwhole_test.go:56
	{Env: "SEGMENT_WHOLE_PHASE_R", Kind: "refused", Doc: "refused: r >= 0: the whole arm on phase forwarding, a node pushing to r mesh peers less the holders and announcing to the rest (0: pull-only); whole-arm cells refuse it (an old pubsub fork mechanism, kept in the simulator's Prysm checkout)"},
	// internal/harness/xcheck_test.go:195, internal/harness/xcheck_test.go:308
	{Env: "SEGMENT_XC_DUMP", Kind: "text", Doc: "write the network the cell runs on to this path for the specification's toy simulator (toy/run.py --topology): gzip'd JSON lines with the resolved network, the added links, the faults, the DAS assignment, and each message's publisher and meshes"},
	// internal/harness/das_test.go:182, internal/harness/das_test.go:254, internal/harness/xcheck_test.go:192
	{Env: "SEGMENT_XC_DUMP_ONLY", Kind: "flag", Doc: "when set, write SEGMENT_XC_DUMP's resolved records (network to das) and end the cell before the network is built; needs SEGMENT_XC_DUMP. The DAS rows knobs (SEGMENT_DAS_ROW_SUBNETS, ...) run only with it"},
	// internal/harness/shadow_node_test.go:60, internal/harness/shadow_node_test.go:68, internal/harness/shadow_node_test.go:393
	{Env: "SHADOW_EDGES", Kind: "text", Doc: "the Shadow cell's graph: unset, the harness's mesh graph; line or star for the known-answer cells, which the mesh builder's degree floor would refuse (TestShadowNode and TestShadowExport)", EnvOnly: true},
	// internal/harness/shadow_node_test.go:387
	{Env: "SHADOW_EXPORT", Kind: "text", Doc: "write the cell's topology to this file for the Shadow generator: the graph, each node's up and down links, every pair's one-way latency and the nodes' IPs, from the harness's own generators at the cell's seed (TestShadowExport; unset skips it)"},
	// internal/harness/shadow_node_test.go:418
	{Env: "SHADOW_IP_PREFIX", Kind: "text", Doc: "the two-octet prefix of the Shadow nodes' IP addresses (default 10.1), read by each node and written to SHADOW_EXPORT's topology", EnvOnly: true},
	// internal/harness/shadow_reference_test.go:19
	{Env: "SHADOW_KNOWN_ANSWER", Kind: "flag", Doc: "when set, TestShadowKnownAnswer logs the in-process harness's completion of one whole message over one link, at the cell's payload and SEGMENT_UP_MBPS, beside the wire-plus-latency arithmetic, for the Shadow known-answer cell to agree with"},
	// internal/harness/shadow_star_test.go:28
	{Env: "SHADOW_STAR", Kind: "flag", Doc: "when set, TestShadowStar runs the whole-message star cell in-process (one publisher, every other node a leaf in its mesh) to show how the publisher's uplink is shared; SHADOW_EDGES=star runs the same cell under Shadow"},
	// internal/harness/shadow_node_test.go:115, internal/harness/shadow_node_test.go:155, internal/harness/shadow_node_test.go:157
	{Env: "SHADOW_VARIANT", Kind: "text", Doc: "the Shadow node's variant: a (default), the segment study's variant A (segments on one shared topic) on the payload cell's knobs with one arm of SEGMENT_ARMS; b and c are refused, as variants B (partial messages) and C (a topic per segment) are not in Wavetank"},
	// simnet's simlink.go:56 (the fork in go.mod)
	{Env: "SIMNET_CODEL_INTERVAL_MS", Kind: "duration", Default: "100*time.Millisecond", Doc: "CoDel's interval on every simnet link direction, in ms (a float; 100, Linux's default); unset or <= 0 keeps the default", EnvOnly: true},
	// simnet's simlink.go:55 (the fork in go.mod)
	{Env: "SIMNET_CODEL_TARGET_MS", Kind: "duration", Default: "5*time.Millisecond", Doc: "CoDel's target sojourn on every simnet link direction, in ms (a float; 5, Linux's default); set far above any sojourn a run reaches, CoDel never drops, as in Shadow, which has none", EnvOnly: true},
	// internal/network/partition_test.go:57
	{Env: "SIMPAR_D", Kind: "int", Default: "8", Doc: "degree of TestPartitionedGossip's random regular topology (8)"},
	// internal/network/partition_test.go:206, internal/network/partition_test.go:269
	{Env: "SIMPAR_DEBUG", Kind: "flag", Doc: "when set, TestPartitionedGossip logs each node's connections and topic peers 1 s before the first publish, and each message's delivered count and last latency"},
	// internal/network/partition_test.go:60
	{Env: "SIMPAR_GAP_MS", Kind: "int", Default: "200", Doc: "ms between TestPartitionedGossip's messages, the first at 10 s (200)"},
	// internal/network/partition_test.go:56
	{Env: "SIMPAR_K", Kind: "int", Default: "0", Doc: "TestPartitionedGossip's partitions, node i in partition i mod K, each its own bubble joined to the others by an exchange; 0 (default) is one bubble with no exchange, the reference"},
	// internal/network/partition_test.go:62
	{Env: "SIMPAR_MBPS", Kind: "int", Default: "50", Doc: "every node's uplink and downlink in TestPartitionedGossip, in Mbps (50)"},
	// internal/network/partition_test.go:59
	{Env: "SIMPAR_MSGS", Kind: "int", Default: "20", Doc: "messages TestPartitionedGossip publishes, one every SIMPAR_GAP_MS, each from a node drawn by the seed (20)"},
	// internal/network/partition_test.go:52
	{Env: "SIMPAR_N", Kind: "int", Default: "0", Doc: "TestPartitionedGossip's node count; unset or 0 skips the test"},
	// internal/network/partition_test.go:58
	{Env: "SIMPAR_SEED", Kind: "int", Default: "1", Doc: "seed of TestPartitionedGossip's topology, geo latencies, identities and publishers (1)"},
	// internal/network/partition_test.go:165
	{Env: "SIMPAR_SEQ", Kind: "flag", Doc: "when set, TestPartitionedGossip dials its edges one after another instead of all at once"},
	// internal/network/partition_test.go:61
	{Env: "SIMPAR_SIZE", Kind: "int", Default: "4096", Doc: "bytes of each of TestPartitionedGossip's messages (4096)"},
	// internal/network/partition_test.go:63
	{Env: "SIMPAR_WINDOW_US", Kind: "int", Default: "6000", Doc: "TestPartitionedGossip's exchange window in µs (6000); it must be below every latency between nodes of different partitions, which the test checks"},
	// internal/harness/smallmsg_test.go:268, internal/harness/smallmsg_test.go:272
	{Env: "SMSG_AGGREGATORS", Kind: "text", Doc: "the counting set: g nodes drawn by the seed (16), or every node of one SEGMENT_TIERS tier"},
	// internal/harness/smallmsg_test.go:186
	{Env: "SMSG_BG", Kind: "text", Doc: "background kinds beside the votes (unset: none), each a name and key=value fields: topics=T (1, one global topic; more, T subnets), count=C (messages a topic a slot), bytes=B, at=<ms> and cutoff=<ms> (from the slot's start), pubs=uniform|tier:<name>|proposer:<tier> (each message's publisher drawn over the nodes or the tier; or one node of the tier a slot, the same for every kind that names it), members=all or SMSG_MEMBERS's rules over the kind's topics (all). A kind's message is whole in every arm (one frame, the whole arm's encoding) on topics of its own, joined by every node and subscribed to by its members; it has no validator. Its pairs are counted over its topic's members, by its own cutoff, on lines of its own; every other line reads the votes alone"},
	// internal/harness/smallmsg_test.go:281
	{Env: "SMSG_BYTES", Kind: "int", Default: "2600", Doc: "each message's payload in bytes, random so compression cannot shrink it (2600)"},
	// internal/harness/smallmsg_test.go:278, internal/harness/smallmsg_test.go:332
	{Env: "SMSG_COUNT", Kind: "text", Doc: "messages a slot (required: unset skips the test)"},
	// internal/harness/smallmsg_test.go:288
	{Env: "SMSG_DEADLINE_MS", Kind: "ms", Default: "3000", Doc: "the cutoff in ms from the slot's start, where the shares are read (3000)"},
	// internal/harness/smallmsg_test.go:431
	{Env: "SMSG_EXPIRE", Kind: "refused", Doc: "refused: kind:ms,...: at ms from a slot's start every node drops that slot's messages of the kind (pubsub's ExpireMessages); TestSmallMessages refuses it (the old pubsub fork's per-kind mechanisms stay in the simulator's Prysm checkout)"},
	// internal/harness/peertrace_test.go:190
	{Env: "SMSG_FAIL_FIRST_OPEN", Kind: "text", Doc: "the index of a node whose gossipsub fails its first stream open, to whichever peer comes first, never retried while the connection stays up: a positive control for the partitioned cell's membership check, which must then fail on that one edge"},
	// internal/harness/smallmsg_test.go:280
	{Env: "SMSG_MEMBERS", Kind: "text", Doc: "the members of each subnet by SEGMENT_TIERS tier (unset: every node in every subnet): all (every node of the tier in every subnet), both<k> (the tier's first k nodes in every subnet), each<k> (k nodes of the tier in each subnet, disjoint: subnet s takes nodes s*k to s*k+k-1 of the tier), <k> (each node of the tier in k distinct subnets, drawn uniformly by the seed, as a node's column custody is), p<permille> (each node of the tier in each subnet on its own, with probability permille/1000, drawn by the seed: long-lived subnets). A tier not named is in no subnet. Pairs are counted over each message's subnet's members"},
	// internal/harness/smallorder_test.go:71
	{Env: "SMSG_ORDER", Kind: "text", Doc: "<kind>,... of SMSG_BG's kinds, each once: record each node's reads of their frames (on seacast-go, chunks, with the kind of write that sent them) and log a line per slot and kind: arrivals and copies to hold K distinct, senders, the times of the 1st to K-th"},
	// internal/harness/smallorder_test.go:71
	{Env: "SMSG_ORDER_DUMP", Kind: "text", Doc: "append each slot's SMSG_ORDER arrivals to this file, one tab-separated line an arrival (slot, message, kind, node, place, µs from release, index, sender, duplicate, write kind, publisher, member, K); needs SMSG_ORDER"},
	// internal/harness/smallparts_test.go:31
	{Env: "SMSG_PARTS", Kind: "text", Doc: "run the cell's nodes in K partitions (a whole number >= 1), node i in partition i mod K, each its own synctest bubble, joined by an exchange that is exact while SMSG_WINDOW_US is below every latency between partitions; unset, one bubble. Refuses SMSG_SUB_BATCHES and a few knobs"},
	// internal/harness/smallmsg_test.go:318
	{Env: "SMSG_PAYLOAD", Kind: "text", Doc: "each message's payload: random bytes, or the payload cell's message k+1 of the same length (mainnetLikePayload, seed 11 then 1000+m), so that a cell of one message a slot replays a SEGMENT_MESSAGES cell (a known answer); the phase arm's groups then carry the payload cell's slots as well"},
	// internal/harness/peertrace_test.go:113
	{Env: "SMSG_PEER_TRACE", Kind: "text", Doc: "1 logs each node's peer lifecycle (connections, outbound gossipsub streams, Identify results, pubsub's debug lines about a peer): counts once the subnets settle, pairs left with no outbound stream, and a failed membership check's edges; unset: off"},
	// internal/harness/smallmsg_test.go:377, internal/harness/smallmsg_test.go:388, internal/harness/smallmsg_test.go:402, internal/harness/smallmsg_test.go:1604
	{Env: "SMSG_PHASE_ALL", Kind: "text", Doc: "the phase arm forwards no topic by its phase (a control): every topic's ids are pushed and asked as stock gossipsub's, the votes' too. On Wavetank the phase arm runs only as the base of a seacast-go cell, with every kind on seacast-go (SMSG_SG_KINDS naming the votes and every kind of SMSG_BG), so it needs this; it refuses any other phase cell"},
	// internal/harness/smallmsg_test.go:303
	{Env: "SMSG_PUBLISHERS", Kind: "text", Doc: "each message's publisher: drawn uniformly over the nodes; message k of T at node k·n/T (the payload cell's SEGMENT_PUBLISHER=rotate); one fixed node for every message; or drawn uniformly over one SEGMENT_TIERS tier"},
	// internal/harness/smallmsg_test.go:290
	{Env: "SMSG_RELEASE_MS", Kind: "ms", Default: "0", Doc: "the votes' release from the slot's start, before each one's spread draw (0): a vote goes out at r plus its draw, and SMSG_DEADLINE_MS stays its cutoff from the slot's start"},
	// internal/harness/smallmsg_test.go:430
	{Env: "SMSG_SEG_ASK", Kind: "refused", Doc: "refused: kind:ms,...: an ask wait per kind of SMSG_SEG_KINDS on its topics, in place of SEGMENT_IWANT_DISCIPLINE_MS; TestSmallMessages refuses it (the old pubsub fork's per-kind mechanisms stay in the simulator's Prysm checkout)"},
	// internal/harness/smallmsg_test.go:431
	{Env: "SMSG_SEG_HEADER", Kind: "refused", Doc: "refused: kind:link|mesh: a background kind whose messages are the headers of an SMSG_SEG_KINDS kind, sent ahead of its first chunk (mesh: also forwarded); TestSmallMessages refuses it (the old pubsub fork's per-kind mechanisms stay in the simulator's Prysm checkout)"},
	// internal/harness/smallmsg_test.go:430
	{Env: "SMSG_SEG_IGNORE", Kind: "refused", Doc: "refused: decode or hold: the subset rule at each node's decode on a staggered SMSG_SEG_KINDS kind, or the hold of a slot and committee's later groups until decode; TestSmallMessages refuses it (the old pubsub fork's per-kind mechanisms stay in the simulator's Prysm checkout)"},
	// internal/harness/smallmsg_test.go:430
	{Env: "SMSG_SEG_KINDS", Kind: "refused", Doc: "refused: kind,...: old SEACAST on those background kinds' topics under the phase arm, each message a group; TestSmallMessages refuses it (the old pubsub fork's per-kind mechanisms stay in the simulator's Prysm checkout)"},
	// internal/harness/smallmsg_test.go:430
	{Env: "SMSG_SEG_R", Kind: "refused", Doc: "refused: kind:r,...: a push degree per kind of SMSG_SEG_KINDS on its topics, in place of SEGMENT_A_PHASE_R (0: pull-only); TestSmallMessages refuses it (the old pubsub fork's per-kind mechanisms stay in the simulator's Prysm checkout)"},
	// internal/harness/smallmsg_test.go:414
	{Env: "SMSG_SEG_SHAPES", Kind: "text", Doc: "<kind>:<K>+<P>,... a group shape for each named kind of SMSG_SG_KINDS but the votes: K data chunks of ceil(wire bytes / K) and P Reed-Solomon parity ones (P 0 uncoded); such a kind arrives at K frames. Every background kind of SMSG_SG_KINDS needs one"},
	// internal/harness/smallmsg_test.go:295
	{Env: "SMSG_SETUP_ONLY", Kind: "text", Doc: "stop once the subnets have settled, before the first slot: a measurement of setup's memory and time only, with no slot read"},
	// internal/harness/smallsg_test.go:165, internal/harness/smallsg_test.go:189, internal/harness/smallsgwoof_test.go:54, internal/harness/smallsgwoof_test.go:514
	{Env: "SMSG_SG_FANIN", Kind: "int", Default: "1", Doc: "the seacast-go writer's projection fan-in, a whole number >= 1 (unset: 1); needs SMSG_SG_KINDS, and the WOOF arm (SMSG_SG_WOOF) refuses it"},
	// internal/harness/smallsg_test.go:165, internal/harness/smallsg_test.go:189, internal/harness/smallsg_test.go:606, internal/harness/smallsgwhole_test.go:55, internal/harness/smallsgwhole_test.go:235, i
	{Env: "SMSG_SG_GOSSIP_PACE", Kind: "int", Doc: "the seacast-go nodes' ticks a heartbeat (their paced gossip and their beat), a whole number >= 1, in place of SEGMENT_GOSSIP_PACE's (unset: that one's); needs SMSG_SG_KINDS"},
	// internal/harness/smallsg_test.go:163
	{Env: "SMSG_SG_KINDS", Kind: "text", Doc: "<kind>,... put those kinds on seacast-go's Waggle binding, each an object type of its own with one Waggle topic, each message one group cut to its SMSG_SEG_SHAPES shape: votes or SMSG_BG's kinds, each once, of payload, block, columns, ptc, aggregates, votes; the rest keep their paths"},
	// internal/harness/smallsg_test.go:165, internal/harness/smallsg_test.go:189
	{Env: "SMSG_SG_SENDQ", Kind: "int", Doc: "go-waggle's send queue to one peer on one topic, a whole number >= 1 (unset: the binding's default); needs SMSG_SG_KINDS"},
	// internal/harness/smallsg_test.go:174, internal/harness/smallsg_test.go:679
	{Env: "SMSG_SG_STRIPE_MBPS", Kind: "text", Doc: "the uplink in Mbps (a whole number >= 0) from which a node's seacast-go source stripes its pushes (seacast.md §4.7), or off for none; unset, the spec's STRIPE_UPLINK (1000 Mbps). Needs SMSG_SG_KINDS; refused with SMSG_SG_WOOF"},
	// internal/harness/smallsgwoof_test.go:119
	{Env: "SMSG_SG_WOOF", Kind: "text", Doc: "1 runs the aggregates on seacast-go configured as WOOF (seacast-rs's preset, as EIP-8529 recommends): needs SMSG_SG_KINDS=aggregates alone and their shape 64+0 in SMSG_SEG_SHAPES; SMSG_SG_WOOF_PUSH_PHASE_MS and SMSG_SG_WOOF_REQUEST_DELAY_MS set its timings"},
	// internal/harness/smallsg_test.go:166, internal/harness/smallsgwoof_test.go:98, internal/harness/smallsgwoof_test.go:635
	{Env: "SMSG_SG_WOOF_PUSH_PHASE_MS", Kind: "ms", Doc: "EIP-8529's PUSH_PHASE in ms (unset: 0): within it, from a relay's first chunk of a group, the relay pushes each chunk it forwards to 2 peers; needs SMSG_SG_WOOF=1"},
	// internal/harness/smallsg_test.go:166, internal/harness/smallsgwoof_test.go:98, internal/harness/smallsgwoof_test.go:635
	{Env: "SMSG_SG_WOOF_REQUEST_DELAY_MS", Kind: "ms", Doc: "EIP-8529's REQUEST_DELAY in ms (unset: 0): a node asks for no chunk of a group until this long after it learned of the group; needs SMSG_SG_WOOF=1"},
	// internal/harness/smallmsg_test.go:282
	{Env: "SMSG_SLOTS", Kind: "int", Default: "2", Doc: "slots a cell (2); each is reported, and the reading takes the last"},
	// internal/harness/smallmsg_test.go:286
	{Env: "SMSG_SLOT_MS", Kind: "ms", Default: "12000", Doc: "the slot's length in ms (12000)"},
	// internal/harness/smallmsg_test.go:287
	{Env: "SMSG_SPREAD_MS", Kind: "ms", Default: "500", Doc: "each message is released at a uniform moment in [0, spread) ms after its slot's start plus SMSG_RELEASE_MS, the attestation time (500)"},
	// internal/harness/smallmsg_test.go:279
	{Env: "SMSG_SUBNETS", Kind: "int", Default: "1", Doc: "vote subnets, one topic each (1): every slot carries SMSG_COUNT messages in each, interleaved (message j of a slot is in subnet j mod S); subnet 0 is the segment topic, subnet s > 0 its indexed topic. Every node joins every subnet's topic and subscribes to those it is a member of; a publisher outside a message's subnet publishes through gossipsub's fanout"},
	// internal/harness/smallmsg_test.go:292
	{Env: "SMSG_SUB_BATCHES", Kind: "int", Default: "1", Doc: "the subnets' subscriptions in B batches of about equal (node, topic) pairs, topic by topic in the usual order, with SMSG_SUB_GAP_MS of virtual time (1000) and a synctest.Wait after each batch but the last (1: all at once, as before). Each subscription is announced to every peer in an RPC of its own, so all at once they are millions of small writes in flight together: setup's memory high. The meshes then form as before, with network.MeshFormation after the last batch"},
	// internal/harness/smallmsg_test.go:293
	{Env: "SMSG_SUB_GAP_MS", Kind: "ms", Default: "1000", Doc: "the virtual time in ms after each SMSG_SUB_BATCHES batch of subscriptions but the last (1000)"},
	// internal/harness/smallmsg_test.go:430
	{Env: "SMSG_T0_ASK", Kind: "refused", Doc: "refused: kind:ms,...: an ask wait per kind of SMSG_T0_KINDS on its topics, in place of SEGMENT_IWANT_DISCIPLINE_MS; TestSmallMessages refuses it (the old pubsub fork's per-kind mechanisms stay in the simulator's Prysm checkout)"},
	// internal/harness/smallmsg_test.go:430, internal/harness/smallsg_test.go:277, internal/harness/smallsgwhole_test.go:39, internal/harness/smallsgwhole_test.go:56
	{Env: "SMSG_T0_KINDS", Kind: "refused", Doc: "refused: kind,...: the whole arm's phase forwarding, pull rules, hose window and paced gossip on those background kinds' topics only; TestSmallMessages refuses it (the old pubsub fork's per-kind mechanisms stay in the simulator's Prysm checkout)"},
	// internal/harness/smallmsg_test.go:430
	{Env: "SMSG_T0_R", Kind: "refused", Doc: "refused: kind:r,...: a push degree per kind of SMSG_T0_KINDS on its topics, in place of SEGMENT_WHOLE_PHASE_R; TestSmallMessages refuses it (the old pubsub fork's per-kind mechanisms stay in the simulator's Prysm checkout)"},
	// internal/harness/smalltimeline_test.go:69
	{Env: "SMSG_TIMELINE_MS", Kind: "text", Doc: "the bin in ms (a whole number that divides the slot) of a per-slot timeline of data by kind, control by type and arrivals, sent and received, summed per tier; it counts only. Needs SMSG_TIMELINE_OUT"},
	// internal/harness/smalltimeline_test.go:71, internal/harness/smalltimeline_test.go:81
	{Env: "SMSG_TIMELINE_OUT", Kind: "text", Doc: "the path SMSG_TIMELINE_MS's timeline is written to as a CSV when the cell ends, one row per slot, tier, series and bin with a nonzero value; needs SMSG_TIMELINE_MS"},
	// internal/harness/smallmsg_test.go:285
	{Env: "SMSG_VALIDATE_QUEUE", Kind: "int", Default: "1000", Doc: "pubsub's validation queue (1000, Prysm's --pubsub-queue-size default; the harness's own is 600). Its front end takes no virtual time, so in a cell what bounds the pending validations is pubsub's per-topic throttle, 1,024"},
	// internal/harness/smallmsg_test.go:289
	{Env: "SMSG_VERIFY_US", Kind: "int", Default: "0", Doc: "verification CPU per message: every node runs a topic validator that waits for one of its workers and holds it c of virtual time; a node's own message is accepted at once, as Prysm's attestation validator does (0: no validator, as the payload cell)"},
	// internal/harness/smallmsg_test.go:284
	{Env: "SMSG_VERIFY_WORKERS", Kind: "int", Default: "4", Doc: "a node's verification workers (4)"},
	// internal/harness/smallparts_test.go:38, internal/harness/smallparts_test.go:44
	{Env: "SMSG_WINDOW_US", Kind: "text", Doc: "the partition exchange's window in µs (6000), which must be below every one-way latency between nodes of different partitions; needs SMSG_PARTS"},
}
