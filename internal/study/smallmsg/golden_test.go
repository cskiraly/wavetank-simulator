// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

// The small-messages study on fixed inputs:
//   - its configuration over fixed environments: smallConfigFromEnv, then the seacast-go kinds, the order and the
//     shapes in the order the cell reads them, with the configuration it gives or what it refuses;
//   - the cell's setup through Run, up to a knob the cell refuses (SEGMENT_DIFFUSION, the guard), so that no
//     case starts a network: the lines it logs and what it refuses first;
//   - the lines the study prints from fixed inputs: the seacast-go kinds' line without kinds, the WOOF setup and slot
//     lines, the stripe line, the WOOF window and the pace's check, the stagger's line and times, the order's line
//     and dump, and sukunrt's woof package's kinds, setup, slot and own sends lines.
//
// Each environment's piece runs in a child test binary (TestSmallMsgGoldenChild), since a refusing piece stops its
// test: the golden keeps each logged line without its file:line, which any edit may move. What needs a running cell
// (the kinds' groups, the reports, the timeline) is left to the smoke cells, and so are the cell's refusals after the
// guard's (the fault and gate knobs, SEGMENT_STOP_PULL).
//
// go test -run '^TestSmallMsgGolden$' ./internal/study/smallmsg -update-goldens writes the file afresh.

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/wavetank-simulator/internal/arm/seacastgo"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/report"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/thirdparty/woof"
	"github.com/libp2p/go-libp2p/core/peer"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
)

// smallMsgChildEnv names the piece a child test binary runs (TestSmallMsgGoldenChild).
const smallMsgChildEnv = "WAVETANK_SMALLMSG_GOLDEN_CHILD"

// smallMsgGuard stops the cell at its last refusals' first list, after every configuration read and before its
// workload and network.
const smallMsgGuard = "SEGMENT_DIFFUSION=1"

// smallMsgBG is a background mix the configuration accepts: a staggered aggregate kind and a proposer's block.
const smallMsgBG = "aggregates topics=1 count=64 bytes=266240 at=4000 cutoff=8000 pubs=tier:dc stagger=16:3300:100 " +
	"skip=covered ignore=subset; block topics=1 count=1 bytes=1048576 at=0 cutoff=4000 pubs=proposer:dc members=all"

// smallMsgCase is one piece a child test binary runs, under the KEY=VALUE pairs of env: config (the configuration)
// or cell (the cell's entry, with smallMsgGuard).
type smallMsgCase struct {
	piece string
	env   []string
}

// smallMsgCases are the configuration's and the setup's cases.
var smallMsgCases = []smallMsgCase{
	{"config", []string{"SMSG_COUNT=8"}},
	{"config", nil},
	{"config", []string{"SMSG_COUNT=0"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BYTES=x"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_SPREAD_MS=0", "SMSG_VERIFY_US=150", "SMSG_RELEASE_MS=100", "SMSG_SLOTS=3",
		"SMSG_SUBNETS=4", "SMSG_MEMBERS=home:2", "SMSG_SUB_BATCHES=3", "SMSG_SUB_GAP_MS=250", "SMSG_VALIDATE_QUEUE=600",
		"SMSG_VERIFY_WORKERS=2", "SMSG_SLOT_MS=6000", "SMSG_DEADLINE_MS=4000", "SMSG_SETUP_ONLY=1"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_AGGREGATORS=tier:dc"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_AGGREGATORS=tier:"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_AGGREGATORS=0"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_SETUP_ONLY=yes"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_PUBLISHERS=rotate"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_PUBLISHERS=7"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_PUBLISHERS=tier:home"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_PUBLISHERS=-1"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_PUBLISHERS=tier:"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_PAYLOAD=q6"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_PAYLOAD=zip"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_RELEASE_MS=2600"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_DEADLINE_MS=13000"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=Agg topics=1 count=2 bytes=10 at=0 cutoff=100 pubs=uniform"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=agg topics=1 count=2 bytes=10 at=0 cutoff=100 pubs=uniform; agg topics=1"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=agg topics=1 count=2 bytes=10 at=0 pubs=uniform"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=agg topics=1 count=2 bytes=10 at=0 cutoff=100"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=agg topics=1 count=2 bytes=10 at=0 cutoff=100 pubs=uniform color=red"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=agg topics=1 count=2 bytes=10 at=0 cutoff=100 pubs=uniform x"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=agg topics=1 count=2 bytes=10 at=100 cutoff=100 pubs=uniform"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=agg topics=1 count=2 bytes=10 at=200 cutoff=400 pubs=uniform stagger=0:1:1"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=agg topics=1 count=2 bytes=10 at=200 cutoff=400 pubs=uniform skip=covered"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=agg topics=2 count=2 bytes=10 at=200 cutoff=400 pubs=uniform stagger=2:100:10"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=agg topics=1 count=3 bytes=10 at=200 cutoff=400 pubs=uniform stagger=2:100:10"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=agg topics=1 count=2 bytes=10 at=200 cutoff=400 pubs=uniform stagger=2:200:10"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=agg topics=1 count=2 bytes=10 at=200 cutoff=400 pubs=uniform stagger=2:100:200"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=agg topics=1 count=2 bytes=10 at=200 cutoff=400 pubs=proposer:dc stagger=2:100:10"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_SG_FANIN=2"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SEGMENT_ARMS=phase", "SEGMENT_STRUCTURED_IDS=1",
		"SMSG_SG_KINDS=votes,aggregates,block", "SMSG_SEG_SHAPES=aggregates:17+17,block:64+64", "SMSG_SG_FANIN=2",
		"SMSG_SG_SENDQ=32", "SMSG_SG_STRIPE_MBPS=500", "SMSG_SG_GOSSIP_PACE=16", "SMSG_ORDER=block",
		"SMSG_ORDER_DUMP=/tmp/order.tsv"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SMSG_SG_KINDS=aggregates", "SMSG_SG_WOOF=1",
		"SMSG_SEG_SHAPES=aggregates:64+0", "SMSG_SG_WOOF_PUSH_PHASE_MS=250", "SMSG_SG_WOOF_REQUEST_DELAY_MS=100"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SMSG_SG_KINDS=aggregates", "SMSG_SG_WOOF=1",
		"SMSG_SEG_SHAPES=aggregates:17+17"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SMSG_SG_KINDS=aggregates,block", "SMSG_SG_WOOF=1"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SMSG_SG_KINDS=aggregates", "SMSG_SG_WOOF=2"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SMSG_SG_KINDS=aggregates", "SMSG_SG_WOOF=1",
		"SMSG_SG_FANIN=2"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SMSG_SG_KINDS=aggregates", "SMSG_SG_WOOF_PUSH_PHASE_MS=5"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SMSG_SG_KINDS=aggregates"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SEGMENT_ARMS=phase", "SMSG_SG_KINDS=votes,aggregates"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SEGMENT_ARMS=gs", "SMSG_SG_KINDS=votes,aggregates"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SEGMENT_ARMS=phase", "SEGMENT_STRUCTURED_IDS=1",
		"SMSG_SG_KINDS=votes,votes"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SEGMENT_ARMS=phase", "SEGMENT_STRUCTURED_IDS=1",
		"SMSG_SG_KINDS=votes,blob"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SEGMENT_ARMS=phase", "SEGMENT_STRUCTURED_IDS=1",
		"SMSG_SG_KINDS=votes,aggregates", "SMSG_SG_STRIPE_MBPS=fast"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SEGMENT_ARMS=phase", "SEGMENT_STRUCTURED_IDS=1",
		"SMSG_SG_KINDS=votes,aggregates", "SMSG_SG_GOSSIP_PACE=700000001"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SEGMENT_ARMS=phase", "SEGMENT_STRUCTURED_IDS=1",
		"SMSG_SG_KINDS=votes,aggregates", "SMSG_TIMELINE_MS=100"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SEGMENT_ARMS=phase", "SEGMENT_STRUCTURED_IDS=1",
		"SMSG_SG_KINDS=votes,aggregates"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SEGMENT_ARMS=phase", "SEGMENT_STRUCTURED_IDS=1",
		"SMSG_SG_KINDS=votes,aggregates", "SMSG_SEG_SHAPES=aggregates:17+17,aggregates:4+0"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SEGMENT_ARMS=phase", "SEGMENT_STRUCTURED_IDS=1",
		"SMSG_SG_KINDS=votes,aggregates", "SMSG_SEG_SHAPES=block:4+0"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SEGMENT_ARMS=phase", "SEGMENT_STRUCTURED_IDS=1",
		"SMSG_SG_KINDS=votes,aggregates", "SMSG_SEG_SHAPES=aggregates:0+1"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_SEG_SHAPES=aggregates:4+0"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SMSG_ORDER=block,block"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_ORDER_DUMP=/tmp/order.tsv"}},
	{"cell", []string{"SMSG_COUNT=8", "SEGMENT_MESH_SIZES=40", "SEGMENT_ARMS=whole"}},
	{"cell", []string{"SMSG_COUNT=8", "SEGMENT_MESH_SIZES=40,50", "SEGMENT_ARMS=whole"}},
	{"cell", []string{"SMSG_COUNT=8", "SEGMENT_MESH_SIZES=1", "SEGMENT_ARMS=whole"}},
	{"cell", []string{"SMSG_COUNT=8", "SEGMENT_MESH_SIZES=40"}},
	{"cell", []string{"SMSG_COUNT=8", "SEGMENT_MESH_SIZES=40", "SEGMENT_ARMS=whole", "SMSG_AGGREGATORS=41"}},
	{"cell", []string{"SMSG_COUNT=8", "SEGMENT_MESH_SIZES=40", "SEGMENT_ARMS=whole", "SMSG_PUBLISHERS=40"}},
	{"cell", []string{"SMSG_COUNT=8", "SEGMENT_MESH_SIZES=40", "SEGMENT_ARMS=whole", "SMSG_AGGREGATORS=tier:dc"}},
	{"cell", []string{"SMSG_COUNT=8", "SEGMENT_MESH_SIZES=40", "SEGMENT_ARMS=whole", "SEGMENT_TIERS=dc:10:1000/1000,home:30:50/25",
		"SMSG_AGGREGATORS=tier:dc", "SMSG_PUBLISHERS=tier:home"}},
	{"cell", []string{"SMSG_COUNT=8", "SEGMENT_MESH_SIZES=40", "SEGMENT_ARMS=whole", "SMSG_PHASE_ALL=0"}},
	{"cell", []string{"SMSG_COUNT=8", "SEGMENT_MESH_SIZES=40", "SEGMENT_ARMS=whole", "SMSG_PHASE_ALL=2"}},
	{"cell", []string{"SMSG_COUNT=8", "SEGMENT_MESH_SIZES=40", "SEGMENT_ARMS=whole", "SMSG_EXPIRE=1"}},
	{"cell", []string{"SMSG_COUNT=8", "SEGMENT_MESH_SIZES=40", "SEGMENT_ARMS=phase"}},
	{"cell", []string{"SMSG_COUNT=8", "SEGMENT_MESH_SIZES=40", "SEGMENT_ARMS=phase", "SEGMENT_STRUCTURED_IDS=1",
		"SMSG_PHASE_ALL=0", "SMSG_SG_KINDS=votes"}},
	{"cell", []string{"SMSG_COUNT=8", "SEGMENT_MESH_SIZES=40", "SEGMENT_ARMS=phase", "SEGMENT_STRUCTURED_IDS=1",
		"SMSG_PHASE_ALL=0", "SMSG_SG_KINDS=votes,aggregates", "SMSG_BG=" + smallMsgBG, "SEGMENT_TIERS=dc:10:1000/1000,home:30:50/25",
		"SMSG_SEG_SHAPES=aggregates:17+17"}},
	{"cell", []string{"SMSG_COUNT=8", "SEGMENT_MESH_SIZES=40", "SEGMENT_ARMS=phase", "SEGMENT_STRUCTURED_IDS=1",
		"SMSG_PHASE_ALL=0", "SMSG_SG_KINDS=votes,aggregates,block", "SMSG_BG=" + smallMsgBG,
		"SEGMENT_TIERS=dc:10:1000/1000,home:30:50/25", "SMSG_SEG_SHAPES=aggregates:17+17,block:64+64"}},
	{"cell", []string{"SMSG_COUNT=8", "SEGMENT_MESH_SIZES=40", "SEGMENT_ARMS=whole", "SEGMENT_MESSAGES=2"}},
	// SEGMENT_RS_CODE beside an arm without SEGMENT_PARITY: a shape with parity is the coded group it needs, and a
	// shape without parity isn't one.
	{"cell", []string{"SMSG_COUNT=8", "SEGMENT_MESH_SIZES=40", "SEGMENT_ARMS=phase", "SEGMENT_STRUCTURED_IDS=1",
		"SMSG_PHASE_ALL=0", "SMSG_SG_KINDS=votes,aggregates", "SMSG_BG=" + smallMsgBG, "SEGMENT_TIERS=dc:10:1000/1000,home:30:50/25",
		"SMSG_SEG_SHAPES=aggregates:17+17", "SEGMENT_RS_CODE=leo8"}},
	{"cell", []string{"SMSG_COUNT=8", "SEGMENT_MESH_SIZES=40", "SEGMENT_ARMS=phase", "SEGMENT_STRUCTURED_IDS=1",
		"SMSG_PHASE_ALL=0", "SMSG_SG_KINDS=votes,aggregates", "SMSG_BG=" + smallMsgBG, "SEGMENT_TIERS=dc:10:1000/1000,home:30:50/25",
		"SMSG_SEG_SHAPES=aggregates:17+0", "SEGMENT_RS_CODE=leo8"}},
	// sukunrt's woof package (SMSG_WOOF_ENGINE, SMSG_WOOF_STOPFETCH), after the earlier cases so that their numbers stay.
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SMSG_SG_KINDS=aggregates", "SMSG_SG_WOOF=1",
		"SMSG_SEG_SHAPES=aggregates:64+0", "SMSG_WOOF_ENGINE=sukunrt"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SMSG_SG_KINDS=aggregates", "SMSG_SG_WOOF=1",
		"SMSG_SEG_SHAPES=aggregates:64+0", "SMSG_WOOF_ENGINE=sukunrt", "SMSG_WOOF_STOPFETCH=1", "SMSG_SG_WOOF_PUSH_PHASE_MS=250",
		"SMSG_SG_WOOF_REQUEST_DELAY_MS=100", "SMSG_ORDER=block"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SMSG_SG_KINDS=aggregates", "SMSG_SG_WOOF=1",
		"SMSG_SEG_SHAPES=aggregates:17+17", "SMSG_WOOF_ENGINE=sukunrt"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SMSG_SG_KINDS=aggregates", "SMSG_WOOF_ENGINE=sukunrt"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SMSG_SG_KINDS=aggregates", "SMSG_SG_WOOF=1",
		"SMSG_WOOF_ENGINE=kamil"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SMSG_SG_KINDS=aggregates", "SMSG_SG_WOOF=1",
		"SMSG_WOOF_ENGINE=sukunrt", "SMSG_SG_SENDQ=4"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SMSG_SG_KINDS=aggregates", "SMSG_SG_WOOF=1",
		"SMSG_WOOF_ENGINE=sukunrt", "SMSG_SG_GOSSIP_PACE=16"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SMSG_SG_KINDS=aggregates", "SMSG_SG_WOOF=1",
		"SMSG_WOOF_ENGINE=sukunrt", "SMSG_ORDER=aggregates"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SMSG_SG_KINDS=aggregates", "SMSG_SG_WOOF=1",
		"SMSG_WOOF_STOPFETCH=1"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SMSG_SG_KINDS=aggregates", "SMSG_SG_WOOF=1",
		"SMSG_WOOF_ENGINE=sukunrt", "SMSG_WOOF_STOPFETCH=yes"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_WOOF_ENGINE=sukunrt"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_WOOF_STOPFETCH=1"}},
	// SMSG_SG_AGG_RULE=off has no rule to act on under sukunrt's package.
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SMSG_SG_KINDS=aggregates", "SMSG_SG_WOOF=1",
		"SMSG_SEG_SHAPES=aggregates:64+0", "SMSG_WOOF_ENGINE=sukunrt", "SMSG_SG_AGG_RULE=off"}},
	// Whole messages (shapes 1+0, the whole column) and the drop of seacast-go's kinds (SMSG_EXPIRE), sgunit.go.
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG + "; " + smallMsgColumns, "SEGMENT_ARMS=phase",
		"SEGMENT_STRUCTURED_IDS=1", "SMSG_SG_KINDS=votes,aggregates,block,columns",
		"SMSG_SEG_SHAPES=aggregates:1+0,block:1+0,columns:1+0", "SMSG_EXPIRE=votes:12000,aggregates:12000"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG + "; " + smallMsgColumns, "SEGMENT_ARMS=phase",
		"SEGMENT_STRUCTURED_IDS=1", "SMSG_SG_KINDS=votes,aggregates,block,columns",
		"SMSG_SEG_SHAPES=aggregates:1+0,block:1+0,columns:3+0"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SEGMENT_ARMS=phase", "SEGMENT_STRUCTURED_IDS=1",
		"SMSG_SG_KINDS=votes,aggregates", "SMSG_EXPIRE=block:12000"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SEGMENT_ARMS=phase", "SEGMENT_STRUCTURED_IDS=1",
		"SMSG_SG_KINDS=votes,aggregates", "SMSG_EXPIRE=votes:0"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=" + smallMsgBG, "SMSG_SG_KINDS=aggregates", "SMSG_SG_WOOF=1",
		"SMSG_SEG_SHAPES=aggregates:64+0", "SMSG_WOOF_ENGINE=sukunrt", "SMSG_EXPIRE=aggregates:12000"}},
	{"cell", []string{"SMSG_COUNT=8", "SEGMENT_MESH_SIZES=40", "SEGMENT_ARMS=phase", "SEGMENT_STRUCTURED_IDS=1",
		"SMSG_PHASE_ALL=0", "SMSG_SG_KINDS=votes,aggregates,block", "SMSG_BG=" + smallMsgBG,
		"SEGMENT_TIERS=dc:10:1000/1000,home:30:50/25", "SMSG_SEG_SHAPES=aggregates:1+0,block:1+0",
		"SMSG_EXPIRE=votes:12000,aggregates:12000"}},
	// Publishers by weight, and a kind's slots and their sizes (orbit.go).
	{"config", []string{"SMSG_COUNT=8", "SMSG_SLOTS=5", "SMSG_PUBLISHERS=mix:pools=2016,home=32",
		"SMSG_BG=block topics=1 count=1 bytes=10 at=0 cutoff=4000 pubs=mix:pools=3,home=1 slots=1,5 slotbytes=5:40"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_PUBLISHERS=mix:pools=0"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=block topics=1 count=1 bytes=10 at=0 cutoff=4000 pubs=mix:pools"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=block topics=1 count=1 bytes=10 at=0 cutoff=4000 pubs=uniform slots=1,3"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=block topics=1 count=1 bytes=10 at=0 cutoff=4000 pubs=uniform slotbytes=3:4"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=block topics=1 count=1 bytes=10 at=0 cutoff=4000 pubs=uniform slots=1 slotbytes=2:4"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=agg topics=1 count=2 bytes=10 at=200 cutoff=400 pubs=mix:dc=1 stagger=2:100:10"}},
	{"cell", []string{"SMSG_COUNT=8", "SEGMENT_MESH_SIZES=40", "SEGMENT_ARMS=whole", "SEGMENT_TIERS=dc:10:1000/1000,home:30:50/25",
		"SMSG_PUBLISHERS=mix:dc=3,pools=1"}},
	// after=block (orbit.go).
	{"config", []string{"SMSG_COUNT=8", "SMSG_VOTE_RULES=arrival", "SMSG_BG=payload topics=1 count=1 bytes=10 at=0 cutoff=4000 pubs=uniform after=block"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_BG=payload topics=1 count=1 bytes=10 at=0 cutoff=4000 pubs=uniform after=block"}},
	{"config", []string{"SMSG_COUNT=8", "SMSG_VOTE_RULES=arrival", "SMSG_BG=block topics=1 count=1 bytes=10 at=0 cutoff=4000 pubs=uniform after=block"}},
}

// smallMsgColumns is a column kind for the whole-message cases: four columns of 43,008 B, every node a member.
const smallMsgColumns = "columns topics=4 count=1 bytes=43008 at=1000 cutoff=6000 pubs=proposer:dc members=all"

// TestSmallMsgGoldenChild runs one piece under the knobs of its environment, for TestSmallMsgGolden, which reads the
// lines it logs and whether it failed. Any other run skips it.
func TestSmallMsgGoldenChild(t *testing.T) {
	switch piece := scenario.Getenv(smallMsgChildEnv); piece {
	case "":
		t.Skip("TestSmallMsgGolden runs it")
	case "config":
		// The cell's reads of its configuration, in its order (Run), under the one arm SEGMENT_ARMS
		// names, whole when unset.
		arm := scenario.Getenv("SEGMENT_ARMS")
		if arm == "" {
			arm = "whole"
		}
		cfg := smallConfigFromEnv(t)
		smallSGKindsFromEnv(t, &cfg, arm)
		cfg.order, cfg.orderDump = smallOrderFromEnv(t, cfg)
		if spec := scenario.Getenv("SMSG_SEG_SHAPES"); spec != "" {
			cfg.segShapes = smallSegShapesFromEnv(t, cfg, spec)
		}
		smallSGShapes(t, cfg)
		t.Logf("%+v", cfg)
	case "cell":
		Run(t, synctestBubble(t))
	default:
		t.Fatalf("unknown piece %q", piece)
	}
}

// smallMsgLogLine is a line a test logs in a -test.v run, with its file:line.
var smallMsgLogLine = regexp.MustCompile(`^    \S+\.go:\d+: (.*)$`)

// smallMsgChild runs one piece in a child test binary and gives whether it passed and the lines it logged, without
// their file:line.
func smallMsgChild(t *testing.T, c smallMsgCase) (bool, []string) {
	t.Helper()
	var env []string
	for _, kv := range scenario.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(k, "SEGMENT_") || strings.HasPrefix(k, "SMSG_") || k == smallMsgChildEnv {
			continue
		}
		env = append(env, kv)
	}
	env = append(env, smallMsgChildEnv+"="+c.piece)
	env = append(env, c.env...)
	if c.piece == "cell" {
		env = append(env, smallMsgGuard)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestSmallMsgGoldenChild$", "-test.v", "-test.count=1")
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) {
			t.Fatalf("child %s %v: %v", c.piece, c.env, err)
		}
	}
	if !strings.Contains(string(out), "--- PASS: TestSmallMsgGoldenChild") &&
		!strings.Contains(string(out), "--- FAIL: TestSmallMsgGoldenChild") {
		t.Fatalf("child %s %v did not run:\n%s", c.piece, c.env, out)
	}
	var lines []string
	for _, l := range strings.Split(string(out), "\n") {
		if m := smallMsgLogLine.FindStringSubmatch(l); m != nil {
			lines = append(lines, m[1])
		} else if rest, ok := strings.CutPrefix(l, "        "); ok && len(lines) > 0 {
			lines[len(lines)-1] += " / " + rest
		}
	}
	return err == nil, lines
}

// smallMsgOrderCase is TestSmallOrder's second record: node 0 published message 0 of a block kind at 1000 ms; node 1
// read indices 3, 3 again and 70; node 2 read 0, 1 and 2 from node 1, by push, answer and push, the last at 1400 ms.
func smallMsgOrderCase() (*smallWorkload, *smallRecords, *smallOrder, func(peer.ID) int) {
	w := &smallWorkload{kinds: []smallKind{{spec: smallKindSpec{name: "votes"}},
		{spec: smallKindSpec{name: "block"}, member: [][]bool{{true, true, true}}}},
		msgs: make([][][]byte, 1), kind: []int{1}, subnet: []int{0}, need: []int{3}, pub: []int{0}, perSlot: 1}
	rec := &smallRecords{arr: make([][]atomic.Int64, 3), pub: make([]atomic.Int64, 1), skipped: make([]atomic.Bool, 1)}
	for i := range rec.arr {
		rec.arr[i] = make([]atomic.Int64, 1)
	}
	ms := func(n int64) int64 { return n * int64(time.Millisecond) }
	o := newSmallOrder(w, map[string]bool{"block": true}, 3)
	o.log[1][0] = []smallArrival{{at: ms(1100), from: "n2", index: 3, mark: orderPending},
		{at: ms(1150), from: "n0", index: 3, dup: true, mark: orderPending}, {at: ms(1200), from: "n0", index: 70, mark: orderPending}}
	o.log[2][0] = []smallArrival{{at: ms(1100), from: "n1", index: 0, mark: orderPending},
		{at: ms(1200), from: "n1", index: 1, mark: orderPending}, {at: ms(1400), from: "n1", index: 2, mark: orderPending}}
	o.log[0][0] = []smallArrival{{at: ms(1000), from: "n0", index: 9, mark: orderNoMark}}
	for j, m := range []int8{seacastgo.WritePush, seacastgo.WriteAnswer, seacastgo.WritePush} {
		o.wrote(1, 2, 0, int32(j), m) // lint:ignore uintcast -- j is below 3.
	}
	rec.pub[0].Store(ms(1000))
	rec.arr[2][0].Store(ms(1400))
	ids := map[peer.ID]int{"n0": 0, "n1": 1, "n2": 2}
	idx := func(p peer.ID) int {
		if j, ok := ids[p]; ok {
			return j
		}
		return -1
	}
	return w, rec, o, idx
}

// smallMsgWoofDiag is TestSmallSGWoofLine's diagnostics and counters: one published group, its 64 chunks pushed
// twice but index 5 once, and distinct counts everywhere else.
func smallMsgWoofDiag() (*smallSGWoofDiag, map[string]int64) {
	d := newSmallSGWoofDiag(1, 1)
	d.published[0].Store(true)
	for x := range d.pushes[0] {
		d.pushes[0][x].Store(2)
	}
	d.pushes[0][5].Store(1)
	d.again.Store(7)
	d.multi.Store(8)
	d.pops[seacast.PopKept].Store(130)
	d.pops[seacast.PopCancelled].Store(3)
	d.pops[seacast.PopSentOnce].Store(2)
	d.pops[seacast.PopProjected].Store(1)
	ctr := map[string]int64{"OneAskHeld": 101, "OneAskFreed": 102, "Retry": 103, "RetryDeferred": 104, "PromiseBroken": 105,
		"LastResort": 106, "SentOnce": 107, "SourcePlan": 151, "Cancelled": 108, "ExpiredDiscard": 109, "Unpushed": 11,
		"PushPhaseOver": 14, "StartDeferred": 15, "StartEnded": 16}
	return d, ctr
}

// smallMsgSukunCase is the engine's state for the golden's lines over two nodes: message 0's aggregate, 64 chunks of
// 100 B, the package's own cut, delivered at node 1; and message 1's, one chunk of 100 B, another cut than the
// package's.
func smallMsgSukunCase() (*smallSGSukun, *smallRecords) {
	var cut [][]byte
	for j := range woof.TotalProofChunks {
		cut = append(cut, bytes.Repeat([]byte{byte(j)}, 100))
	}
	sk := newSmallSGSukun([][][]byte{cut, {bytes.Repeat([]byte{7}, 100)}}, 2, 2, smallSGWoofTimes{}, 4*time.Second)
	rec := &smallRecords{arr: [][]atomic.Int64{make([]atomic.Int64, 2), make([]atomic.Int64, 2)}}
	rec.arr[1][0].Store(1)
	return sk, rec
}

// TestSmallMsgGolden pins the small-messages study on fixed inputs (the file's head says which).
func TestSmallMsgGolden(t *testing.T) {
	var b strings.Builder

	fmt.Fprintln(&b, "# the configuration and the setup (a child test binary)")
	for i, c := range smallMsgCases {
		passed, lines := smallMsgChild(t, c)
		outcome := "failed"
		if passed {
			outcome = "passed"
		}
		name := "no knob"
		if len(c.env) > 0 {
			name = strings.Join(c.env, " ")
		}
		fmt.Fprintf(&b, "%d %s, %s: %s\n", i+1, c.piece, name, outcome)
		for _, l := range lines {
			fmt.Fprintf(&b, "  %s\n", l)
		}
	}

	fmt.Fprintln(&b, "# the seacast-go kinds' line without kinds")
	for _, c := range []struct {
		segment, sg int
		phase, ids  string
		woof        bool
	}{
		{0, 0, "", "", false}, {16, 0, "", "", false}, {0, 16, "", "1", false}, {4, 16, "lockstep", "1", false},
		{0, 0, "random-last", "", true},
	} {
		t.Setenv("SEGMENT_HEARTBEAT_PHASE", c.phase)
		t.Setenv("SEGMENT_STRUCTURED_IDS", c.ids)
		sg := &smallSG{cp: &cell.SeacastGoPath{Pace: c.segment}, w: &smallWorkload{}}
		if c.woof {
			sg.woof = newSmallSGWoofDiag(1, 1)
		}
		sg.setPace(c.sg)
		fmt.Fprintf(&b, "SEGMENT_GOSSIP_PACE %d, SMSG_SG_GOSSIP_PACE %d, SEGMENT_HEARTBEAT_PHASE %q, SEGMENT_STRUCTURED_IDS %q, WOOF %v: %s\n",
			c.segment, c.sg, c.phase, c.ids, c.woof, sg.kindsLine())
	}
	t.Setenv("SEGMENT_HEARTBEAT_PHASE", "")
	t.Setenv("SEGMENT_STRUCTURED_IDS", "")

	fmt.Fprintln(&b, "# the WOOF setup line")
	sg := &smallSG{woof: newSmallSGWoofDiag(1, 1), woofChunkBytes: 4161}
	fmt.Fprintf(&b, "network 3: %s\n", sg.woofSetup())
	sg.woof.times = smallSGWoofTimes{250 * time.Millisecond, 100 * time.Millisecond}
	fmt.Fprintf(&b, "network 2: %s\n", sg.woofSetup())

	fmt.Fprintln(&b, "# the WOOF slot line")
	d, ctr := smallMsgWoofDiag()
	total := func(name string) int64 { return ctr[name] }
	fmt.Fprintf(&b, "network 3: %s\n", woofLine(d, total, 12, 13))
	d.times = smallSGWoofTimes{250 * time.Millisecond, 100 * time.Millisecond}
	fmt.Fprintf(&b, "network 2: %s\n", woofLine(d, total, 12, 13))

	fmt.Fprintln(&b, "# the WOOF window and the pace's check")
	for _, n := range []int{0, 4161, smallSGWoofChunkCeiling} {
		fmt.Fprintf(&b, "window at %d B: %v\n", n, smallSGWoofWindow(n))
	}
	for _, k := range []int{0, 16, 700000000, 700000001} {
		fmt.Fprintf(&b, "pace %d at 700ms: %v\n", k, smallSGPaceCheck(k, 700*time.Millisecond))
	}

	fmt.Fprintln(&b, "# the stripe line")
	up := []int{50, 1000, 1000, 10000, 1000, 25, 500}
	for i := range up {
		up[i] *= simlibp2p.OneMbps
	}
	for _, c := range []struct {
		knob   string
		stripe int
	}{{"", seacast.StripeUplink}, {"500", 500 * simlibp2p.OneMbps}, {"off", -1}, {"20000", 20000 * simlibp2p.OneMbps}} {
		t.Setenv("SMSG_SG_STRIPE_MBPS", c.knob)
		fmt.Fprintf(&b, "SMSG_SG_STRIPE_MBPS %q: %s\n", c.knob, (&smallSG{stripe: c.stripe}).stripeLine(up))
	}
	t.Setenv("SMSG_SG_STRIPE_MBPS", "")

	fmt.Fprintln(&b, "# the stagger's line and times")
	for _, st := range []smallStagger{
		{positions: 16, collect: 3300 * time.Millisecond, step: 100 * time.Millisecond},
		{positions: 16, collect: 3300 * time.Millisecond, step: 100 * time.Millisecond, skip: true},
		{positions: 4, collect: 2000 * time.Millisecond, step: 250 * time.Millisecond, subset: true},
		{positions: 1, skip: true, subset: true},
	} {
		var times []string
		for _, p := range []int{0, 1, st.positions - 1} {
			c, r := st.times(4*time.Second, p)
			times = append(times, fmt.Sprintf("%d: %v, %v", p, c, r))
		}
		fmt.Fprintf(&b, "%s; times from a release at 4s: %s\n", st, strings.Join(times, "; "))
	}

	fmt.Fprintln(&b, "# the order's line and dump")
	w, rec, o, idx := smallMsgOrderCase()
	fmt.Fprintf(&b, "line: %s\n", o.line(w, rec, 0, func(int) string { return "seacast-go" }, idx))
	path := t.TempDir() + "/order.tsv"
	if err := o.dump(path, w, rec, 0, idx); err != nil {
		t.Fatal(err)
	}
	dump, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range strings.Split(strings.TrimSpace(string(dump)), "\n") {
		fmt.Fprintf(&b, "dump: %s\n", strings.ReplaceAll(l, "\t", " "))
	}

	fmt.Fprintln(&b, "# sukunrt's woof package's lines (SMSG_WOOF_ENGINE)")
	sk, rec := smallMsgSukunCase()
	fmt.Fprintf(&b, "kinds: %s\n", sk.kindsLine())
	fmt.Fprintf(&b, "setup at 0/0: %s\n", sk.setupLine())
	p := smallSGSukunPairs{pairs: 21, delivered: 15, heardNoChunk: 1, heardRecent: 2, someChunks: 3}
	st := woof.Stats{Pushed: 31, Served: 32, RequestsSent: 33, RequestsIgnored: 34, RequestExpiries: 35, ChunksReceived: 36,
		DuplicateChunks: 37, DuplicateChunkBytes: 38, DuplicateHeaders: 39, AnnouncesToComplete: 40, Completed: 41, Invalid: 42}
	st.Rejects[1], st.Ignores[2] = 43, 44
	fmt.Fprintf(&b, "slot at 0/0: %s\n", sk.line(0, 12, 11, 4, 1, 5, p, st))
	sk.times = smallSGWoofTimes{250 * time.Millisecond, 100 * time.Millisecond}
	sk.sf = newSmallSGSukunStop(sk, 2, func(int) int { return 0 }, func(int) *[]uint64 { return voteSet(0) }, rec.arr)
	sk.sf.atHold.Store(2)
	sk.sf.atHeader.Store(1)
	sk.sf.stopped[1][0].Store(true)
	fmt.Fprintf(&b, "setup at 250/100 with StopFetching: %s\n", sk.setupLine())
	fmt.Fprintf(&b, "slot at 250/100 with StopFetching: %s\n", sk.line(0, 12, 11, 4, 1, 5, p, st))
	fmt.Fprintf(&b, "own sends: %s\n", report.KindEngineOwnSendsLine("aggregates", 4, 10, 1, 4))

	checkGoldenIn(t, "smallmsg", "smallmsg", b.String())
}

var updateGoldens = flag.Bool("update-goldens", false, "write testdata/smallmsg/*.golden afresh")

// checkGoldenIn compares got with testdata/<dir>/<name>.golden, or writes it under -update-goldens.
func checkGoldenIn(t *testing.T, dir, name, got string) {
	t.Helper()
	p := filepath.Join("testdata", dir, name+".golden")
	if *updateGoldens {
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("%s: %v (run with -update-goldens to write it)", p, err)
	}
	if string(want) != got {
		wl, gl := strings.Split(string(want), "\n"), strings.Split(got, "\n")
		for i := 0; i < max(len(wl), len(gl)); i++ {
			var w, g string
			if i < len(wl) {
				w = wl[i]
			}
			if i < len(gl) {
				g = gl[i]
			}
			if w != g {
				t.Fatalf("%s: line %d differs:\nwant %q\ngot  %q", p, i+1, w, g)
			}
		}
	}
}

// synctestBubble is the bubble the driver runs a cell's network in, made from the test's *testing.T: Test runs f in a
// synctest bubble and hands it the bubble's own *testing.T, and Wait is synctest.Wait.
func synctestBubble(t *testing.T) cell.Bubble {
	return cell.Bubble{
		Test: func(f func(t cell.TB)) { synctest.Test(t, func(t *testing.T) { f(t) }) },
		Wait: synctest.Wait,
	}
}
