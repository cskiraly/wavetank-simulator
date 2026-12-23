// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	seacast "github.com/cskiraly/seacast-go"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
)

// The SEACAST row beside the whole arm: SMSG_SG_KINDS=aggregates beside SEGMENT_ARMS=whole without SMSG_SG_WOOF runs
// the aggregates on seacast-go's Waggle binding configured as SEACAST, with the payload cell's seacast-go node
// settings (seacastgo.Path.NodeConfig), and push degrees from its own knobs, since the whole arm gives none:
//   - SMSG_SG_R=<r>: a node's push degree (seacast.Config.RNode, and the source's, SourceR, unless SEGMENT_SG_SOURCE_R
//     sets it above 0), as SEGMENT_A_PHASE_R gives it beside the phase arm;
//   - SMSG_SG_R_FAST=<r> with SMSG_SG_FAST_MBPS=<m> (500 unset): the push degree of a node whose own uplink is at
//     least m Mbps, as SEGMENT_A_PHASE_R_FAST and SEGMENT_A_PHASE_R_FAST_MBPS give it beside the phase arm;
//   - the aggregates are the binding's lone type, so the nodes run without relations (seacast.Config.LoneType): every
//     link is joined and a relation both ways;
//   - the aggregates keep pq-silver's rule (sgagg.go), as in every cell that carries them on seacast-go, unless
//     SMSG_SG_AGG_RULE=off takes its hold away.
//
// This is the research harness's row of the same name, which ran the post-quantum slot comparison's "SEACAST on the
// aggregates" cells with SMSG_SG_R=2 SMSG_SG_R_FAST=6 SEGMENT_SG_SOURCE_R=2.

// smallSGSeacast is the SEACAST row's push degrees: r, and rFast at a node whose own uplink is at least fastMbps Mbps
// (rFast 0: every node at r).
type smallSGSeacast struct {
	r, rFast, fastMbps int
}

// smallSGSeacastFromEnv reads SMSG_SG_R, SMSG_SG_R_FAST and SMSG_SG_FAST_MBPS through getenv; nil without SMSG_SG_R.
func smallSGSeacastFromEnv(getenv func(string) string) (*smallSGSeacast, error) {
	whole := func(name string) (int, error) {
		v := getenv(name)
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			return 0, fmt.Errorf("bad %s %q (want a whole number >= 1)", name, v)
		}
		return n, nil
	}
	if getenv("SMSG_SG_R") == "" {
		for _, k := range []string{"SMSG_SG_R_FAST", "SMSG_SG_FAST_MBPS"} {
			if getenv(k) != "" {
				return nil, fmt.Errorf("%s is a push degree of the SEACAST row, and needs SMSG_SG_R", k)
			}
		}
		return nil, nil
	}
	sc := &smallSGSeacast{}
	var err error
	if sc.r, err = whole("SMSG_SG_R"); err != nil {
		return nil, err
	}
	switch {
	case getenv("SMSG_SG_R_FAST") != "":
		if sc.rFast, err = whole("SMSG_SG_R_FAST"); err != nil {
			return nil, err
		}
		sc.fastMbps = 500
		if getenv("SMSG_SG_FAST_MBPS") != "" {
			if sc.fastMbps, err = whole("SMSG_SG_FAST_MBPS"); err != nil {
				return nil, err
			}
		}
	case getenv("SMSG_SG_FAST_MBPS") != "":
		return nil, errors.New("SMSG_SG_FAST_MBPS is the uplink of SMSG_SG_R_FAST's nodes, and needs it")
	}
	return sc, nil
}

// smallSGSeacastCheck refuses the SEACAST row (sc) where it can't run: beside an arm other than the whole arm, which
// gives no push degree; with SMSG_SG_WOOF, whose degrees are the WOOF preset's; on anything but the aggregates alone,
// since the row is the binding's lone type, whose nodes keep no relations and send no JOIN, which more than one kind
// and the votes' and the columns' custody need; and with SEGMENT_GOSSIP_PACE, which would pace the whole arm's router
// too (gossipsub.PaceOpts), where the row's nodes take theirs from SMSG_SG_GOSSIP_PACE. kinds is SMSG_SG_KINDS' kinds,
// and getenv reads the environment.
func smallSGSeacastCheck(sc *smallSGSeacast, armName string, woof bool, kinds map[string]bool, getenv func(string) string) error {
	switch {
	case sc == nil:
		return nil
	case armName != "whole":
		return fmt.Errorf("SMSG_SG_R sets the push degrees of the SEACAST row beside the whole arm; the %s arm gives its own", armName)
	case woof:
		return errors.New("SMSG_SG_R sets the SEACAST row's push degrees, and SMSG_SG_WOOF the WOOF arm's: one of them")
	case len(kinds) != 1 || !kinds["aggregates"]:
		return errors.New("the SEACAST row (SMSG_SG_R) runs the aggregates alone (SMSG_SG_KINDS=aggregates): its nodes " +
			"keep no relations and send no JOIN, which more than one kind and the votes' and the columns' custody need")
	case getenv("SEGMENT_GOSSIP_PACE") != "":
		return errors.New("SEGMENT_GOSSIP_PACE would pace the whole arm's router too: the SEACAST row's nodes take their " +
			"pace from SMSG_SG_GOSSIP_PACE")
	}
	return nil
}

// degree is the row's push degree at a node whose own uplink is bps.
func (sc *smallSGSeacast) degree(bps int) int {
	if sc.rFast > 0 && bps >= sc.fastMbps*simlibp2p.OneMbps {
		return sc.rFast
	}
	return sc.r
}

// smallSGAggRuleFromEnv reads SMSG_SG_AGG_RULE: off takes pq-silver's hold away from the aggregates on seacast-go
// (smallSGAggRule.noHold), so that a cell measures the hold alone. The rule still ranks each group and writes its
// claim. kinds is SMSG_SG_KINDS' kinds, which must carry the aggregates, and sukun is SMSG_WOOF_ENGINE=sukunrt, under
// which the aggregates run on sukunrt's package, with no rule to take the hold from.
func smallSGAggRuleFromEnv(getenv func(string) string, kinds map[string]bool, sukun bool) (off bool, err error) {
	switch v := getenv("SMSG_SG_AGG_RULE"); v {
	case "":
		return false, nil
	case "off":
		if !kinds["aggregates"] {
			return false, errors.New("SMSG_SG_AGG_RULE=off needs the aggregates in SMSG_SG_KINDS, where pq-silver's rule runs")
		}
		if sukun {
			return false, errors.New("SMSG_SG_AGG_RULE=off needs the aggregates on seacast-go, not on sukunrt's package (SMSG_WOOF_ENGINE), which runs no aggregate rule")
		}
		return true, nil
	default:
		return false, fmt.Errorf("bad SMSG_SG_AGG_RULE %q (want off)", v)
	}
}

// aggRuleWords says how the aggregates' rule runs, for the cell's setup lines; "" without the aggregates on seacast-go.
func (sg *smallSG) aggRuleWords() string {
	switch {
	case sg.aggs == nil:
		return ""
	case sg.aggNoHold:
		return "pq-silver's rule attached without its hold (SMSG_SG_AGG_RULE=off: it ranks each group and writes the " +
			"claim, and holds none)"
	}
	return "pq-silver's rule attached"
}

// seacastSetup is the SEACAST row's settings for the cell's setup lines, with uplinks the nodes' own and sample a
// node's settings as NodeConfig makes them at push degree 0 (so its SourceR is SEGMENT_SG_SOURCE_R's override, 0
// without one); "" without the row.
func (sg *smallSG) seacastSetup(uplinks []int, sample seacast.Config) string {
	sc := sg.seacast
	if sc == nil {
		return ""
	}
	degrees := fmt.Sprintf("push degree %d (SMSG_SG_R), every node", sc.r)
	if sc.rFast > 0 {
		fast := 0
		for _, bps := range uplinks {
			if bps >= sc.fastMbps*simlibp2p.OneMbps {
				fast++
			}
		}
		degrees = fmt.Sprintf("push degree %d (SMSG_SG_R), %d at an uplink of at least %d Mbps (SMSG_SG_R_FAST, "+
			"SMSG_SG_FAST_MBPS): %d nodes at %d, %d at %d", sc.r, sc.rFast, sc.fastMbps, fast, sc.rFast, len(uplinks)-fast, sc.r)
	}
	source := "a source pushes at its node's degree (no SEGMENT_SG_SOURCE_R above 0)"
	if sample.SourceR > 0 {
		source = fmt.Sprintf("a source pushes at %d (SEGMENT_SG_SOURCE_R)", sample.SourceR)
	}
	var names []string
	for _, kd := range sg.w.kinds {
		if kd.sg {
			names = append(names, kd.spec.name)
		}
	}
	rule := sg.aggRuleWords()
	if rule == "" {
		rule = "no aggregate rule (the kind isn't the aggregates)"
	}
	return fmt.Sprintf("seacast-go configured as SEACAST on the %s beside the whole arm: %s; %s; no relations (the "+
		"binding's lone type: every link joined and a relation both ways, seacast.Config.LoneType), so a relay pushes each "+
		"chunk to as many of its links as its degree and offers it to the others, a node's heartbeat gossips to no link, and "+
		"a source's pool is every link; %s; every other setting the payload cell's seacast-go arm's (NodeConfig): ask "+
		"window %v, promise %v, park TTL %v, IHAVE limit %d a heartbeat (SEGMENT_IWANT_DISCIPLINE_MS, "+
		"SEGMENT_IHAVE_PARK_PROMISE_MS, SEGMENT_IHAVE_PARK_TTL_MS, SEGMENT_MAX_IHAVE_MESSAGES)",
		strings.Join(names, ", "), degrees, source, rule, sample.Window, sample.Promise, sample.ParkTTL, sample.MaxIHaveMessages)
}
