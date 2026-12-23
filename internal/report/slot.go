// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package report

// The small-messages slot report's lines: a slot's votes, its background kinds, the staggered kinds' aggregators
// and the votes they carry, the bytes by tier and by kind, the own sends, the rejections and the verification
// queue. The harness gathers each line's values (the pairs and their quantiles, the per-node medians); these
// formatters print them.

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

// MsOrCensored is a duration in whole milliseconds, or "censored" for a negative one (a quantile whose rank falls
// among the undelivered).
func MsOrCensored(d time.Duration) string {
	if d < 0 {
		return "censored"
	}
	return fmt.Sprintf("%.0fms", float64(d)/float64(time.Millisecond))
}

// SlotPairs is a reading of (message, receiver) pairs (smallPairs): the pairs, those delivered by the cutoff,
// those undelivered at the slot's end, the messages delivered to every receiver by the cutoff and the messages
// read; the delays' quantiles from release (smallQuantiles, -1 where the rank falls among the undelivered); and
// the cutoff after the slot's start.
type SlotPairs struct {
	N, By, Undelivered, AllBy, Msgs int
	P50, P90, P99, Max              time.Duration
	Cutoff                          time.Duration
}

// TierCount is a tier's name and a count of it.
type TierCount struct {
	Name string
	N    int
}

// OwnSends are a set of publishers' sends of their own messages: the messages, the frames pushed at the release
// and sent later, the messages with none pushed, those whose push equals the publisher's mesh at it, and the
// fewest and most pushed (Min is -1 for no message).
type OwnSends struct{ Msgs, Push, Later, None, Whole, Min, Max int }

// SlotHeader is a slot's first line: the slot (from 0) of the slots, the votes and their wire bytes, the
// publishers, by tier or (untiered) those in the datacenter, the longest release to hand-off, and the mesh at the
// slot's start.
type SlotHeader struct {
	Slot, Slots, Msgs, Wire, Publishers int
	Tiered                              bool
	DC                                  int
	ByTier                              []TierCount
	MaxLag                              time.Duration
	Mesh                                string
	MeshSum                             int
}

func SlotHeaderLine(h SlotHeader) string {
	from := fmt.Sprintf("%d messages from datacenter nodes", h.DC)
	if h.Tiered {
		parts := []string{}
		for _, c := range h.ByTier {
			if c.N > 0 {
				parts = append(parts, fmt.Sprintf("%s %d", c.Name, c.N))
			}
		}
		from = "messages by publisher tier: " + strings.Join(parts, ", ")
	}
	return fmt.Sprintf("=== slot %d/%d: %d messages, %d B wire mean, from %d publishers (%s); release to hand-off at most %v; mesh at the slot's start %s (sum %d)",
		h.Slot+1, h.Slots, h.Msgs, h.Wire/h.Msgs, h.Publishers, from, h.MaxLag, h.Mesh, h.MeshSum)
}

func SlotCarryLine(undelivered int) string {
	return fmt.Sprintf("CARRY-OVER: the previous slot ended with %d aggregator pairs undelivered; any of its traffic still moving is in this slot's bytes", undelivered)
}

func SlotCarriedLine(carried int) string {
	return fmt.Sprintf("CARRY-OVER: %d first deliveries in this slot were of earlier slots' messages", carried)
}

// The names of the sets of receivers that a slot's pairs lines read.
func AggregatorsLabel(n int) string { return fmt.Sprintf("aggregators (%d)", n) }
func AllNodesLabel(n int) string    { return fmt.Sprintf("all nodes (%d)", n) }
func SubnetLabel(subnet, members int) string {
	return fmt.Sprintf("subnet %d (%d members)", subnet, members)
}
func TierLabel(name string, size int) string { return fmt.Sprintf("tier %s (%d)", name, size) }

// SlotPairsLine is the votes' pairs over the receivers who names.
func SlotPairsLine(who string, p SlotPairs) string {
	return fmt.Sprintf("%s: %d pairs; from release p50 %s p90 %s p99 %s max %s; by the cutoff (%v after the slot's start) %d/%d (%.4f); undelivered at the slot's end %d; messages at every one by the cutoff %d/%d",
		who, p.N, MsOrCensored(p.P50), MsOrCensored(p.P90), MsOrCensored(p.P99), MsOrCensored(p.Max), p.Cutoff, p.By, p.N, float64(p.By)/float64(max(p.N, 1)), p.Undelivered, p.AllBy, p.Msgs)
}

// SlotCutoff is the aggregators' votes by one collection cutoff of a staggered kind.
type SlotCutoff struct {
	At        time.Duration
	By, Pairs int
}

func SlotCutoffsLine(aggs int, kind string, cuts []SlotCutoff) string {
	parts := make([]string, 0, len(cuts))
	for _, c := range cuts {
		parts = append(parts, fmt.Sprintf("%v %d/%d (%.4f)", c.At, c.By, c.Pairs, float64(c.By)/float64(max(c.Pairs, 1))))
	}
	return fmt.Sprintf("aggregators (%d) by the collection cutoffs of kind %s: %s", aggs, kind, strings.Join(parts, ", "))
}

// SlotOwnSendsLine is the votes' publishers' sends, inside the message's subnet and outside it.
func SlotOwnSendsLine(inside, outside OwnSends) string {
	parts := []string{}
	for _, in := range []bool{true, false} {
		o := map[bool]OwnSends{true: inside, false: outside}[in]
		name := map[bool]string{true: "publisher in the subnet (mesh)", false: "publisher outside it (fanout)"}[in]
		parts = append(parts, fmt.Sprintf("%s %d messages, frames pushed at the release %d (%.2f a message, min %d, max %d), messages with none %d, frames sent later %d",
			name, o.Msgs, o.Push, float64(o.Push)/float64(max(o.Msgs, 1)), max(o.Min, 0), o.Max, o.None, o.Later))
	}
	return fmt.Sprintf("own sends: %s", strings.Join(parts, "; "))
}

// SlotBytes is a tier's bytes line: per node p50/p99 of the data and control received, the downlink's intake and
// what the node wrote; the votes and their wire bytes; the median vote data received; and the medians of the data
// frames received, the duplicates and the IDONTWANTs sent.
type SlotBytes struct {
	Class                            string
	Nodes                            int
	DataRx, CtrlRx, Link, Written    MedP99
	Msgs, Wire                       int
	VoteRxP50                        int64
	FramesP50, DupsP50, IDontWantP50 int64
}

func SlotBytesLine(b SlotBytes) string {
	meanWire := float64(b.Wire) / float64(b.Msgs)
	return fmt.Sprintf("bytes [%s %d] per node p50/p99: received data %d/%d, control %d/%d, link %d/%d; written %d/%d; data received over %d x %.0f B (duplicates included) p50 %.2f; frames received p50 %d; duplicates p50 %d, IDONTWANT sent p50 %d",
		b.Class, b.Nodes, b.DataRx.P50, b.DataRx.P99, b.CtrlRx.P50, b.CtrlRx.P99, b.Link.P50, b.Link.P99, b.Written.P50, b.Written.P99,
		b.Msgs, meanWire, float64(b.VoteRxP50)/(float64(b.Msgs)*meanWire), b.FramesP50, b.DupsP50, b.IDontWantP50)
}

// SlotWritten is a tier's written line: per node p50/p99 of its data and control totals, then each kind's p99.
type SlotWritten struct {
	Class                                                     string
	Data, Ctrl                                                MedP99
	Push, Answers, IHave, IWant, IDontWant, GraftPrune, Other int64
}

func SlotWrittenLine(w SlotWritten) string {
	return fmt.Sprintf("written [%s] per node p50/p99 of its own totals: data (push + answers; each frame's whole publish field, topic and tags included, where received data is the payload alone) %d/%d, control (IHAVE + IWANT + IDONTWANT/HAVE + GRAFT/PRUNE + other) %d/%d; each kind's p99 on its own (they neither sum nor give the totals' tails, as the upload line's medians do not sum to its total): push %d, answers %d, IHAVE %d, IWANT %d, IDONTWANT/HAVE %d, GRAFT/PRUNE %d, other %d; push/answer split derived",
		w.Class, w.Data.P50, w.Data.P99, w.Ctrl.P50, w.Ctrl.P99, w.Push, w.Answers, w.IHave, w.IWant, w.IDontWant, w.GraftPrune, w.Other)
}

// SlotPerMessage is the slot's per-message line: the network's data frames received, answers written and
// IDONTWANTs sent over the votes, the RPCs dropped, and the mesh's one-forward count (none when the mesh sizes
// are over several topics).
type SlotPerMessage struct {
	Frames                 int
	Answers                int64
	IDontWant, Drops, Msgs int
	Multi                  bool
	MeshSum, N             int
}

func SlotPerMessageLine(m SlotPerMessage) string {
	oneForward := fmt.Sprintf("the mesh's one-forward count, sum of mesh sizes - (n - 1) = %d", m.MeshSum-(m.N-1))
	if m.Multi {
		oneForward = "no one-forward count: the mesh sizes are over every subnet's topic"
	}
	return fmt.Sprintf("data frames received per message %.2f, answers written per message %.2f (%s); IDONTWANT sent per message %.2f; RPCs dropped at the outbound queue or otherwise %d; push/answer split derived",
		float64(m.Frames)/float64(m.Msgs), float64(m.Answers)/float64(m.Msgs), oneForward, float64(m.IDontWant)/float64(m.Msgs), m.Drops)
}

// SlotRejectedLine is the rejections by reason, in the reasons' order.
func SlotRejectedLine(reasons map[string]int) string {
	keys := make([]string, 0, len(reasons))
	for k := range reasons {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s %d", k, reasons[k]))
	}
	return fmt.Sprintf("rejected messages: %s", strings.Join(parts, ", "))
}

// SlotCPU is the verification queue's line: the time a message costs and the workers; then, when any validation
// ran, the validations, the busy share of the slot (p50 and max over the nodes) and the wait for a worker.
type SlotCPU struct {
	Verify                    time.Duration
	Workers                   int
	Validations               bool
	Calls                     int
	Slot                      time.Duration
	BusyP50, BusyMax          float64
	WaitP50, WaitP99, WaitMax time.Duration
}

func SlotCPULine(c SlotCPU) string {
	if !c.Validations {
		return fmt.Sprintf("cpu: %v a message on %d workers; no validations", c.Verify, c.Workers)
	}
	return fmt.Sprintf("cpu: %v a message on %d workers, own messages free; %d validations; busy share of the %v slot p50 %.4f max %.4f; wait for a worker over all validations p50 %v p99 %v, longest %v (pubsub's own queue and throttle are before this wait, their refusals among the rejected)",
		c.Verify, c.Workers, c.Calls, c.Slot, c.BusyP50, c.BusyMax, c.WaitP50, c.WaitP99, c.WaitMax)
}

// KindPairs is a background kind's pairs over its topics' members, the tail of its lines.
func KindPairs(p SlotPairs) string {
	return fmt.Sprintf("%d pairs; from release p50 %s p90 %s p99 %s max %s; by the cutoff (%v after the slot's start) %d/%d (%.4f); undelivered at the slot's end %d; messages at every member by the cutoff %d/%d",
		p.N, MsOrCensored(p.P50), MsOrCensored(p.P90), MsOrCensored(p.P99), MsOrCensored(p.Max), p.Cutoff, p.By, p.N, float64(p.By)/float64(max(p.N, 1)), p.Undelivered, p.AllBy, p.Msgs)
}

// KindHeader is a kind's first line: its messages and publishers, by tier, those whose publisher is a member of
// its topic, and its pairs over every member.
type KindHeader struct {
	Kind             string
	Msgs, Publishers int
	ByTier           []TierCount
	OwnIn            int
	All              SlotPairs
}

func KindHeaderLine(h KindHeader) string {
	parts := []string{}
	for _, c := range h.ByTier {
		if c.N > 0 {
			parts = append(parts, fmt.Sprintf("%s %d", c.Name, c.N))
		}
	}
	return fmt.Sprintf("kind %s, all members: %d messages from %d publishers (by tier: %s), whose publisher is a member of its topic %d; %s",
		h.Kind, h.Msgs, h.Publishers, strings.Join(parts, ", "), h.OwnIn, KindPairs(h.All))
}

func KindTierLine(kind, tier string, p SlotPairs) string {
	return fmt.Sprintf("kind %s, tier %s: %s", kind, tier, KindPairs(p))
}

func KindVotesLine(kind, cover string) string {
	return fmt.Sprintf("kind %s, votes, all members: %s", kind, cover)
}

func KindVotesTierLine(kind, tier, cover string) string {
	return fmt.Sprintf("kind %s, votes, tier %s: %s", kind, tier, cover)
}

// VoteCoverLine is the votes that a staggered kind's sent aggregates carry, over (node, vote) pairs.
func VoteCoverLine(votes int, p SlotPairs) string {
	return fmt.Sprintf("%d votes in the sent aggregates, %d (node, vote) pairs; held from the vote's first release p50 %s p90 %s p99 %s max %s; by the cutoff %d/%d (%.4f); not held at the slot's end %d",
		votes, p.N, MsOrCensored(p.P50), MsOrCensored(p.P90), MsOrCensored(p.P99), MsOrCensored(p.Max), p.By, p.N, float64(p.By)/float64(max(p.N, 1)), p.Undelivered)
}

// Stagger is a staggered kind's aggregators line: by position, the aggregates sent and skipped and the votes the
// sent ones carry; the aggregates of the slot; and the subset rule's ignores, when it applies.
type Stagger struct {
	Kind                  string
	Positions, Aggregates int
	Sent, Skipped, Votes  []int
	Applied               bool
	Ignores               int64
}

func StaggerLine(s Stagger) string {
	parts, all := []string{}, 0
	for p := range s.Positions {
		all += s.Sent[p]
		mean := 0.0
		if s.Sent[p] > 0 {
			mean = float64(s.Votes[p]) / float64(s.Sent[p])
		}
		parts = append(parts, fmt.Sprintf("position %d sent %d skipped %d (%.1f votes a sent one)", p, s.Sent[p], s.Skipped[p], mean))
	}
	ign := "not applied"
	if s.Applied {
		ign = fmt.Sprintf("%d ignores over the nodes", s.Ignores)
	}
	return fmt.Sprintf("kind %s, aggregators: %d sent of %d (%d committees x %d positions); %s; the subset rule: %s",
		s.Kind, all, s.Aggregates, s.Aggregates/s.Positions, s.Positions, strings.Join(parts, "; "), ign)
}

// KindOwnSendsLine is a kind's publishers' sends, inside the message's topic and outside it; a side with no
// message is left out.
func KindOwnSendsLine(kind string, inside, outside OwnSends) string {
	parts := []string{}
	for _, in := range []bool{true, false} {
		o := map[bool]OwnSends{true: inside, false: outside}[in]
		if o.Msgs == 0 {
			continue
		}
		where := "publisher outside its topic (fanout)"
		if in {
			where = fmt.Sprintf("publisher in its topic (mesh), of the pushed equal to its mesh at the push %d/%d,", o.Whole, o.Msgs-o.None)
		}
		parts = append(parts, fmt.Sprintf("%s %d messages, frames pushed at the release %d (%.2f a message, min %d, max %d), messages with none %d, frames sent later %d",
			where, o.Msgs, o.Push, float64(o.Push)/float64(o.Msgs), max(o.Min, 0), o.Max, o.None, o.Later))
	}
	return fmt.Sprintf("kind %s, own sends: %s", kind, strings.Join(parts, "; "))
}

// KindEngineOwnSendsLine is the own sends of a kind on sukunrt's woof package (SMSG_WOOF_ENGINE), in place of
// KindOwnSendsLine: msgs messages, the chunk messages their publishers sent of them (sent), and the fewest (lo, -1
// for none) and most a message. The package's hook doesn't tell a push from an answer, so the line has no push at the
// release.
func KindEngineOwnSendsLine(kind string, msgs, sent, lo, hi int) string {
	return fmt.Sprintf("kind %s, own sends: on sukunrt's woof package (SMSG_WOOF_ENGINE), whose hook doesn't tell a push from an answer: "+
		"%d messages, chunk messages their publishers sent of them %d (%.2f a message, min %d, max %d)",
		kind, msgs, sent, float64(sent)/float64(max(msgs, 1)), max(lo, 0), hi)
}

func KindBytesHeaderLine(differ int) string {
	return fmt.Sprintf("bytes by kind (received: every rpc.Publish's data, duplicates included; queued: handed to the writers, cancelled frames included): nodes whose kinds' received data differs from their data received %d", differ)
}

// KindBytes is one kind's part of a tier's bytes-by-kind line: per node p50/p99 received and queued, the nodes
// with deliveries of it, the median of received over what those deliveries took (per mille), and the nodes below.
// Unbounded marks a kind on sukunrt's woof package (SMSG_WOOF_ENGINE), whose bytes are the package's chunk messages:
// its part gives received and queued only, since the bound reads the fork's frames.
type KindBytes struct {
	Kind             string
	Received, Queued MedP99
	WithDeliveries   int
	RatioP50         int64
	Below            int
	Unbounded        bool
}

func KindBytesLine(tier string, kinds []KindBytes) string {
	parts := []string{}
	for _, k := range kinds {
		if k.Unbounded {
			parts = append(parts, fmt.Sprintf("%s received %d/%d (sukunrt's woof package's chunk messages, no bound against the fork's frames), queued %d/%d",
				k.Kind, k.Received.P50, k.Received.P99, k.Queued.P50, k.Queued.P99))
			continue
		}
		parts = append(parts, fmt.Sprintf("%s received %d/%d (nodes with deliveries %d, received over them p50 %.2f, nodes below them %d), queued %d/%d",
			k.Kind, k.Received.P50, k.Received.P99, k.WithDeliveries, float64(k.RatioP50)/1000, k.Below, k.Queued.P50, k.Queued.P99))
	}
	return fmt.Sprintf("bytes by kind [%s] per node p50/p99: %s", tier, strings.Join(parts, "; "))
}
