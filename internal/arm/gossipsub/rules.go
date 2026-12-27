// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package gossipsub

// The rules of the Gossipsub-Plus and Gossipsub-PushPull specifications, on top of plus.go's pieces. Each is an option
// of the pubsub fork, off unless its knob is set:
//
//	SEGMENT_REQUEST_RULES=<rule>[,<rule>...]  window: a request's window follows the measured answer times (the 0.8
//	                                  quantile, 200 ms to 3 s), and the parking deadline is twice it; parked: a parked
//	                                  peer's announcements are kept and used last; checks: a peer's connection, score and
//	                                  limits are checked before a retry; replace: with a bound per id, a new announcer
//	                                  takes the place of one that failed; all: the four (pubsub.WithRequestRules);
//	                                  topics, beside window or all: the window is measured for each topic apart, over
//	                                  all peers, and starts at SEGMENT_IWANT_DISCIPLINE_MS; needs the offer table
//	SEGMENT_OFFER_PER_ID=none         every announcer of an id is kept, in place of the first 16
//	                                  (pubsub.WithoutOfferIDBound); needs the offer table
//	SEGMENT_ASK_ORDER=<order>         whom a retry asks among the announcers not yet tried (pubsub.WithRequestOrder);
//	                                  last: any, but one that let its last request fail only if there is no other;
//	                                  random: any; soonest: the one whose answer the node expects first, as it measured
//	                                  its peers' delays and speeds; needs the rules
//	SEGMENT_GOSSIP_PACE_PEERS=spread  a heartbeat's gossip to different peers leaves spread over the heartbeat, all of
//	                                  one peer's topics together (pubsub.WithPacedGossipPeers); needs the pace
//	SEGMENT_GOSSIP_OWN_AFTER_PUSH=1   a node announces a message of its own only once its pushes are written
//	                                  (pubsub.WithOwnGossipAfterPush)
//	SEGMENT_GOSSIP_OWN_WAIT=<h>:<p>   and at the latest after h heartbeats, or once p peers have shown that they have it
//	                                  (pubsub.WithOwnGossipWait)
//	SEGMENT_IHAVE_COUNT=ihave         a node counts only the RPCs that carry an IHAVE towards a peer's limit
//	                                  (pubsub.WithIHaveOnlyLimit)
//
// With any of them or plus.go's pieces, SEGMENT_MAX_IHAVE_MESSAGES and SEGMENT_MAX_IDONTWANT_MESSAGES set the router's
// limits a peer and heartbeat; without them the router keeps gossipsub's 10 and 1,000, whatever these two say, since
// beside stock gossipsub they are seacast-go's.
//
// Gossipsub-PushPull's kinds of message are the study's to choose (PushPull).

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
)

// PushPull is Gossipsub-PushPull on some topics: a router pushes a message to R mesh peers, less those that already
// have it, and announces it to the rest at once; the publisher pushes to its whole mesh.
type PushPull struct {
	Kinds string // for the setup line
	Match func(topic string) bool
	R     int
	// Limit is the receivers' limit of announcements a peer and heartbeat: at that many, a router pushes a message
	// instead of announcing it. 0: it announces whatever the limit.
	Limit int
	// AnyControl counts every RPC with a control message towards Limit, and not only those with an IHAVE.
	AnyControl bool
	// Choice is what node i does with its peers' wishes for pushes, nil for a node that asks nobody. Nil: no node does.
	Choice func(i int) *pubsub.PushChoice
	Wishes string // for the setup line, with Choice
	// Extension makes the nodes say in gossipsub v1.3's Extensions control message that they take announcements
	// (pubsub.WithPushPullExtension), and announce only to peers that said it.
	Extension bool
	// Counted counts the pushes to the other peers towards R (pubsub.WithPushesCounted), with Extension.
	Counted bool
	// Says names the nodes that say it, whether or not they push and pull themselves: a node without Gossipsub-PushPull
	// that says it takes the announcements, and one with it that doesn't gets the pushes. Nil: each node with
	// Gossipsub-PushPull. With Extension.
	Says func(i int) bool
	Said string // for the setup line, with Says
}

// says reports whether node i says the extension; pulls: it has Gossipsub-PushPull.
func (pp *PushPull) says(i int, pulls bool) bool {
	if pp == nil || !pp.Extension {
		return false
	}
	if pp.Says == nil {
		return pulls
	}
	return pp.Says(i)
}

// rules are a cell's settings of this file's knobs.
type rules struct {
	request   *pubsub.RequestRules // SEGMENT_REQUEST_RULES
	names     string
	allOffers bool // SEGMENT_OFFER_PER_ID=none
	ordered   bool // SEGMENT_ASK_ORDER, with its order
	order     pubsub.RequestOrder
	byPeer    bool // SEGMENT_GOSSIP_PACE_PEERS=spread
	ownWait   bool // SEGMENT_GOSSIP_OWN_AFTER_PUSH, with its longest wait in heartbeats and the peers that end it
	longest   int
	showing   int
	ihaveOnly bool // SEGMENT_IHAVE_COUNT=ihave
	maxIHave  int  // SEGMENT_MAX_IHAVE_MESSAGES, 0 unset
	maxIDW    int  // SEGMENT_MAX_IDONTWANT_MESSAGES, 0 unset
	releases  ownReleases
}

// The measured window's settings: go-libp2p-pubsub pull request #731's.
const windowQuantile, windowFloor, windowCeiling = 0.8, 200 * time.Millisecond, 3 * time.Second

// rulesFromEnv reads the knobs into p, whose own pieces are read; it reports whether one is set.
func (p *Plus) rulesFromEnv(t TB) (set bool) {
	t.Helper()
	// needs fails the cell when knob is set without what it builds on.
	needs := func(knob string, on bool, other string) string {
		v := scenario.Getenv(knob)
		if v != "" && !on {
			t.Fatalf("%s needs %s", knob, other)
		}
		set = set || v != ""
		return v
	}
	if v := needs("SEGMENT_REQUEST_RULES", p.Table, "SEGMENT_OFFER_TABLE"); v != "" {
		p.rules.names, p.rules.request = v, requestRules(t, v)
	}
	switch v := needs("SEGMENT_OFFER_PER_ID", p.Table, "SEGMENT_OFFER_TABLE"); v {
	case "":
	case "none":
		p.rules.allOffers = true
	default:
		t.Fatalf("bad SEGMENT_OFFER_PER_ID %q (want none)", v)
	}
	switch v := needs("SEGMENT_ASK_ORDER", p.rules.request != nil, "SEGMENT_REQUEST_RULES"); v {
	case "":
	case "last":
		p.rules.ordered, p.rules.order = true, pubsub.RequestFailedLast
	case "random":
		p.rules.ordered, p.rules.order = true, pubsub.RequestAtRandom
	case "soonest":
		p.rules.ordered, p.rules.order = true, pubsub.RequestSoonest
	default:
		t.Fatalf("bad SEGMENT_ASK_ORDER %q (want last, random or soonest)", v)
	}
	switch v := needs("SEGMENT_GOSSIP_PACE_PEERS", p.Pace > 0, "SEGMENT_GOSSIP_PACE"); v {
	case "":
	case "spread":
		p.rules.byPeer = true
	default:
		t.Fatalf("bad SEGMENT_GOSSIP_PACE_PEERS %q (want spread)", v)
	}
	p.rules.ownWait = needs("SEGMENT_GOSSIP_OWN_AFTER_PUSH", true, "") != ""
	if v := needs("SEGMENT_GOSSIP_OWN_WAIT", p.rules.ownWait, "SEGMENT_GOSSIP_OWN_AFTER_PUSH"); v != "" {
		h, n, some := strings.Cut(v, ":")
		longest, errH := strconv.Atoi(h)
		showing, errN := 0, error(nil)
		if some {
			showing, errN = strconv.Atoi(n)
		}
		if errH != nil || errN != nil || longest < 1 || showing < 0 {
			t.Fatalf("bad SEGMENT_GOSSIP_OWN_WAIT %q (want <heartbeats>[:<peers>])", v)
		}
		p.rules.longest, p.rules.showing = longest, showing
	}
	switch v := needs("SEGMENT_IHAVE_COUNT", true, ""); v {
	case "":
	case "ihave":
		p.rules.ihaveOnly = true
	default:
		t.Fatalf("bad SEGMENT_IHAVE_COUNT %q (want ihave)", v)
	}
	return set
}

func requestRules(t TB, names string) *pubsub.RequestRules {
	t.Helper()
	r := &pubsub.RequestRules{}
	for _, name := range strings.Split(names, ",") {
		if !slices.Contains([]string{"window", "topics", "parked", "checks", "replace", "all"}, name) {
			t.Fatalf("bad SEGMENT_REQUEST_RULES %q (want all, or some of window, topics, parked, checks and replace)", names)
		}
		r.ByTopic = r.ByTopic || name == "topics"
		all := name == "all"
		if all || name == "window" {
			r.Quantile, r.Floor, r.Ceiling = windowQuantile, windowFloor, windowCeiling
		}
		r.ParkedOffers = r.ParkedOffers || all || name == "parked"
		r.RetryChecks = r.RetryChecks || all || name == "checks"
		r.ReplaceFailed = r.ReplaceFailed || all || name == "replace"
	}
	if r.ByTopic && r.Quantile == 0 {
		t.Fatalf("bad SEGMENT_REQUEST_RULES %q (topics needs window or all)", names)
	}
	return r
}

// limitsFromEnv reads the router's two limits a peer and heartbeat.
func (p *Plus) limitsFromEnv(t TB) {
	t.Helper()
	for knob, at := range map[string]*int{"SEGMENT_MAX_IHAVE_MESSAGES": &p.rules.maxIHave, "SEGMENT_MAX_IDONTWANT_MESSAGES": &p.rules.maxIDW} {
		if v := scenario.Getenv(knob); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n < 1 {
				t.Fatalf("bad %s %q", knob, v)
			}
			*at = n
		}
	}
}

// limitOpts sets the two limits on the parameters that every node has already. They come before the options that change
// one parameter, since they replace them all.
func (r *rules) limitOpts() []pubsub.Option {
	if r.maxIHave == 0 && r.maxIDW == 0 {
		return nil
	}
	pp := MeshParams()
	pp.MaxIHaveMessages = cmp.Or(r.maxIHave, pp.MaxIHaveMessages)
	pp.MaxIDontWantMessages = cmp.Or(r.maxIDW, pp.MaxIDontWantMessages)
	return []pubsub.Option{network.WithParams(pp)}
}

// requestOpts are the rules on requests, after the offer table's options. trace reports the node's requests.
func (r *rules) requestOpts(trace pubsub.RequestTrace) (opts []pubsub.Option) {
	if r.request != nil {
		opts = append(opts, pubsub.WithRequestRules(*r.request))
	}
	if r.allOffers {
		opts = append(opts, pubsub.WithoutOfferIDBound())
	}
	if r.ordered {
		opts = append(opts, pubsub.WithRequestOrder(r.order, trace))
	}
	return opts
}

// gossipOpts are node i's rules on announcements, after the pace's option. limits: with what it counts towards a peer's
// limit, too.
func (r *rules) gossipOpts(i int, limits bool) (opts []pubsub.Option) {
	if r.byPeer {
		opts = append(opts, pubsub.WithPacedGossipPeers())
	}
	if r.ownWait {
		opts = append(opts, pubsub.WithOwnGossipAfterPush())
		if r.longest > 0 {
			opts = append(opts, pubsub.WithOwnGossipWait(r.longest, r.showing))
		}
		opts = append(opts, pubsub.WithOwnGossipTrace(func(o pubsub.OwnGossipRelease) { r.releases.add(i, o) }))
	}
	if r.ihaveOnly && limits {
		opts = append(opts, pubsub.WithIHaveOnlyLimit())
	}
	return opts
}

// opts are node i's options of Gossipsub-PushPull, after every other rule's; none when the cell doesn't run it.
func (pp *PushPull) opts(i int) (opts []pubsub.Option) {
	if pp == nil {
		return nil
	}
	opts = append(opts, pubsub.WithPushPull(pp.Match, pp.R))
	if pp.Limit > 0 {
		opts = append(opts, pubsub.WithAnnounceLimit(pp.Limit))
		if pp.AnyControl {
			opts = append(opts, pubsub.WithAnnounceLimitAnyControl())
		}
	}
	if pp.Choice != nil {
		if c := pp.Choice(i); c != nil {
			opts = append(opts, pubsub.WithPushChoice(*c))
		}
	}
	if pp.Extension {
		if pp.says(i, true) {
			opts = append(opts, pubsub.WithPushPullExtension())
		} else {
			opts = append(opts, pubsub.WithPushPullByExtension())
		}
		if pp.Counted {
			opts = append(opts, pubsub.WithPushesCounted())
		}
	}
	return opts
}

// setup says what the rules do, for the cell's setup line.
func (r *rules) setup() (parts []string) {
	if q := r.request; q != nil {
		window := "fixed"
		if q.Quantile > 0 {
			window = fmt.Sprintf("the %g quantile of the answer times, %v to %v", q.Quantile, q.Floor, q.Ceiling)
			if q.ByTopic {
				window += ", for each topic apart"
			}
		}
		parts = append(parts, fmt.Sprintf("request rules %s: window %s; a parked peer's announcements kept %t, checks before a "+
			"retry %t, a failed announcer replaced %t (SEGMENT_REQUEST_RULES)", r.names, window, q.ParkedOffers, q.RetryChecks, q.ReplaceFailed))
	}
	if r.ordered {
		parts = append(parts, "retries ask any announcer"+map[pubsub.RequestOrder]string{
			pubsub.RequestFailedLast: ", one whose last request failed only if there is no other (SEGMENT_ASK_ORDER=last)",
			pubsub.RequestAtRandom:   " (SEGMENT_ASK_ORDER=random)",
			pubsub.RequestSoonest:    ", the one whose answer the node expects soonest (SEGMENT_ASK_ORDER=soonest)",
		}[r.order])
	}
	if r.byPeer {
		parts = append(parts, "the pace is by peer, a peer's topics together (SEGMENT_GOSSIP_PACE_PEERS=spread)")
	}
	if r.ownWait {
		wait := "however long that takes"
		if r.longest > 0 {
			wait = fmt.Sprintf("at most %d heartbeats, or until %d peers have shown it (0: no such end)", r.longest, r.showing)
		}
		parts = append(parts, "a node announces its own message once its pushes are written, "+wait+" (SEGMENT_GOSSIP_OWN_AFTER_PUSH, _OWN_WAIT)")
	}
	if r.ihaveOnly {
		parts = append(parts, "only RPCs with an IHAVE count towards the limit of announcements (SEGMENT_IHAVE_COUNT=ihave)")
	}
	if r.maxIHave > 0 || r.maxIDW > 0 {
		pp := MeshParams()
		parts = append(parts, fmt.Sprintf("a peer's limits a heartbeat: %d IHAVE and %d IDONTWANT messages (SEGMENT_MAX_IHAVE_MESSAGES, "+
			"SEGMENT_MAX_IDONTWANT_MESSAGES)", cmp.Or(r.maxIHave, pp.MaxIHaveMessages), cmp.Or(r.maxIDW, pp.MaxIDontWantMessages)))
	}
	return parts
}

// SetupLine says what the cell's Gossipsub-PushPull does.
func (pp *PushPull) SetupLine() string {
	limit := "announced whatever the receiver's limit"
	if pp.Limit > 0 {
		limit = fmt.Sprintf("pushed instead of announced to a peer that got %d %s in the last heartbeat interval", pp.Limit,
			map[bool]string{false: "announcements", true: "RPCs with a control message (SMSG_PP_LIMIT_COUNTS=control)"}[pp.AnyControl])
	}
	towards := ""
	if pp.Extension {
		towards = "; towards the peers that said in gossipsub's Extensions control message that they take announcements, and pushes to the others " +
			map[bool]string{false: "on top (SMSG_PP_EXTENSION=1)", true: "as a part of those (SMSG_PP_EXTENSION=count)"}[pp.Counted] + pp.Said
	}
	return fmt.Sprintf("gossipsub-pushpull on %s: a message is pushed to %d mesh peers less those that have it, and announced to the rest at once; "+
		"the publisher pushes to its whole mesh; %s%s%s", pp.Kinds, pp.R, limit, pp.Wishes, towards)
}

// knownAs says, by the order, which choices pubsub.RequestOrderStat.Known counts.
var knownAs = map[pubsub.RequestOrder]string{
	pubsub.RequestFailedLast: "to a peer that had not failed as another had",
	pubsub.RequestAtRandom:   "by what the node knew",
	pubsub.RequestSoonest:    "to a peer that the node had measured",
}

// lines are the rules' counters over the cell so far, by class: class is each node's, classes their order.
func (r *rules) lines(nodes []*pubsub.PubSub, class, classes []string) (lines []string) {
	if class == nil {
		classes = []string{"all"} // a cell without classes reads its nodes together
	}
	for _, name := range classes {
		var s pubsub.RequestRulesStat
		var retries, choices, known int64
		on, ordered := false, false
		for i, ps := range nodes {
			if ps == nil || (class != nil && class[i] != name) {
				continue
			}
			if o, ok := ps.RequestOrderStats(); ok {
				ordered = true
				retries, choices, known = retries+o.Retries, choices+o.Choices, known+o.Known
			}
			if x, ok := ps.RequestRulesStats(); ok {
				on = true
				addRequestStats(&s, &x)
			}
		}
		if !on {
			continue
		}
		lines = append(lines, requestRulesLine(name, &s), answerTimesLine(name, &s))
		if ordered {
			lines = append(lines, fmt.Sprintf("request order [%s] (cell so far): retries sent %d, with a choice %d, %s %d", name, retries, choices, knownAs[r.order], known))
		}
	}
	lines = append(lines, r.releases.lines(class)...)
	limits := IgnoredAtLimits(nodes)
	lines = append(lines, fmt.Sprintf("limits a peer and heartbeat (cell so far): RPCs with an IHAVE ignored %d, with an IDONTWANT ignored %d, "+
		"IDONTWANT ids past the limit of an RPC %d", limits.IHaveRPCs, limits.IDontWantRPCs, limits.IDontWantIDs))
	if r.ownWait {
		var held, late, shown int64
		for _, ps := range nodes {
			if ps != nil {
				s, _ := ps.OwnGossipStats()
				held, late, shown = held+s.Held, late+s.Late, shown+s.Shown
			}
		}
		lines = append(lines, fmt.Sprintf("own gossip after push (cell so far): left out %d (message, heartbeat) pairs, announced while still pushing %d messages at the longest wait and %d that peers had shown", held, late, shown))
	}
	return lines
}

// IgnoredAtLimits sums what the nodes have ignored at gossipsub's limits a peer and heartbeat since they started, on
// stock gossipsub too. nodes are the cell's routers, nil for one not built.
func IgnoredAtLimits(nodes []*pubsub.PubSub) (sum pubsub.ControlLimitStat) {
	for _, ps := range nodes {
		if ps != nil {
			s, _ := ps.ControlLimitStats()
			sum.IHaveRPCs += s.IHaveRPCs
			sum.IDontWantRPCs += s.IDontWantRPCs
			sum.IDontWantIDs += s.IDontWantIDs
		}
	}
	return sum
}

// lines counts the messages pushed in place of an announcement over the cell so far.
func (pp *PushPull) lines(nodes []*pubsub.PubSub) []string {
	if pp == nil || pp.Limit == 0 {
		return nil
	}
	var n int64
	for _, ps := range nodes {
		if ps != nil {
			k, _ := ps.AnnounceLimitPushes()
			n += k
		}
	}
	return []string{fmt.Sprintf("push-pull (cell so far): pushes in place of an announcement, at the limit %d", n)}
}

func addRequestStats(s, x *pubsub.RequestRulesStat) {
	for b := range x.Windows {
		s.Windows[b] += x.Windows[b]
	}
	for c := range x.Answers {
		for b := range x.Answers[c] {
			s.Answers[c][b] += x.Answers[c][b]
		}
	}
	s.OwnEstimate += x.OwnEstimate
	s.Responses += x.Responses
	s.Late += x.Late
	s.ParkedOffers += x.ParkedOffers
	s.ParkedAsked += x.ParkedAsked
	s.StoppedGone += x.StoppedGone
	s.StoppedScore += x.StoppedScore
	s.StoppedLimit += x.StoppedLimit
	s.Waited += x.Waited
	s.Replaced += x.Replaced
	s.GoneOffers += x.GoneOffers
}

// histogram writes counts by the upper bounds of their bins, the last count above them all.
func histogram(b *strings.Builder, counts []int64, bounds []time.Duration) {
	for i, n := range counts {
		if i < len(bounds) {
			fmt.Fprintf(b, " <=%d:%d", bounds[i].Milliseconds(), n)
		} else {
			fmt.Fprintf(b, " above:%d", n)
		}
	}
}

func requestRulesLine(class string, s *pubsub.RequestRulesStat) string {
	var b strings.Builder
	histogram(&b, s.Windows[:], pubsub.RequestWindowBounds[:])
	return fmt.Sprintf("request rules [%s] (cell so far): requests by window, ms%s; by the peer's own estimate %d; answers measured %d, after "+
		"their window %d; offers from parked peers kept %d, requests to a parked peer %d; stopped before a retry: disconnected %d, score %d, limit %d; "+
		"ids that waited for the limit %d; offers replaced %d, dropped at a disconnect %d", class, b.String(), s.OwnEstimate, s.Responses, s.Late,
		s.ParkedOffers, s.ParkedAsked, s.StoppedGone, s.StoppedScore, s.StoppedLimit, s.Waited, s.Replaced, s.GoneOffers)
}

// answerTimesLine is how long a class's answers took, by the message's size.
func answerTimesLine(class string, s *pubsub.RequestRulesStat) string {
	parts := make([]string, len(s.Answers))
	for c, times := range s.Answers {
		var b strings.Builder
		if c < len(pubsub.AnswerSizeBounds) {
			fmt.Fprintf(&b, " up to %d B", pubsub.AnswerSizeBounds[c])
		} else {
			b.WriteString(" larger")
		}
		histogram(&b, times[:], pubsub.AnswerTimeBounds[:])
		parts[c] = b.String()
	}
	return fmt.Sprintf("answer times [%s] (cell so far), ms:%s", class, strings.Join(parts, ";"))
}

// ownTraceBytes is the size from which the first announcement of a node's own message is logged: a block and a
// payload, not a vote or a column.
const ownTraceBytes = 200_000

// ownReleases holds the first announcements of large own messages since the last report.
type ownReleases struct {
	mu  sync.Mutex
	all []ownRelease
}

type ownRelease struct {
	node int
	pubsub.OwnGossipRelease
}

func (l *ownReleases) add(node int, r pubsub.OwnGossipRelease) {
	if r.Size < ownTraceBytes {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.all = append(l.all, ownRelease{node, r})
}

// lines reports and forgets the releases, by topic and node.
func (l *ownReleases) lines(class []string) (lines []string) {
	l.mu.Lock()
	all := l.all
	l.all = nil
	l.mu.Unlock()
	slices.SortStableFunc(all, func(a, b ownRelease) int {
		return cmp.Or(cmp.Compare(a.Topic, b.Topic), cmp.Compare(a.node, b.node))
	})
	for _, r := range all {
		name := r.Topic
		if i := strings.Index(name, "/smsg_"); i >= 0 {
			name = strings.TrimSuffix(name[i+len("/smsg_"):], "/ssz_snappy")
		}
		who := fmt.Sprintf("node %d", r.node)
		if class != nil {
			who += " (" + class[r.node] + ")"
		}
		lines = append(lines, fmt.Sprintf("own message announced: %s, %d B, by %s: %d ms after it was published, %d heartbeats skipped, "+
			"%d pushes unwritten, shown by %d peers, by the first after %d ms", name, r.Size, who, r.After.Milliseconds(),
			r.Heartbeats, r.Unwritten, r.Shown, r.FirstShown.Milliseconds()))
	}
	return lines
}
