// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

// How well a cell's routers choose whom a retry asks (SEGMENT_ASK_ORDER). At a choice among several announcers, the
// report compares the peer that the router takes with the others, by two things that the router isn't told: whether a
// peer leaves requests unanswered (SMSG_SILENT_PCT, SMSG_FAILING), and how long its answer takes when the links carry
// nothing else, a round trip and the message at the slower of the peer's uplink and the node's downlink. A random
// choice is the reference: its expected values, over the same announcers.

import (
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
)

// smallChoices is the slot's record of the choices; nil without SEGMENT_ASK_ORDER.
type smallChoices struct {
	w        *smallWorkload
	index    map[peer.ID]int
	silent   *smallSilent
	up, down []int // bits per second, by node
	oneWay   func(i, j int) time.Duration
	bytes    []int // a message's size, by kind
	kinds    []smallChoice
	// The requests and the retries that each node got.
	asked, retried []atomic.Int64
}

// smallChoice sums the choices of one kind over all nodes since the last report. Times are in microseconds, and share is
// in millionths.
type smallChoice struct {
	n, among                      atomic.Int64 // choices, and the announcers there were
	bad, share                    atomic.Int64 // choices of a peer that leaves requests unanswered, and the share of such peers
	took, mean, best, retries, of atomic.Int64 // the time of the chosen, of a random and of the best peer; retries; requests
}

func newSmallChoices(t cell.TB, v *cell.MeshVariant, w *smallWorkload, silent *smallSilent, p cell.DiffusionParams) *smallChoices {
	t.Helper()
	if !v.Plus.Ordered() || scenario.Getenv("SMSG_PARTS") == "" { // identities follow from the seed only in partitions
		return nil
	}
	c := &smallChoices{w: w, index: make(map[peer.ID]int, p.N), silent: silent, oneWay: cell.CellGeoFor(t, p.N, p.Latency).OneWay,
		bytes: make([]int, len(w.kinds)), kinds: make([]smallChoice, len(w.kinds)), asked: make([]atomic.Int64, p.N), retried: make([]atomic.Int64, p.N)}
	for i := range p.N {
		c.index[network.HostInfo(p.Seed, i).ID] = i
	}
	links, _ := cell.MeshLinks(t, p.N, p.Rate)
	for _, l := range links {
		for range l.Count {
			c.up, c.down = append(c.up, l.LinkSettings.Uplink.BitsPerSecond), append(c.down, l.LinkSettings.Downlink.BitsPerSecond)
		}
	}
	for x, k := range w.kinds {
		for _, frame := range w.msgs[k.first] {
			c.bytes[x] += len(frame)
		}
	}
	v.Plus.Trace = c.trace
	return c
}

// trace is node i's report of its requests. Its functions run on the router's event loop.
func (c *smallChoices) trace(i int) pubsub.RequestTrace {
	return pubsub.RequestTrace{
		Asked: func(p peer.ID, topic string, retry bool) {
			j, known := c.index[p]
			if !known {
				return // the report's sum shows it
			}
			k := &c.kinds[c.w.topicKind[topic]]
			c.asked[j].Add(1)
			k.of.Add(1)
			if retry {
				c.retried[j].Add(1)
				k.retries.Add(1)
			}
		},
		Chosen: func(topic string, among []peer.ID, p peer.ID) {
			x := c.w.topicKind[topic]
			k := &c.kinds[x]
			var sum, best, took time.Duration
			bad := 0
			for n, q := range among {
				j := c.index[q]
				after := c.alone(i, j, c.bytes[x])
				sum += after
				if n == 0 || after < best {
					best = after
				}
				if q == p {
					took = after
				}
				if c.silent != nil && c.silent.is[j] {
					bad++
					if q == p {
						k.bad.Add(1)
					}
				}
			}
			k.n.Add(1)
			k.among.Add(int64(len(among)))
			k.share.Add(int64(1e6 * float64(bad) / float64(len(among))))
			k.took.Add(took.Microseconds())
			k.mean.Add((sum / time.Duration(len(among))).Microseconds())
			k.best.Add(best.Microseconds())
		},
	}
}

// alone is how long node j's answer of so many bytes takes to node i when their links carry nothing else.
func (c *smallChoices) alone(i, j, bytes int) time.Duration {
	return 2*c.oneWay(i, j) + time.Duration(float64(8*bytes)/float64(min(c.up[j], c.down[i]))*float64(time.Second))
}

// lines report the choices of the slot by kind, and the retries of the cell so far by the class of the nodes that got
// them.
func (c *smallChoices) lines() (lines []string) {
	if c == nil {
		return nil
	}
	parts := make([]string, len(c.kinds))
	for x := range c.kinds {
		k := &c.kinds[x]
		n, among, bad, share := k.n.Swap(0), k.among.Swap(0), k.bad.Swap(0), k.share.Swap(0)
		took, mean, best, retries, of := k.took.Swap(0), k.mean.Swap(0), k.best.Swap(0), k.retries.Swap(0), k.of.Swap(0)
		per := float64(max(n, 1))
		parts[x] = fmt.Sprintf("%s %d requests, %d retries, %d choices among %.1f, to a peer that leaves requests unanswered %d (at random %.1f), "+
			"alone ms chosen %.1f random %.1f best %.1f", c.w.kinds[x].spec.name, of, retries, n, float64(among)/per, bad, float64(share)/1e6,
			float64(took)/1e3/per, float64(mean)/1e3/per, float64(best)/1e3/per)
	}
	lines = append(lines, "choices of retries in the slot: "+strings.Join(parts, "; "))
	parts = parts[:0]
	for _, name := range c.w.classes {
		var got []int64
		var requests int64
		for i, class := range c.w.class {
			if class == name {
				got = append(got, c.retried[i].Load())
				requests += c.asked[i].Load()
			}
		}
		slices.Sort(got)
		var sum int64
		for _, x := range got {
			sum += x
		}
		parts = append(parts, fmt.Sprintf("%s %d of %d requests, a node p50 %d max %d", name, sum, requests, got[len(got)/2], got[len(got)-1]))
	}
	return append(lines, "retries received (cell so far): "+strings.Join(parts, "; "))
}
