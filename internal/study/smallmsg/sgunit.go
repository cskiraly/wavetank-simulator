// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

import (
	"context"
	"encoding/binary"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/wire"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/libp2p/go-libp2p/core/peer"
)

// Whole messages on seacast-go: the research's "whole-message SEACAST" arm sent every kind as one uncoded chunk (its
// 2 MiB unit), with SEACAST's forwarding, pull, window and pacing. In SMSG_SEG_SHAPES a shape of 1+0 for the payload,
// the block, the aggregates or the columns sends each of the kind's messages as one chunk of the simulation's own
// encoding (smallSGUnitPieces) on the binding's attached path, since the payload's chunk holds at most 32 KiB of data
// (wire.MaxSegmentSize) and a cell 2,048 B. A whole column keeps the columns' type, families and custody, and carries
// its 21 cells of 2,048 B and a 48 B proof placeholder for each. Every node's binding then reads frames as long as the
// cell's longest such chunk (waggle.Config.MaxFrameLen, seacast-go's frame bound per binding). The ptc and the votes
// at 1+0 keep the payload's chunk, which holds them.
//
// SMSG_EXPIRE=<kind>:<ms>,... drops each named kind's messages of a slot at ms from the slot's start, as the old fork's
// ExpireMessages did for its kinds: at that time every node calls seacast.Node.Expire on each of the slot's groups of
// the kind. The group's pull state goes, with its chunks, offers and asks still in the node's writer, and the node keeps
// a tombstone, so it takes, forwards, offers, asks and answers nothing of the group after. The fork also dropped what
// its router had queued for a peer; here the frames the driver has already handed to Waggle (up to SMSG_SG_SENDQ
// messages a peer and topic) and those being written still go out. Every kind it names must be one of SMSG_SG_KINDS's.

// smallSGUnitKinds is the kinds whose messages go as one chunk of the simulation's own encoding at a shape of 1+0.
var smallSGUnitKinds = []string{"payload", "block", "aggregates", "columns"}

// smallSGUnitShape is the whole message's shape: one chunk, no parity.
var smallSGUnitShape = cell.GroupShape{K: 1}

// smallSGColumnCells is a column's cells, each of wire.BytesPerCell bytes with a proof of wire.KZGProofLen.
const smallSGColumnCells = 21

// smallSGUnitFixed is the encoding's fixed part: the index and the lengths of the context, header and proof.
const smallSGUnitFixed = 4 + 3*4

// smallSGUnitPieces is chunk c in the whole message's encoding: its index and the lengths of its context, header and
// proof (uint32 each, little-endian), then the context, header, proof and data. The group travels as the frame's
// objectID, so it is left out.
func smallSGUnitPieces(c seacast.Chunk) []byte {
	b := make([]byte, 0, smallSGUnitFixed+len(c.Context)+len(c.Header)+len(c.Proof)+len(c.Data))
	b = binary.LittleEndian.AppendUint32(b, c.Index)
	for _, f := range [][]byte{c.Context, c.Header, c.Proof} {
		b = binary.LittleEndian.AppendUint32(b, uint32(len(f))) // lint:ignore uintcast -- a field below 4 GiB.
	}
	return append(append(append(append(b, c.Context...), c.Header...), c.Proof...), c.Data...)
}

// smallSGUnitChunk reads pieces in the whole message's encoding as a chunk of group g; pieces too short for the
// lengths they give are a violation.
func smallSGUnitChunk(g seacast.GroupID, pieces []byte) (seacast.Chunk, error) {
	if len(pieces) < smallSGUnitFixed {
		return seacast.Chunk{}, fmt.Errorf("%w: a whole message's chunk of %d B", wire.ErrViolation, len(pieces))
	}
	c := seacast.Chunk{Group: g, Index: binary.LittleEndian.Uint32(pieces)}
	rest := pieces[smallSGUnitFixed:]
	var fields [3][]byte
	for f := range fields {
		n := uint64(binary.LittleEndian.Uint32(pieces[4+4*f:]))
		if n > uint64(len(rest)) {
			return seacast.Chunk{}, fmt.Errorf("%w: a whole message's chunk shorter than its fields", wire.ErrViolation)
		}
		fields[f], rest = smallSGUnitClone(rest[:n]), rest[n:]
	}
	c.Context, c.Header, c.Proof, c.Data = fields[0], fields[1], fields[2], smallSGUnitClone(rest)
	return c, nil
}

// smallSGUnitClone is a copy of b, nil when b is empty, as an empty field of a chunk written is.
func smallSGUnitClone(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	return slices.Clone(b)
}

// smallSGUnitID is chunk c's id in the node's seen cache when its type sends whole messages: its group and index. A
// whole message's group has one chunk, the same at every node.
func smallSGUnitID(c seacast.Chunk) string {
	return string(c.Group) + string(binary.LittleEndian.AppendUint32(nil, c.Index))
}

// smallSGUnitTypes is the types of the kinds of SMSG_SG_KINDS that SMSG_SEG_SHAPES sends whole (smallSGUnitKinds at
// smallSGUnitShape); nil for none.
func smallSGUnitTypes(cfg smallConfig) map[seacast.TypeID]bool {
	var m map[seacast.TypeID]bool
	for _, name := range smallSGUnitKinds {
		if cfg.sgKinds[name] && cfg.segShapes[name] == smallSGUnitShape {
			if m == nil {
				m = map[seacast.TypeID]bool{}
			}
			m[smallSGTypes[name]] = true
		}
	}
	return m
}

// smallSGWholeColumn is chunk ch of column col of type ty as one chunk: the 21 cells filled from ch's data (cut or
// zero-padded to them), and a proof of 48 B of zeros for each cell.
func smallSGWholeColumn(ch seacast.Chunk, ty seacast.TypeID, col uint16) seacast.Chunk {
	data := make([]byte, smallSGColumnCells*wire.BytesPerCell)
	copy(data, ch.Data)
	return seacast.Chunk{Group: seacast.NewGroupID(ty, ch.Group.Key(), col), Index: ch.Index, Data: data,
		Proof: make([]byte, smallSGColumnCells*wire.KZGProofLen)}
}

// smallSGExpireFromEnv reads SMSG_EXPIRE=<kind>:<ms>,... through getenv, for the kinds of SMSG_SG_KINDS (kinds): each
// kind one of them, named once, at a whole number of ms above 0. nil when unset.
func smallSGExpireFromEnv(getenv func(string) string, kinds map[string]bool) (map[string]time.Duration, error) {
	v := getenv("SMSG_EXPIRE")
	if v == "" {
		return nil, nil
	}
	out := map[string]time.Duration{}
	for _, item := range strings.Split(v, ",") {
		name, ms, ok := strings.Cut(item, ":")
		n, err := strconv.Atoi(ms)
		switch {
		case !ok || err != nil || n < 1:
			return nil, fmt.Errorf("bad SMSG_EXPIRE item %q (want <kind>:<ms>, ms a whole number >= 1)", item)
		case !kinds[name]:
			return nil, fmt.Errorf("SMSG_EXPIRE: %s is not a kind of SMSG_SG_KINDS (%s); Wavetank drops only seacast-go's kinds",
				name, strings.Join(slices.Sorted(maps.Keys(kinds)), ","))
		case out[name] != 0:
			return nil, fmt.Errorf("SMSG_EXPIRE names %s twice", name)
		}
		out[name] = time.Duration(n) * time.Millisecond
	}
	return out, nil
}

// smallSGExpiry is SMSG_EXPIRE's drop on seacast-go: each kind's time from its slot's start, and the expiries made, a
// group at a node each.
type smallSGExpiry struct {
	at      map[string]time.Duration
	expired atomic.Int64
}

// kindName is kind c's name in SMSG_SG_KINDS and SMSG_EXPIRE: the votes for kind 0, else SMSG_BG's name.
func (sg *smallSG) kindName(c int) string {
	if c == 0 {
		return "votes"
	}
	return sg.w.kinds[c].spec.name
}

// expire starts slot s's drops for the partition's nodes: for each kind of SMSG_EXPIRE, at slotStart and the kind's
// time, every node of the partition expires the slot's groups of the kind (seacast.Node.Expire). wg waits for the
// timers; one still waiting when ctx ends does nothing.
func (sg *smallSG) expire(ctx context.Context, t cell.TB, nw *network.Network, wg *sync.WaitGroup, s int, slotStart time.Time) {
	if sg.expiry == nil {
		return
	}
	pp := sg.parts[smallSGPartOf(nw)]
	for _, name := range slices.Sorted(maps.Keys(sg.expiry.at)) {
		var groups []seacast.GroupID
		for k := s * sg.w.perSlot; k < (s+1)*sg.w.perSlot; k++ {
			if sg.chunks[k] != nil && sg.kindName(sg.w.kind[k]) == name {
				groups = append(groups, sg.chunks[k][0].Group)
			}
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			timer := time.NewTimer(time.Until(slotStart.Add(sg.expiry.at[name])))
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
			}
			for i, b := range sg.bindings {
				if b == nil || !nw.Owns(i) {
					continue
				}
				err := b.Driver().Do(pp.ctx, func(n *seacast.Node[peer.ID], now time.Time) {
					for _, g := range groups {
						n.Expire(now, g)
					}
				})
				if err != nil {
					if ctx.Err() == nil {
						t.Errorf("SMSG_EXPIRE: node %d's drop of slot %d's %s: %v", i, s+1, name, err)
					}
					continue
				}
				sg.expiry.expired.Add(int64(len(groups)))
			}
		}()
	}
}

// expireLine says when SMSG_EXPIRE drops each kind and how many expiries the nodes made since setup; "" without it.
func (sg *smallSG) expireLine(s int) string {
	if sg.expiry == nil {
		return ""
	}
	var at []string
	for _, name := range slices.Sorted(maps.Keys(sg.expiry.at)) {
		at = append(at, fmt.Sprintf("%s at %d ms", name, sg.expiry.at[name].Milliseconds()))
	}
	return fmt.Sprintf("seacast-go's drop (SMSG_EXPIRE), slot %d: %s from each slot's start, every node's seacast.Node.Expire "+
		"on the slot's groups of the kind; %d expiries (a group at a node each) since setup", s+1, strings.Join(at, ", "),
		sg.expiry.expired.Load())
}
