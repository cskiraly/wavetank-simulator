// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/wire"
	"github.com/cskiraly/wavetank-simulator/internal/cell"
)

// TestSmallSGUnit is a whole message's chunk on each type that sends whole messages, the payload's 1 MiB beside the
// block's, the aggregates' and a whole column's sizes:
//   - Write gives no attachment, and pieces that Read gives back as the chunk, under the group it was read for, with
//     no bound on the data;
//   - an attachment and pieces cut short are violations;
//   - ChunkID is the same on each call, and differs between types and between groups.
func TestSmallSGUnit(t *testing.T) {
	ids := map[string]bool{}
	for _, c := range []struct {
		ty   seacast.TypeID
		data int
	}{{seacast.TypePayload, 1 << 20}, {smallSGTypeBlock, 274432}, {smallSGTypeAggregate, 266240},
		{seacast.TypeColumn, smallSGColumnCells * wire.BytesPerCell}} {
		t.Run(fmt.Sprintf("type %d", c.ty), func(t *testing.T) {
			a := smallSGPayloadLike{t: c.ty, unit: true}
			g := seacast.NewGroupID(c.ty, [32]byte{0xb1, 7}, 5)
			ch := seacast.Chunk{Group: g, Context: bytes.Repeat([]byte{1}, wire.PayloadContextLen),
				Header: bytes.Repeat([]byte{2}, wire.DescriptorLen), Proof: bytes.Repeat([]byte{3}, 48), Data: bytes.Repeat([]byte{4}, c.data)}
			att, pieces, ok := a.Write("", ch)
			if !ok || len(att) != 0 || len(pieces) != smallSGUnitFixed+wire.PayloadContextLen+wire.DescriptorLen+48+c.data {
				t.Fatalf("Write: ok %v, attachment %d B, pieces %d B", ok, len(att), len(pieces))
			}
			got, admit, err := a.Read("", g, nil, pieces)
			if err != nil || !admit || !reflect.DeepEqual(got, ch) {
				t.Errorf("Read: admit %v, %v; want the chunk written", admit, err)
			}
			for name, f := range map[string]func() error{
				"an attachment":    func() error { _, _, err := a.Read("", g, []byte{1}, pieces); return err },
				"pieces cut short": func() error { _, _, err := a.Read("", g, nil, pieces[:smallSGUnitFixed+10]); return err },
				"no fields":        func() error { _, _, err := a.Read("", g, nil, pieces[:3]); return err },
			} {
				if err := f(); !errors.Is(err, wire.ErrViolation) {
					t.Errorf("Read with %s: %v, want a violation", name, err)
				}
			}
			id, err := a.ChunkID(ch)
			again, _ := a.ChunkID(ch)
			other := ch
			other.Group = seacast.NewGroupID(c.ty, [32]byte{0xb1, 8}, 5)
			oid, _ := a.ChunkID(other)
			if err != nil || id != again || id == oid || ids[id] {
				t.Errorf("ChunkID %x (%v), again %x, another group's %x; want one id a chunk, apart from other types'", id, err, again, oid)
			}
			ids[id] = true
		})
	}
}

// TestSmallSGUnitAggregate: the aggregates' type with its rule sends a whole message with the claim, and reads it back
// with its rule's records, as it does the payload's chunk.
func TestSmallSGUnitAggregate(t *testing.T) {
	var stats smallSGAggStats
	g := seacast.NewGroupID(smallSGTypeAggregate, [32]byte{0xa9, 1}, 0)
	a := newSmallSGAggregate(newSmallSGAggRule(func(k int) int { return k }, &stats), map[seacast.GroupID]int{g: 0},
		func(int) *[]uint64 { return nil })
	a.unit = true
	ch := seacast.Chunk{Group: g, Context: make([]byte, wire.PayloadContextLen), Header: make([]byte, wire.DescriptorLen),
		Data: bytes.Repeat([]byte{9}, 266240)}
	att, pieces, ok := a.Write("p", ch)
	if !ok || len(att) != smallSGClaimLen || !bytes.Equal(pieces, smallSGUnitPieces(ch)) {
		t.Fatalf("Write: ok %v, attachment %d B, pieces %d B; want the claim and the whole message", ok, len(att), len(pieces))
	}
	got, admit, err := a.Read("p", g, att, pieces)
	if err != nil || !admit || !reflect.DeepEqual(got, ch) {
		t.Errorf("Read: admit %v, %v; want the chunk written", admit, err)
	}
}

// TestSmallSGWholeColumn: a whole column is one chunk of column col's group, with the 21 cells filled from the frame's
// data and zero-padded, and 48 B of proof a cell.
func TestSmallSGWholeColumn(t *testing.T) {
	frame := seacast.Chunk{Group: seacast.NewGroupID(seacast.TypePayload, [32]byte{0xc0, 1}, 0), Data: bytes.Repeat([]byte{7}, 43000)}
	c := smallSGWholeColumn(frame, seacast.TypeColumn, 77)
	want := append(bytes.Repeat([]byte{7}, 43000), make([]byte, 8)...)
	if c.Group != seacast.NewGroupID(seacast.TypeColumn, [32]byte{0xc0, 1}, 77) || c.Index != 0 || !bytes.Equal(c.Data, want) ||
		!bytes.Equal(c.Proof, make([]byte, 21*48)) {
		t.Errorf("whole column: group %x, index %d, %d B data, %d B proof; want column 77's, 0, 43,008 B, 1,008 B", c.Group,
			c.Index, len(c.Data), len(c.Proof))
	}
}

// TestSmallSGUnitTypes: the payload, the block, the aggregates and the columns send whole messages at 1+0 when
// SMSG_SG_KINDS names them; the ptc and the votes at 1+0, and any kind at another shape, keep their chunks.
func TestSmallSGUnitTypes(t *testing.T) {
	cfg := smallConfig{sgKinds: map[string]bool{"payload": true, "block": true, "columns": true, "ptc": true, "votes": true},
		segShapes: map[string]cell.GroupShape{"payload": {K: 1}, "block": {K: 17, Parity: 17}, "columns": {K: 1}, "ptc": {K: 1},
			"aggregates": {K: 1}}}
	got := smallSGUnitTypes(cfg)
	want := map[seacast.TypeID]bool{seacast.TypePayload: true, seacast.TypeColumn: true}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("unit types %v, want %v", got, want)
	}
	if got := smallSGUnitTypes(smallConfig{sgKinds: cfg.sgKinds}); got != nil {
		t.Errorf("unit types without shapes %v, want none", got)
	}
}

// TestSmallSGExpireFromEnv reads SMSG_EXPIRE's kinds and times, and refuses a kind not on seacast-go, a kind named
// twice and a bad time.
func TestSmallSGExpireFromEnv(t *testing.T) {
	kinds := map[string]bool{"votes": true, "aggregates": true, "ptc": true}
	env := func(v string) func(string) string {
		return func(k string) string {
			if k == "SMSG_EXPIRE" {
				return v
			}
			return ""
		}
	}
	got, err := smallSGExpireFromEnv(env("votes:12000,aggregates:12000,ptc:11000"), kinds)
	want := map[string]time.Duration{"votes": 12 * time.Second, "aggregates": 12 * time.Second, "ptc": 11 * time.Second}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("SMSG_EXPIRE: %v, %v; want %v", got, err, want)
	}
	if got, err := smallSGExpireFromEnv(env(""), kinds); got != nil || err != nil {
		t.Errorf("unset: %v, %v; want nothing", got, err)
	}
	for v, words := range map[string]string{
		"block:12000":          "not a kind of SMSG_SG_KINDS",
		"votes:12000,votes:10": "twice",
		"votes:0":              "bad SMSG_EXPIRE",
		"votes":                "bad SMSG_EXPIRE",
		"votes:1.5":            "bad SMSG_EXPIRE",
	} {
		if _, err := smallSGExpireFromEnv(env(v), kinds); err == nil || !strings.Contains(err.Error(), words) {
			t.Errorf("SMSG_EXPIRE=%s: %v, want an error with %q", v, err, words)
		}
	}
}
