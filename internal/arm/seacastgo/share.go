package seacastgo

import (
	"bytes"
	"hash/maphash"
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"
	"weak"

	"github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
)

// Chunk sharing (SEGMENT_SHARE_CHUNKS=1), for cells whose nodes run seacast-go over Waggle. Every node that receives a
// chunk decodes it into buffers of its own, although all nodes of a cell run in one process and hold the same bytes.
// With sharing on, each received field is replaced by one copy per content, which the garbage collector frees when the
// last node lets go of it (the table points to it weakly). No byte on a wire changes, and no node's decision: only
// which array a chunk's fields point to. It does for seacast-go's chunks what SEGMENT_INTERN does for gossipsub's
// messages in the pubsub fork, whose table seacast-go's traffic over Waggle never meets.
//
// It relies on nobody writing into a received chunk. A shared copy's capacity is its length, so an append copies, and
// ShareCheck rehashes every live copy at each slot's end and fails the cell if one changed.

// shareMin is the shortest field shared. Go packs objects under 16 B together, and a cleanup of one may never run
// (runtime.AddCleanup).
const shareMin = 32

const shareShards = 256

type shareEntry struct {
	p weak.Pointer[byte]
	n int
}

type shareShard struct {
	mu sync.Mutex
	m  map[uint64][]shareEntry
}

// shareTable is shared copies by the hash of their content.
type shareTable struct {
	seed      maphash.Seed
	shards    [shareShards]shareShard
	hits      atomic.Int64
	hitBytes  atomic.Int64
	made      atomic.Int64
	madeBytes atomic.Int64
}

func newShareTable() *shareTable { return &shareTable{seed: maphash.MakeSeed()} }

// shared is the running cell's table, nil when sharing is off.
var shared atomic.Pointer[shareTable]

// ShareChunk is c, just decoded by a node, with the cell's shared copies of its fields, and c itself with sharing off.
// A field with no copy yet becomes the shared copy, so the caller hands over fields that nobody else writes.
func ShareChunk(c seacast.Chunk) seacast.Chunk {
	s := shared.Load()
	if s == nil {
		return c
	}
	c.Data, c.Proof, c.Context, c.Header = s.adopt(c.Data), s.adopt(c.Proof), s.adopt(c.Context), s.adopt(c.Header)
	return c
}

// shareKey names an entry for its copy's cleanup.
type shareKey struct {
	h uint64
	p weak.Pointer[byte]
}

// adopt returns the shared copy of b's content, or b itself when b is short.
func (s *shareTable) adopt(b []byte) []byte {
	if len(b) < shareMin {
		return b
	}
	h := maphash.Bytes(s.seed, b)
	sh := &s.shards[h%shareShards]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	for _, e := range sh.m[h] {
		if e.n != len(b) {
			continue
		}
		p := e.p.Value()
		if p == nil {
			continue // freed: its cleanup removes the entry
		}
		if c := unsafe.Slice(p, e.n); bytes.Equal(c, b) {
			s.hits.Add(1)
			s.hitBytes.Add(int64(len(b)))
			return c
		}
	}
	c := b[:len(b):len(b)]
	p := weak.Make(&c[0])
	if sh.m == nil {
		sh.m = map[uint64][]shareEntry{}
	}
	sh.m[h] = append(sh.m[h], shareEntry{p: p, n: len(c)})
	runtime.AddCleanup(&c[0], s.forget, shareKey{h: h, p: p})
	s.made.Add(1)
	s.madeBytes.Add(int64(len(c)))
	return c
}

// forget removes a freed copy's entry.
func (s *shareTable) forget(k shareKey) {
	sh := &s.shards[k.h%shareShards]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	l := sh.m[k.h]
	for i, e := range l {
		if e.p == k.p {
			l[i] = l[len(l)-1]
			l[len(l)-1] = shareEntry{}
			l = l[:len(l)-1]
			break
		}
	}
	if len(l) == 0 {
		delete(sh.m, k.h)
	} else {
		sh.m[k.h] = l
	}
}

// verify rehashes every live copy: live is how many there are, bytes their size, and changed how many no longer hold
// the content they were filed under, each written in place at every node that has it.
func (s *shareTable) verify() (live, bytes, changed int) {
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		for h, l := range sh.m {
			for _, e := range l {
				p := e.p.Value()
				if p == nil {
					continue
				}
				live, bytes = live+1, bytes+e.n
				if maphash.Bytes(s.seed, unsafe.Slice(p, e.n)) != h {
					changed++
				}
			}
		}
		sh.mu.Unlock()
	}
	return live, bytes, changed
}

// ShareAdopt is a node's waggle.Config.Adopt: ShareChunk, but for the types in read, whose reader shares them itself.
// It is nil with sharing off.
func ShareAdopt(read map[seacast.TypeID]waggle.Attached) func(seacast.Chunk) seacast.Chunk {
	if shared.Load() == nil {
		return nil
	}
	return func(c seacast.Chunk) seacast.Chunk {
		if _, ok := read[c.Group.Type()]; ok {
			return c
		}
		return ShareChunk(c)
	}
}

// ShareTB is what the sharing takes from the cell's test: TB with a log and a cleanup.
type ShareTB interface {
	TB
	Logf(format string, args ...any)
	Cleanup(f func())
}

// ShareKnob turns sharing on for the cell when v, SEGMENT_SHARE_CHUNKS, is 1, and off again at its end.
func ShareKnob(t ShareTB, v string) {
	t.Helper()
	switch v {
	case "":
		return
	case "1":
	default:
		t.Fatalf("bad SEGMENT_SHARE_CHUNKS %q (want 1 or unset)", v)
	}
	shared.Store(newShareTable())
	t.Cleanup(func() { shared.Store(nil) })
	t.Logf("sim-memory: received seacast-go chunks shared by every node (SEGMENT_SHARE_CHUNKS)")
}

// ShareCheck reports the table at a slot's end and fails the cell if a shared copy was written.
func ShareCheck(t ShareTB, slot int) {
	t.Helper()
	s := shared.Load()
	if s == nil {
		return
	}
	live, n, changed := s.verify()
	t.Logf("      sim-memory chunk sharing at slot %d's end: %d fields replaced by a shared copy (%d MiB), %d copies made (%d MiB); live %d (%d MiB), %d changed",
		slot, s.hits.Load(), s.hitBytes.Load()>>20, s.made.Load(), s.madeBytes.Load()>>20, live, n>>20, changed)
	if changed > 0 {
		t.Errorf("sim-memory: %d shared chunk fields were written in place after they were shared", changed)
	}
}
