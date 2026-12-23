package seacastgo

import (
	"bytes"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/cskiraly/seacast-go"
)

func field(n int, b byte) []byte { return bytes.Repeat([]byte{b}, n) }

func TestShareSameContent(t *testing.T) {
	s := newShareTable()
	a, b := field(100, 1), field(100, 1)
	x, y := s.adopt(a), s.adopt(b)
	if &x[0] != &a[0] || &y[0] != &a[0] {
		t.Fatal("equal fields don't share the first one's array")
	}
	if cap(y) != len(y) {
		t.Fatalf("a shared copy has capacity %d over its length %d: an append would write into it", cap(y), len(y))
	}
	if z := s.adopt(field(100, 2)); &z[0] == &a[0] {
		t.Fatal("different fields share an array")
	}
	if z := s.adopt(field(101, 1)); len(z) != 101 || &z[0] == &a[0] {
		t.Fatal("a longer field shares a shorter one's array")
	}
	if s.hits.Load() != 1 || s.hitBytes.Load() != 100 || s.made.Load() != 3 {
		t.Fatalf("hits %d (%d B), made %d; want 1 (100 B), 3", s.hits.Load(), s.hitBytes.Load(), s.made.Load())
	}
	runtime.KeepAlive(x)
}

// A buffer with room after the field must not lend that room to the copy.
func TestShareClipsCapacity(t *testing.T) {
	s := newShareTable()
	if c := s.adopt(append(make([]byte, 0, 200), field(100, 3)...)); cap(c) != 100 {
		t.Fatalf("the first copy's capacity is %d, not 100", cap(c))
	}
}

func TestShareShortAndOff(t *testing.T) {
	s := newShareTable()
	a, b := field(shareMin-1, 1), field(shareMin-1, 1)
	s.adopt(a)
	if y := s.adopt(b); &y[0] != &b[0] || s.made.Load() != 0 {
		t.Fatal("a short field was shared")
	}
	if s.adopt(nil) != nil {
		t.Fatal("a nil field is no longer nil")
	}
	c, d := seacast.Chunk{Data: field(100, 1)}, seacast.Chunk{Data: field(100, 1)}
	ShareChunk(c)
	if y := ShareChunk(d); &y.Data[0] != &d.Data[0] {
		t.Fatal("ShareChunk shares with the setting off")
	}
}

// verify must see a write into a shared copy: the cell's check rests on it.
func TestShareVerifySeesAWrite(t *testing.T) {
	s := newShareTable()
	x, y := s.adopt(field(100, 1)), s.adopt(field(64, 2))
	if live, n, changed := s.verify(); live != 2 || n != 164 || changed != 0 {
		t.Fatalf("verify gives %d live, %d B, %d changed; want 2, 164, 0", live, n, changed)
	}
	x[50]++
	if _, _, changed := s.verify(); changed != 1 {
		t.Fatalf("verify finds %d changed copies after one write, want 1", changed)
	}
	runtime.KeepAlive(x)
	runtime.KeepAlive(y)
}

// The table must not keep a copy alive, nor its entry once the copy is freed.
func TestShareLetsGo(t *testing.T) {
	s := newShareTable()
	keep := s.adopt(field(100, 0))
	for i := 1; i <= 50; i++ {
		s.adopt(field(100, byte(i)))
	}
	entries := func() (n int) {
		for i := range s.shards {
			s.shards[i].mu.Lock()
			for _, l := range s.shards[i].m {
				n += len(l)
			}
			s.shards[i].mu.Unlock()
		}
		return n
	}
	for end := time.Now().Add(10 * time.Second); entries() != 1 && time.Now().Before(end); time.Sleep(time.Millisecond) {
		runtime.GC()
	}
	if n := entries(); n != 1 {
		t.Fatalf("%d entries left with one copy held", n)
	}
	if y := s.adopt(field(100, 0)); &y[0] != &keep[0] {
		t.Fatal("the held copy is no longer shared")
	}
}

// Nodes of several partitions share at once; under -race this also checks the locking.
func TestShareConcurrent(t *testing.T) {
	s := newShareTable()
	const workers, contents = 8, 40
	got := make([][][]byte, workers)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			for i := range contents {
				got[w] = append(got[w], s.adopt(field(500, byte(i))))
			}
		})
	}
	wg.Wait()
	for w := range workers {
		for i := range contents {
			if &got[w][i][0] != &got[0][i][0] || got[w][i][0] != byte(i) {
				t.Fatalf("worker %d's field %d is not the shared copy", w, i)
			}
		}
	}
	if s.made.Load() != contents || s.hits.Load() != (workers-1)*contents {
		t.Fatalf("made %d, hits %d; want %d, %d", s.made.Load(), s.hits.Load(), contents, (workers-1)*contents)
	}
}

// Each field goes back in its own place, and what names the chunk stays.
func TestShareChunkFields(t *testing.T) {
	shared.Store(newShareTable())
	defer shared.Store(nil)
	mk := func() seacast.Chunk {
		return seacast.Chunk{Group: seacast.NewGroupID(seacast.TypePayload, [32]byte{7}, 0), Index: 5,
			Context: field(40, 1), Header: field(51, 2), Proof: field(224, 3), Data: field(900, 4)}
	}
	first, second := ShareChunk(mk()), ShareChunk(mk())
	if !reflect.DeepEqual(second, mk()) {
		t.Fatalf("the shared chunk is %+v", second)
	}
	for i, f := range [][2][]byte{{first.Context, second.Context}, {first.Header, second.Header}, {first.Proof, second.Proof}, {first.Data, second.Data}} {
		if &f[0][0] != &f[1][0] {
			t.Errorf("field %d is not shared", i)
		}
	}
}
