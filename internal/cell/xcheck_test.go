// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell_test

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"slices"
	"strconv"
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/network"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
)

// xcNetworkDigests pins the resolved-network record (network.ResolvedNetwork, as the dump writes
// it) for a catalogue's comparison: all-home and dcb20 at seeds 7 to 16, dc20 at seed 7,
// 500 nodes, degree 70, geo latency, 50 / 100 Mbps home links. A catalogue that writes the same
// record from the same inputs reproduces these sha256 digests of the JSON line; an empty entry is
// printed by the test, to be pinned.
var xcNetworkDigests = map[string]string{
	"all-home s7":  "2957398135f8eedfd159395c1ba3fcf8c1f9317199b3a763aa1709faeae3ba28",
	"all-home s8":  "178388283a926519aa149a36ee758f49e6d8e07816a70564a852b76cf729a687",
	"all-home s9":  "2c4c2892451da56ffb10e11f0cbfb78c49f2d7a017bbdc827d4288468f2b193f",
	"all-home s10": "43ecb9f484fa558e2e23d44ef291a3c1f55e867314d19d1f89cd29ba53853e7e",
	"all-home s11": "3642da0a3b76fb1158dbf34d82dff6d1efe548ae5b1556d150360c4b88880b8d",
	"all-home s12": "c4458bd9cbc9af69fba6bb43bc2cf28e10d2b0d0224e32d13d56c515622b95a7",
	"all-home s13": "c284087df86e0ca65ee2393ff659e683cf4c17794095a0e29cadfb51f6051224",
	"all-home s14": "85b8c3dc7ae305ad24b6359704cc528ec8ee5d5a01cfb2f760a044fed8a4df4b",
	"all-home s15": "89ef44f37cd8a06e9993936e92a21ecf0ef4b64e4345c83c529360fdaf9dc637",
	"all-home s16": "5cb9fd18d11d79fca27a2534d502306c268abfc082fd86b0d65b304070dec61a",
	"dcb20 s7":     "25f116a66f9e8a1fa52d3cfeb3bbef8d31413647ce8beebccf3d8c636ef567d1",
	"dcb20 s8":     "99c0cb80bde26227a79b8ec5ba27b864e7b74c64141b7c8bfb7999289ec39d03",
	"dcb20 s9":     "f3bbb3dbf0197c8697e23476bcb9dc5c53f13627717897625844d08c39e83f55",
	"dcb20 s10":    "e305f1353586efece4fa2fbd7a58080839867e113fb593701b0579b36e48875d",
	"dcb20 s11":    "00c439340c399ef261c6d7d0509eb1733010355d3f8c5b9e69ffebae573c7820",
	"dcb20 s12":    "bd5fd0d3d8cc089dff078c76c361ae6261bab533e6dcf2aab2b975714f5ab2e4",
	"dcb20 s13":    "3cb37f4b3bee3959d11c3a698fba38bbe9e304d65bd649556e9420da3e711c58",
	"dcb20 s14":    "4a1c4fffe0390aeb0dff216b9d5beb1acec3acd83f30b6b35805b86dcff740fd",
	"dcb20 s15":    "27664d793fab6b7e6a29481e1591f9643ee0329f0c3ed438c7019f5820a788ce",
	"dcb20 s16":    "6efb80b04e76319335b2a88d3d221dc097aa0abaa90f92049396bf9d586f17a6",
	"dc20 s7":      "ceb8fca426c4c54e388cd665489d31aacaf28b33adc4253b9aaddcd9596b7cb2",
}

// TestXcNetworkRecordDigests checks the record's determinism and shape, and its digests.
func TestXcNetworkRecordDigests(t *testing.T) {
	t.Setenv("SEGMENT_LATENCY_MODEL", "geo")
	t.Setenv("SEGMENT_DEGREE", "70")
	t.Setenv("SEGMENT_UP_MBPS", "50")
	t.Setenv("SEGMENT_DOWN_MBPS", "100")
	nets := []struct{ name, dcPct, builder string }{{"all-home", "", ""}, {"dcb20", "20", "1000"}, {"dc20", "20", ""}}
	missing := 0
	for _, nw := range nets {
		seeds := []int{7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
		if nw.name == "dc20" {
			seeds = []int{7}
		}
		for _, seed := range seeds {
			t.Setenv("SEGMENT_DATACENTER_PCT", nw.dcPct)
			t.Setenv("SEGMENT_BUILDER_UP_MBPS", nw.builder)
			t.Setenv("SEGMENT_SEED", strconv.Itoa(seed))
			p := cell.DiffusionParams{N: 500, Rate: 50 * simlibp2p.OneMbps, Latency: network.DefaultLatency, Seed: uint64(seed)} // lint:ignore uintcast -- a seed.
			enc := func() []byte {
				var buf bytes.Buffer
				rec := cell.ResolvedNetworkRecord(t, p, cell.MeshGraph(t, p.N))
				if err := network.WriteNetwork(&buf, rec); err != nil {
					t.Fatal(err)
				}
				if len(rec.Edges) != p.N*70/2 {
					t.Fatalf("%s seed %d: %d edges, want %d", nw.name, seed, len(rec.Edges), p.N*70/2)
				}
				if !slices.Equal(rec.Up, network.NodeUplinks(cell.MeshLinksLogged(t, p.N, p.Rate))) {
					t.Fatalf("%s seed %d: the record's uplinks differ from meshLinks'", nw.name, seed)
				}
				return buf.Bytes()
			}
			a, b := enc(), enc()
			if !bytes.Equal(a, b) {
				t.Fatalf("%s seed %d: two builds of the record differ", nw.name, seed)
			}
			key := fmt.Sprintf("%s s%d", nw.name, seed)
			sum := fmt.Sprintf("%x", sha256.Sum256(a))
			if want, ok := xcNetworkDigests[key]; ok && want != "" {
				if want != sum {
					t.Errorf("%s: digest %s, pinned %s", key, sum[:16], want[:16])
				}
			} else {
				missing++
				t.Logf("pin: %q: %q,", key, sum)
			}
		}
	}
	if missing > 0 {
		t.Logf("%d digests not pinned yet", missing)
	}
}
