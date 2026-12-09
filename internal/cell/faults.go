// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

import (
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/network"
	"github.com/cskiraly/wavetank-simulator/internal/report"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
)

// FailWithholdSet selects the F1 withholding nodes: SEGMENT_FAIL_WITHHOLD_PCT percent of
// the non-publisher population, hash-ranked and stateless (see failSelect).
func FailWithholdSet(t TB, n int) map[int]bool {
	return failSelect(t, n, "SEGMENT_FAIL_WITHHOLD_PCT", 0xF1F1F1F1F1F1F1F1)
}

// FailSpoofSet selects the IDONTWANT spoofers, SEGMENT_FAIL_IDW_SPOOF_PCT percent, on their
// own domain so the set is independent of the withholders' at equal percentages.
func FailSpoofSet(t TB, n int) map[int]bool {
	return failSelect(t, n, "SEGMENT_FAIL_IDW_SPOOF_PCT", 0xD07D07D07D07D07D)
}

// NarrowHolders reads SEGMENT_FAIL_PUBLISH_NARROW=w:h, the last-piece screen's placement: the
// publisher does not send the last w ids; h placed honest holders publish them instead. The
// holders are the first h honest non-publisher nodes of the slow block when the cell has one
// (honest holders on thin uplinks, where a hedged burst hurts), else of the whole population.
func NarrowHolders(t TB, n int) (w int, holders []int) {
	t.Helper()
	v := scenario.Getenv("SEGMENT_FAIL_PUBLISH_NARROW")
	if v == "" {
		return 0, nil
	}
	var h int
	if _, err := fmt.Sscanf(v, "%d:%d", &w, &h); err != nil || w <= 0 || h <= 0 {
		t.Fatalf("bad SEGMENT_FAIL_PUBLISH_NARROW %q (want w:h)", v)
	}
	attacker, spoof := FailWithholdSet(t, n), FailSpoofSet(t, n)
	dcCount, slowCount := MeshLinkCounts(t, n)
	lo, hi := 1, n
	if slowCount > 0 {
		lo, hi = 1+dcCount, 1+dcCount+slowCount
	}
	for i := lo; i < hi && len(holders) < h; i++ {
		if attacker[i] || spoof[i] {
			continue
		}
		holders = append(holders, i)
	}
	if len(holders) < h {
		t.Fatalf("SEGMENT_FAIL_PUBLISH_NARROW: only %d honest holders available for %d", len(holders), h)
	}
	return w, holders
}

// SrcPerPeer is SEGMENT_SRC_PER_PEER=<v>: the publisher injects v frames per mesh peer of each
// message, v times its mesh size at publish, the rest omitted (privacy: with one copy per frame
// and no announces, SEGMENT_PHASE_SRC=wide with degree 1, each mesh peer gets exactly v). 0 unset.
func SrcPerPeer(t TB) int {
	t.Helper()
	v := scenario.Getenv("SEGMENT_SRC_PER_PEER")
	if v == "" {
		return 0
	}
	c, err := strconv.Atoi(v)
	if err != nil || c < 1 {
		t.Fatalf("bad SEGMENT_SRC_PER_PEER %q (want frames per mesh peer >= 1)", v)
	}
	return c
}

// failSelect returns the fixed-size non-publisher node set for a failure mode: pct percent
// of n-1, ranked by hash(domain seed, index), stateless and identical across arms
// (deterministic). domain separates one mode's set from another's
// at the same seed. Returns nil when pctEnv is unset.
func failSelect(t TB, n int, pctEnv string, domain uint64) map[int]bool {
	t.Helper()
	v := scenario.Getenv(pctEnv)
	if v == "" {
		return nil
	}
	pct, err := strconv.Atoi(v)
	if err != nil || pct <= 0 || pct >= 100 {
		t.Fatalf("bad %s %q", pctEnv, v)
	}
	seed := network.Mix64(MeshGraphSeed(t) ^ domain)
	count := (pct*(n-1) + 50) / 100
	if count < 1 {
		count = 1
	}
	idxs := make([]int, 0, n-1)
	for i := 1; i < n; i++ {
		idxs = append(idxs, i)
	}
	sort.Slice(idxs, func(a, b int) bool {
		return network.Mix64(seed^uint64(idxs[a])) > network.Mix64(seed^uint64(idxs[b]))
	})
	out := make(map[int]bool, count)
	for _, i := range idxs[:count] {
		out[i] = true
	}
	return out
}

// FailureDeadline is the slot-relevant completion deadline that rate@ reports against,
// 4 s unless SEGMENT_DEADLINE_MS overrides it. It
// does not stop the run — completion beyond it still lands in the CDF; censoring happens
// only at the cell's timeout.
func FailureDeadline(t TB) time.Duration {
	t.Helper()
	v := scenario.Getenv("SEGMENT_DEADLINE_MS")
	if v == "" {
		return 4 * time.Second
	}
	ms, err := strconv.Atoi(v)
	if err != nil || ms <= 0 {
		t.Fatalf("bad SEGMENT_DEADLINE_MS %q", v)
	}
	return time.Duration(ms) * time.Millisecond
}

// FailPublishOmit selects w shard indices the publisher never sends (F5 source omission).
// Hash-ranked from a domain-separated fail seed so the set
// is deterministic and stable across arms at a given w. For a coded arm with margin R,
// w <= R is tolerated by construction; for an uncoded arm any w >= 1 leaves the omitted
// segments unreachable, so completion is right-censored — the positive control that the
// simulator detects permanent omission as non-completion, not as a slow tail. It returns the set with its line
// (report.PublishOmitLine), or nil and "" when SEGMENT_FAIL_PUBLISH_WITHHOLD is unset.
func FailPublishOmit(t TB, total int) (map[int]bool, string) {
	t.Helper()
	v := scenario.Getenv("SEGMENT_FAIL_PUBLISH_WITHHOLD")
	if v == "" {
		return nil, ""
	}
	w, err := strconv.Atoi(v)
	if err != nil || w <= 0 || w >= total {
		t.Fatalf("bad SEGMENT_FAIL_PUBLISH_WITHHOLD %q (1..%d)", v, total-1)
	}
	seed := network.Mix64(MeshGraphSeed(t) ^ 0xF5F5F5F5F5F5F5F5)
	idxs := make([]int, total)
	for i := range idxs {
		idxs[i] = i
	}
	sort.Slice(idxs, func(a, b int) bool {
		return network.Mix64(seed^uint64(idxs[a])) > network.Mix64(seed^uint64(idxs[b]))
	})
	out := make(map[int]bool, w)
	for _, i := range idxs[:w] {
		out[i] = true
	}
	return out, report.PublishOmitLine(w, total)
}

// SrcPerPeerOmit omits all but keep of total frames, a hash-ranked subset as FailPublishOmit's, and
// returns the set with its line (report.SrcPerPeerLine), or nil and "" when keep is total or more.
func SrcPerPeerOmit(t TB, total, keep int) (map[int]bool, string) {
	t.Helper()
	if keep >= total {
		return nil, ""
	}
	seed := network.Mix64(MeshGraphSeed(t) ^ 0x5E5E5E5E5E5E5E5E)
	idxs := make([]int, total)
	for i := range idxs {
		idxs[i] = i
	}
	sort.Slice(idxs, func(a, b int) bool {
		return network.Mix64(seed^uint64(idxs[a])) > network.Mix64(seed^uint64(idxs[b]))
	})
	out := make(map[int]bool, total-keep)
	for _, i := range idxs[:total-keep] {
		out[i] = true
	}
	return out, report.SrcPerPeerLine(keep, total)
}
