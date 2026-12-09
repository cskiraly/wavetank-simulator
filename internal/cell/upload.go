// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package cell

// Upload by class: what each node wrote to its streams during a message, split into
// pushed frames, IWANT answers, IHAVE, IWANT, IDONTWANT, GRAFT/PRUNE and framing. Counted at the
// stream write (the instruments, trace.UploadStat), so a frame a queue never wrote never counts. The
// split between pushes and answers is derived (trace.UploadStat), and the lines that print it say so.
// Built to find what fills the publisher's uplink.

import (
	"sort"

	"github.com/cskiraly/wavetank-simulator/internal/report"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	"github.com/libp2p/go-libp2p/core/peer"
)

// UploadNewWindow starts every node's count afresh for the next message.
func UploadNewWindow(ins []*trace.Instruments) {
	for _, in := range ins {
		in.ResetUpload()
	}
}

// UploadLines reports the publisher pub and each population's median node, in KB.
func UploadLines(t TB, r HorizonReads, pub int) []string {
	if r.Ins == nil {
		return nil
	}
	lines := []string{UploadLine(r.Ins, "publisher", []int{pub})}
	names, pops := Populations(t, len(r.Ins), pub)
	for _, name := range names {
		if l := UploadLine(r.Ins, name, pops[name]); l != "" {
			lines = append(lines, l)
		}
	}
	return lines
}

// UploadLine reports the median node of set, named name, in KB; empty for an empty set. It ends with the split's
// bound B (trace.UploadStat) over the set: its frames, and the most bytes at one node, which bounds how far B can move
// any order statistic of the set's answer or push bytes, the median here and a p99 elsewhere.
func UploadLine(ins []*trace.Instruments, name string, set []int) string {
	if len(set) == 0 {
		return ""
	}
	stats := make([]trace.UploadStat, 0, len(set))
	for _, i := range set {
		stats = append(stats, ins[i].Upload())
	}
	return UploadLineOf(name, stats)
}

// UploadLineOf is UploadLine on the set's stats, one per node (report.UploadLine).
func UploadLineOf(name string, stats []trace.UploadStat) string {
	med := func(f func(trace.UploadStat) int64) float64 {
		v := make([]int64, len(stats))
		for i, s := range stats {
			v[i] = f(s)
		}
		sort.Slice(v, func(a, b int) bool { return v[a] < v[b] })
		return float64(v[len(v)/2]) / 1000
	}
	var ansF, ansR, boundF, boundMax int64
	maxAns, maxPush := 0, 0
	for _, s := range stats {
		ansF, ansR = ansF+s.AnswerFrames, ansR+s.AnswerRPCs
		maxAns, maxPush = max(maxAns, s.MaxAnswerFrames), max(maxPush, s.MaxPushFrames)
		boundF, boundMax = boundF+s.BoundFrames, max(boundMax, s.BoundBytes)
	}
	perRPC := 0.0
	if ansR > 0 {
		perRPC = float64(ansF) / float64(ansR)
	}
	return report.UploadLine(report.Upload{Name: name, N: len(stats), All: med(func(s trace.UploadStat) int64 { return s.AllBytes }),
		Push: med(func(s trace.UploadStat) int64 { return s.PushBytes }), Answers: med(func(s trace.UploadStat) int64 { return s.AnswerBytes }),
		IHave: med(func(s trace.UploadStat) int64 { return s.IHaveBytes }), IWant: med(func(s trace.UploadStat) int64 { return s.IWantBytes }),
		IDontWant: med(func(s trace.UploadStat) int64 { return s.IDontWantBytes }), GraftPrune: med(func(s trace.UploadStat) int64 { return s.GraftPruneBytes }),
		Other: med(func(s trace.UploadStat) int64 { return s.OtherBytes }), AnswerFramesPerWrite: perRPC,
		MaxAnswerFrames: maxAns, MaxPushFrames: maxPush, BoundFrames: boundF, BoundMaxKB: float64(boundMax) / 1000})
}

// PushShareLine is where the message's pushed frames went: the share of the honest relays' and
// the publisher's pushes that the attacker set drew, beside its share of the receivers, and the
// median node's pushes received from honest relays by class. Zero on a clean cell by construction.
// The pushes are those of the derived split (trace.UploadStat), and the line says so.
func PushShareLine(t TB, r HorizonReads, pub int) string {
	if r.Ins == nil {
		return ""
	}
	n := len(r.Ins)
	idx := make(map[peer.ID]int, n)
	for i, id := range r.IDs {
		idx[id] = i
	}
	_, pops := Populations(t, n, pub)
	attacker := make(map[int]bool, len(pops["attacker"]))
	for _, i := range pops["attacker"] {
		attacker[i] = true
	}
	var relayAll, relayAtt, pubAll, pubAtt int64
	recv := make([]int64, n)
	for i, in := range r.Ins {
		if attacker[i] {
			continue
		}
		for p, f := range in.PushFramesTo() {
			j, ok := idx[p]
			if !ok {
				continue
			}
			if i == pub {
				pubAll += f
				if attacker[j] {
					pubAtt += f
				}
				continue
			}
			relayAll += f
			if attacker[j] {
				relayAtt += f
			}
			recv[j] += f
		}
	}
	med := func(set []int) int64 {
		if len(set) == 0 {
			return 0
		}
		v := make([]int64, len(set))
		for k, i := range set {
			v[k] = recv[i]
		}
		sort.Slice(v, func(a, b int) bool { return v[a] < v[b] })
		return v[len(v)/2]
	}
	receivers := len(pops["attacker"]) + len(pops["honest"])
	return PushShareLineOf(relayAll, relayAtt, pubAll, pubAtt, len(pops["attacker"]), receivers,
		med(pops["attacker"]), med(pops["honest"]))
}

// PushShareLineOf is PushShareLine on its counts (report.PushShareLine): the honest relays' pushes and those to
// attackers, the publisher's, the attackers among the receivers, and the median pushes an attacker and an honest node
// received from honest relays.
func PushShareLineOf(relayAll, relayAtt, pubAll, pubAtt int64, attackers, receivers int, medAtt, medHonest int64) string {
	return report.PushShareLine(report.PushShare{RelayAll: relayAll, RelayToAttackers: relayAtt, PubAll: pubAll,
		PubToAttackers: pubAtt, Attackers: attackers, Receivers: receivers, MedianAttacker: medAtt, MedianHonest: medHonest})
}
