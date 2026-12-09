// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package report

import (
	"fmt"
	"math"
)

// Upload is what a set's median node wrote to its streams during a message, by class, in KB: pushed frames, IWANT
// answers, IHAVE, IWANT, IDONTWANT (and HAVE), GRAFT/PRUNE and the rest; the set's answer frames per write that
// carried any and the most in one write, the most pushed frames in one write; and the split's bound B over the set,
// its frames and the most KB at one node. The push/answer split is derived, and the line says so.
type Upload struct {
	Name                                                           string
	N                                                              int
	All, Push, Answers, IHave, IWant, IDontWant, GraftPrune, Other float64
	AnswerFramesPerWrite                                           float64
	MaxAnswerFrames, MaxPushFrames                                 int
	BoundFrames                                                    int64
	BoundMaxKB                                                     float64
}

// UploadLine is the upload line of a set's median node.
func UploadLine(u Upload) string {
	return fmt.Sprintf("upload [%s %d] median KB: all %.0f = push %.0f + answers %.0f + IHAVE %.1f + IWANT %.1f + IDONTWANT/HAVE %.1f + GRAFT/PRUNE %.1f + other %.1f; answer frames per write %.1f (max %d), push max %d; push/answer split derived, bound B %d frames, at most %.1f KB at one node",
		u.Name, u.N, u.All, u.Push, u.Answers, u.IHave, u.IWant, u.IDontWant, u.GraftPrune, u.Other,
		u.AnswerFramesPerWrite, u.MaxAnswerFrames, u.MaxPushFrames, u.BoundFrames, u.BoundMaxKB)
}

// PushShare is where a message's pushed frames went: the honest relays' pushes and those to attackers, the
// publisher's and those to attackers, the attackers among the receivers, and the median pushes an attacker and an
// honest node received from honest relays.
type PushShare struct {
	RelayAll, RelayToAttackers, PubAll, PubToAttackers int64
	Attackers, Receivers                               int
	MedianAttacker, MedianHonest                       int64
}

// PushShareLine is the push-share line; each share is over a floor of 1, so a clean cell prints 0.0%.
func PushShareLine(p PushShare) string {
	pct := func(a, b int64) float64 { return 100 * float64(a) / math.Max(1, float64(b)) }
	return fmt.Sprintf("push share: honest relays pushed %d frames, %d to attackers (%.1f%%); publisher %d, %d to attackers (%.1f%%); attackers %d of %d receivers (%.1f%%); from honest relays per node median: attacker %d honest %d; push/answer split derived",
		p.RelayAll, p.RelayToAttackers, pct(p.RelayToAttackers, p.RelayAll), p.PubAll, p.PubToAttackers,
		pct(p.PubToAttackers, p.PubAll), p.Attackers, p.Receivers, pct(int64(p.Attackers), int64(p.Receivers)),
		p.MedianAttacker, p.MedianHonest)
}
