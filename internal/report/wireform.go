// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package report

import "fmt"

// WireForm is the part of an arm's identity its name can hide: the messages on the wire (K, or K+parity for a coded
// group), the distinct messages that complete a node, the segment size the payload was cut at (0 for the whole
// message), the encoded bytes on the wire over all messages, and the message id width the nodes compute (0 where ids
// do not apply).
type WireForm struct {
	Msgs, Need, Unit, Total, IDBytes int
}

// WireFormLine is the wire-form line.
func WireFormLine(w WireForm) string {
	return fmt.Sprintf("wire: msgs=%d need=%d unit=%d total=%d id=%d", w.Msgs, w.Need, w.Unit, w.Total, w.IDBytes)
}
