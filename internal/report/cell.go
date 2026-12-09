// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package report

import (
	"fmt"
	"math"
	"strings"
	"time"
)

// Phase is a cell's summary: the link's rate in Mbps and its one-way latency, the nodes, the arm, how many nodes
// completed, the virtual time against the D-copy floor, the completion quantiles as one string (the network
// package's CompletionStats prints it), the duplicates against the IDONTWANTs sent, the publisher's bytes sent and
// a node's payload and control bytes received, the wall time, the drops, the connectivity degree and the mesh's
// sizes.
type Phase struct {
	RateMbps               int
	OneWay                 time.Duration
	N                      int
	Arm                    string
	Completed              int
	Virtual, Floor         time.Duration
	Completion             string
	Dups, IDontWantSent    int
	PublisherTx            int
	RxPerNode, CtrlPerNode int
	Wall                   time.Duration
	Drops, Degree          int
	Mesh                   string
}

// PhaseLine is the cell's summary line. The completed nodes are out of N-1, the publisher aside. The times print
// rounded to the millisecond, a cell with drops says so, and the duplicates per IDONTWANT are taken over a floor of
// one IDONTWANT.
func PhaseLine(p Phase) string {
	flag := ""
	if p.Drops > 0 {
		flag = fmt.Sprintf("  *** %d DROPS", p.Drops)
	}
	return fmt.Sprintf("%4dMbps L=%-5v n=%-3d %-10s %3d/%d  virtual %9v (D-copy floor %8v)  %s  dups %6d  IDONTWANT tx %6d  dup-per-idw %5.2f  publisherTx %8dB  rx/node %8dB  ctrl rx/node %6dB  wall %v%s  [degree %d, mesh %s]",
		p.RateMbps, p.OneWay, p.N, p.Arm, p.Completed, p.N-1,
		p.Virtual.Round(time.Millisecond), p.Floor.Round(time.Millisecond),
		p.Completion,
		p.Dups, p.IDontWantSent, float64(p.Dups)/math.Max(1, float64(p.IDontWantSent)),
		p.PublisherTx, p.RxPerNode, p.CtrlPerNode, p.Wall.Round(time.Millisecond), flag,
		p.Degree, p.Mesh)
}

// SetupTimelineLine is the setup's virtual timeline before the measured publish.
func SetupTimelineLine(peering, meshSettle, prePublish time.Duration) string {
	return fmt.Sprintf("setup timeline (virtual, all before the measured publish): peering %v  mesh settle %v  pre-publish %v",
		peering, meshSettle, prePublish)
}

// PubControl is the publisher's control ledger: the IHAVEs it sent, the IWANTs it received and the message ids
// they carried, and the IDONTWANTs it received.
type PubControl struct {
	IHaveSent, IWantRecv, IWantIDsRecv, IDontWantRecv int
}

// PubControlLine is the publisher's control line.
func PubControlLine(c PubControl) string {
	return fmt.Sprintf("publisher control: IHAVE sent %d, IWANT recv %d carrying %d ids, IDONTWANT recv %d",
		c.IHaveSent, c.IWantRecv, c.IWantIDsRecv, c.IDontWantRecv)
}

// LinkRxLine is a node's link intake, from the publish to completion.
func LinkRxLine(perNode int) string {
	return fmt.Sprintf("link rx/node %dB (each downlink's intake less its drops, publish to completion: UDP payloads, every protocol)", perNode)
}

// SocketRxLine is what a node's downlinks handed its sockets, from the publish to completion.
func SocketRxLine(perNode int) string {
	return fmt.Sprintf("socket rx/node %dB (what the downlinks handed the sockets from the publish to completion; link rx counts bytes as a downlink queue takes them in, less its drops)", perNode)
}

// Completion is the completion gate by class at the end of the wait: the honest nodes done of those the gate
// waited for, the faulty ones done of those reported apart, the incomplete nodes the cell names (each with its
// class and what it lacks), and how many more are incomplete past those.
type Completion struct {
	HonestDone, HonestNeed, FaultyDone, FaultyNeed int
	Incomplete                                     []string
	More                                           int
}

// CompletionLine is the completion gate's line by class; it prints "none" when no node is named.
func CompletionLine(c Completion) string {
	inc := "none"
	if len(c.Incomplete) > 0 {
		inc = strings.Join(c.Incomplete, "; ")
		if c.More > 0 {
			inc += fmt.Sprintf("; and %d more", c.More)
		}
	}
	return fmt.Sprintf("completion by class: honest %d of %d (the gate); faulty %d of %d (waited for until the horizon, not gated); incomplete at the end of the wait: %s",
		c.HonestDone, c.HonestNeed, c.FaultyDone, c.FaultyNeed, inc)
}

// IncompleteNode names one incomplete node on the completion line: its index, and its class and what it lacks.
func IncompleteNode(i int, class string) string {
	return fmt.Sprintf("node %d (%s)", i, class)
}
