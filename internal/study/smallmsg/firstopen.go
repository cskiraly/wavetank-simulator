// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package smallmsg

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"

	"github.com/cskiraly/wavetank-simulator/internal/cell"
	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
)

// failFirstOpen reads SMSG_FAIL_FIRST_OPEN=<node> (K1's positive control): that node's
// gossipsub fails its first stream open, to whichever peer comes first, and nothing retries it while
// the connection stays up. That edge is left with one direction, so neither end lists the other;
// the node's other peers keep its mesh. K1 must then fail on that one edge, and the check's lines
// must name it. It gives NetworkConfig.PubsubHost, or nil when unset.
func failFirstOpen(t cell.TB, n int) func(int, host.Host) host.Host {
	t.Helper()
	s := scenario.Getenv("SMSG_FAIL_FIRST_OPEN")
	if s == "" {
		return nil
	}
	node, err := strconv.Atoi(s)
	if err != nil || node < 0 || node >= n {
		t.Fatalf("bad SMSG_FAIL_FIRST_OPEN %q: a node index below %d", s, n)
	}
	return func(i int, h host.Host) host.Host {
		if i != node {
			return nil
		}
		return &firstOpenFails{Host: h}
	}
}

// firstOpenFails is a host as its gossipsub sees it: the first NewStream fails, every other call
// goes to the host.
type firstOpenFails struct {
	host.Host
	opens atomic.Int64
}

func (h *firstOpenFails) NewStream(ctx context.Context, p peer.ID, pids ...protocol.ID) (network.Stream, error) {
	if h.opens.Add(1) == 1 {
		return nil, errors.New("injected (SMSG_FAIL_FIRST_OPEN): the first pubsub stream open fails")
	}
	return h.Host.NewStream(ctx, p, pids...)
}
