// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package trace

import (
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
)

// Noop is a pubsub.RawTracer that does nothing. A tracer embeds it and defines only the events it reads;
// its own methods take the place of these.
type Noop struct{}

var _ pubsub.RawTracer = Noop{}

func (Noop) AddPeer(peer.ID, protocol.ID)                         {}
func (Noop) RemovePeer(peer.ID)                                   {}
func (Noop) OnNewOutboundStream(peer.ID, protocol.ID)             {}
func (Noop) OnClosedOutboundStream(peer.ID)                       {}
func (Noop) Join(string)                                          {}
func (Noop) Leave(string)                                         {}
func (Noop) Graft(peer.ID, string)                                {}
func (Noop) Prune(peer.ID, string)                                {}
func (Noop) ValidateMessage(*pubsub.Message)                      {}
func (Noop) DeliverMessage(*pubsub.Message)                       {}
func (Noop) RejectMessage(*pubsub.Message, string)                {}
func (Noop) DuplicateMessage(*pubsub.Message)                     {}
func (Noop) ThrottlePeer(peer.ID)                                 {}
func (Noop) RecvRPC(*pubsub.RPC)                                  {}
func (Noop) SendRPC(*pubsub.RPC, peer.ID)                         {}
func (Noop) SendRPCCompleted(*pubsub.RPC, peer.ID, time.Duration) {}
func (Noop) DropRPC(*pubsub.RPC, peer.ID)                         {}
func (Noop) UndeliverableMessage(*pubsub.Message)                 {}
