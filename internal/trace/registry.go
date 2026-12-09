// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package trace

import (
	"fmt"
	"sync"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// Registry is the routers' instruments: the announce rate that every node's instruments share, which also
// keeps each node's instruments by index for the hooks that run in place of InstrumentHooks, and each router's
// instruments. Its zero value is ready.
type Registry struct {
	rate AnnounceRate
	of   sync.Map // *pubsub.PubSub -> *Instruments
}

// Rate is the announce rate.
func (r *Registry) Rate() *AnnounceRate { return &r.rate }

// Options installs node i's instruments, which name messages by id: the tracer, and the hooks whose heartbeat closes
// the announce counts. A node whose router runs other hooks (seacast-go's gossipsub binding, installed after these
// options) loses these hooks to them, and those hooks call the instruments themselves (Instruments.HookedBy).
func (r *Registry) Options(i int, id func(*pb.Message) string) []pubsub.Option {
	in := NewInstruments(id, &r.rate)
	r.rate.Register(i, in)
	return []pubsub.Option{
		func(ps *pubsub.PubSub) error {
			r.of.Store(ps, in)
			return nil
		},
		pubsub.WithRawTracer(in),
		pubsub.WithRouterHooks(&InstrumentHooks{In: in}),
	}
}

// For is the router's instruments, and whether it has them.
func (r *Registry) For(ps *pubsub.PubSub) (*Instruments, bool) {
	v, ok := r.of.Load(ps)
	if !ok {
		return nil, false
	}
	return v.(*Instruments), true
}

// ObserveRequests turns the router's request ledger on; it goes after Options.
func (r *Registry) ObserveRequests() pubsub.Option {
	return func(ps *pubsub.PubSub) error {
		v, ok := r.of.Load(ps)
		if !ok {
			return fmt.Errorf("request observation needs the instruments first")
		}
		v.(*Instruments).ObserveRequests()
		return nil
	}
}

// Store gives the router ps the instruments in, for a test that makes its own.
func (r *Registry) Store(ps *pubsub.PubSub, in *Instruments) { r.of.Store(ps, in) }

// Delete takes the router's instruments away.
func (r *Registry) Delete(ps *pubsub.PubSub) { r.of.Delete(ps) }

// InstrumentHooks claims nothing and hands every entry back; its Heartbeat closes the node's announce counts.
type InstrumentHooks struct {
	pubsub.NopHooks
	In *Instruments
}

func (h *InstrumentHooks) Heartbeat() { h.In.Beat() }
