// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package golden

import (
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
)

func msg(id, topic string) *pb.Message { return &pb.Message{Topic: &topic, Data: []byte(id)} }

// Frames is an RPC that carries the frames ids on topic.
func Frames(topic string, ids ...string) *pubsub.RPC {
	rpc := &pubsub.RPC{}
	for _, id := range ids {
		rpc.Publish = append(rpc.Publish, msg(id, topic))
	}
	return rpc
}

// Control is an RPC that carries the control message c.
func Control(c *pb.ControlMessage) *pubsub.RPC { return &pubsub.RPC{RPC: pb.RPC{Control: c}} }

// IHave is one IHAVE announcing ids on topic.
func IHave(topic string, ids ...string) []*pb.ControlIHave {
	return []*pb.ControlIHave{{TopicID: &topic, MessageIDs: ids}}
}

// IWant is one IWANT asking for ids.
func IWant(ids ...string) []*pb.ControlIWant { return []*pb.ControlIWant{{MessageIDs: ids}} }

// Delivered is the frame id on topic as a router delivers it, received from the peer from.
func Delivered(id, topic string, from peer.ID) *pubsub.Message {
	return &pubsub.Message{Message: msg(id, topic), ReceivedFrom: from}
}
