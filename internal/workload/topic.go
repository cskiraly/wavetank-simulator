// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package workload

import (
	"fmt"

	"github.com/cskiraly/wavetank-simulator/internal/clp2pinterface"
	"github.com/cskiraly/wavetank-simulator/internal/consensus"
)

// Topic is the real topic string a node would join.
//
// The fork digest is Fulu's, not epoch 0's, and that is not cosmetic. The message id branches on the
// digest's fork epoch: below Altair it computes the pre-Altair message id, which hashes only the
// domain and the data and is therefore **topic-independent**. Every cell before this used
// ForkDigest(0) -- epoch 0, far below AltairForkEpoch -- so identical bytes on two different topics
// collided by message id, and since seen state and the mcache are keyed by id alone that collision
// would let a wrong-topic copy suppress the right one. No measurement was affected (the segment
// study's variant C, a topic per segment, publishes each index's bytes on exactly one topic, and
// the id width is 20 bytes either way), but
// it was not the production id. Gloas's fork epoch is unset in the mainnet config, so Fulu is the
// latest digest that resolves.
func Topic() string {
	digest := consensus.ComputeForkDigest(consensus.MainnetGenesisValidatorsRoot, consensus.FuluForkEpoch)
	return fmt.Sprintf(clp2pinterface.ExecutionPayloadSegmentTopicFormat, digest) +
		clp2pinterface.EncodingSuffix
}

// TopicIndexed names the topic for one segment index.
func TopicIndexed(i int) string {
	return fmt.Sprintf("%s/%d", Topic(), i)
}
