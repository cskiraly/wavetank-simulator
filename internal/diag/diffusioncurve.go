// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package diag

import (
	"encoding/json"
	"os"
	"time"

	"github.com/cskiraly/wavetank-simulator/internal/scenario"
	"github.com/cskiraly/wavetank-simulator/internal/trace"
	"github.com/cskiraly/wavetank-simulator/internal/workload"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// Per-segment diffusion curves, on both substrates.
//
// A cell's record carries one completion time per node, which is the time its last needed
// segment arrived. That answers how long the payload took and nothing about how it got there:
// whether every segment spread alike, whether a node knew of a segment long before it held it,
// or how the two differ between a tight feedback loop and a loose one. The curves here are the
// raw material for those questions -- per node, per segment, when it was first heard of and
// when it was first held -- from which the diffusion of one segment, and "how many nodes hold
// at least l segments by t", are both arithmetic.
//
// Off unless SEGMENT_DIFFUSION is set. A cell that does not ask for them records nothing extra
// and does no extra work on the announcement path, so its scheduling is what it was before.

// DiffusionOut is where the in-process harness writes its matrix; empty means do not write.
// Under Shadow each node carries its own rows out in its report line instead.
func DiffusionOut() string { return scenario.Getenv("SEGMENT_DIFFUSION_OUT") }

// SegmentIDs is the router's message id for each of the arm's messages, in index order.
//
// Every node builds the arm deterministically, so it can label an announcement by segment index
// without asking anyone: the id of a body it has not yet received is still computable. The id
// function and the zero genesis root are the ones cell.StructuredIDOpts installs, or the run's ids
// would not be the ids computed here.
func SegmentIDs(msgs [][]byte, idOf func(*pubsubpb.Message) string) []string {
	topic := workload.Topic()
	out := make([]string, len(msgs))
	for i, data := range msgs {
		out[i] = idOf(&pubsubpb.Message{Data: data, Topic: &topic})
	}
	return out
}

// SegmentDiffusion is one node's two curves, in publish-relative seconds, with -1 for a segment
// the node never saw.
//
// got is the delivery, taken from the tracer's event log rather than from the completion
// watcher: the watcher stops reading at the arm's threshold, so a coded arm's later segments
// would be missing from a curve built there, and a node that never completes would have no
// curve at all. heard is the earliest of the delivery and any inbound control message naming
// the segment's id -- an IHAVE offering it, an IWANT asking for it, an IDONTWANT saying it is
// already held elsewhere. It is never later than got.
//
// ids is the key list: the gossip message ids of the arm's segments (SegmentIDs), which the
// announcements are read back with.
func SegmentDiffusion(tr *trace.RecordingTracer, known map[trace.Digest]int, msgs [][]byte, ids []string, publishAt time.Time) (got, heard []float64) {
	m := len(msgs)
	if m == 0 {
		return nil, nil
	}
	got = make([]float64, m)
	heard = make([]float64, m)
	for i := range got {
		got[i], heard[i] = -1, -1
	}
	for d, at := range tr.FirstDelivery() {
		i, ok := known[d]
		if !ok || i < 0 || i >= m {
			continue
		}
		got[i] = at.Sub(publishAt).Seconds()
		heard[i] = got[i]
	}
	announced := tr.FirstAnnounce()
	for i, id := range ids {
		if i >= m {
			break
		}
		at, ok := announced[id]
		if !ok {
			continue
		}
		if s := at.Sub(publishAt).Seconds(); heard[i] < 0 || s < heard[i] {
			heard[i] = s
		}
	}
	return got, heard
}

// DiffusionMatrix is a whole cell's curves, one row per node, as the analysis reads them. Row 0
// is the publisher, which holds every segment from the start.
type DiffusionMatrix struct {
	Arm      string `json:"arm"`
	N        int    `json:"n"`
	Segments int    `json:"segments"`
	Need     int    `json:"need"`
	// Publisher is the node that published, whose row is not a diffusion.
	Publisher int         `json:"publisher"`
	FirstGot  [][]float64 `json:"first_got_s"`
	Heard     [][]float64 `json:"first_heard_s"`
}

// WriteDiffusionMatrix writes the cell's curves to path.
func WriteDiffusionMatrix(path string, mx DiffusionMatrix) error {
	b, err := json.Marshal(mx)
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o600)
}
