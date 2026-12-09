// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package clp2pinterface

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"testing"

	"github.com/golang/snappy"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/cskiraly/wavetank-simulator/internal/consensus"
	"github.com/cskiraly/wavetank-simulator/internal/require"
)

// The known answers below were printed by another implementation of the same specifications
// (Prysm, a consensus client, 2026-12-06), from inputs made by filler.

// filler returns n bytes, the i-th being (seed + 7i) mod 251.
func filler(seed, n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte((seed + i*7) % 251)
	}
	return b
}

func TestSizesAndTopics(t *testing.T) {
	require.Equal(t, uint64(12233418), MaxCompressedLen(consensus.MaxPayloadSize))
	require.Equal(t, 12234442, MaxMessageSize)
	require.Equal(t, "/ssz_snappy", EncodingSuffix)
	require.Equal(t, "/eth2/%x/", GossipProtocolAndDigest)
	require.Equal(t, "/eth2/%x/execution_payload_segment", ExecutionPayloadSegmentTopicFormat)
	require.Equal(t, "/eth2/%x/execution_payload", ExecutionPayloadEnvelopeTopicFormat)
	require.Equal(t, "/eth2/%x/beacon_block", BlockSubnetTopicFormat)
	fulu := consensus.ComputeForkDigest(consensus.MainnetGenesisValidatorsRoot, consensus.FuluForkEpoch)
	require.Equal(t, "/eth2/cc2c5cdb/execution_payload_segment/ssz_snappy", Topic(fulu, "execution_payload_segment"))
	require.Equal(t, Topic(fulu, "execution_payload_segment"), fmt.Sprintf(ExecutionPayloadSegmentTopicFormat, fulu)+EncodingSuffix)
}

func TestMessageIDKnownAnswers(t *testing.T) {
	data := map[string][]byte{
		"snappy(filler 1000)":  snappy.Encode(nil, filler(1, 1000)),
		"raw filler 1000":      filler(2, 1000),
		"snappy(empty)":        snappy.Encode(nil, nil),
		"snappy(filler 70000)": snappy.Encode(nil, filler(3, 70000)),
	}
	const invalid = "696e76616c696400000000000000000000000000"
	want := map[string]map[string]string{
		// Fulu's digest: the Altair procedure.
		"/eth2/cc2c5cdb/execution_payload_segment/ssz_snappy": {
			"snappy(filler 1000)":  "e75ef6ed7729ff3348d517767a90fea664395b2d",
			"raw filler 1000":      "ecbb29f6774984827fecfbe040035d0674b2da69",
			"snappy(empty)":        "118a29ced49490b964a5fd9eec8b62949ebb8fd1",
			"snappy(filler 70000)": "718b64be3f0e5b2d22d32aefde89d9ab99e0ff89",
		},
		"/eth2/cc2c5cdb/smsg_att_3/ssz_snappy": {
			"snappy(filler 1000)":  "7197d49cf42531b4984e37f8657335535b4d213f",
			"raw filler 1000":      "cc928a488c8fe40d7ec95961d3a408f394e302a6",
			"snappy(empty)":        "153737c0e5fa05f215d1cf97b27bd3f0d409d51f",
			"snappy(filler 70000)": "640f852d1e7407bb54083719f3aabdeb35403cc7",
		},
		// A digest the chain never had, and no digest at all: one id for every message.
		"/eth2/00000000/some_other_topic/ssz_snappy": {
			"snappy(filler 1000)": invalid, "raw filler 1000": invalid, "snappy(empty)": invalid, "snappy(filler 70000)": invalid,
		},
		"no-digest-topic": {
			"snappy(filler 1000)": invalid, "raw filler 1000": invalid, "snappy(empty)": invalid, "snappy(filler 70000)": invalid,
		},
		// Genesis's digest: the phase 0 procedure.
		"/eth2/b5303f2a/beacon_block/ssz_snappy": {
			"snappy(filler 1000)":  "5bf3f144aa2271be825c6eb078cc91ccbc5682af",
			"raw filler 1000":      "30587735e4e65a86cc4e91b79eb394c8f6bb1782",
			"snappy(empty)":        "67abdd721024f0ff4e0b3f4c2fc13bc5bad42d0b",
			"snappy(filler 70000)": "d61c666ff3b43401ae9debb42e97a586f4718344",
		},
	}
	for topic, ids := range want {
		for name, id := range ids {
			tp := topic
			got := MessageID(&pb.Message{Topic: &tp, Data: data[name]})
			require.Equal(t, id, hex.EncodeToString([]byte(got)), topic, name)
		}
	}
}

func TestMessageIDByHand(t *testing.T) {
	// The Altair procedure written out from the specification, on a valid and an invalid payload.
	topic := "/eth2/cc2c5cdb/beacon_block/ssz_snappy"
	payload := []byte("payload")
	byHand := func(domain byte, d []byte) string {
		b := append([]byte{domain, 0, 0, 0}, byte(len(topic)), 0, 0, 0, 0, 0, 0, 0)
		b = append(append(b, topic...), d...)
		h := sha256.Sum256(b)
		return hex.EncodeToString(h[:20])
	}
	id := func(data []byte) string { return hex.EncodeToString([]byte(messageID(topic, data))) }
	require.Equal(t, byHand(1, payload), id(snappy.Encode(nil, payload)), "valid snappy")
	require.Equal(t, byHand(0, []byte{0xff, 0xff}), id([]byte{0xff, 0xff}), "invalid snappy")
}

func TestTopicDigest(t *testing.T) {
	for topic, want := range map[string]bool{
		"/eth2/cc2c5cdb/beacon_block/ssz_snappy": true,
		"/eth2/cc2c5cdb/":                        true,
		"/eth2/cc2c5cdb":                         false, // no slash after the digest
		"/eth2/cc2c5c/beacon_block/ssz_snappy":   false, // three bytes
		"/eth2/cc2c5cdbee/beacon_block":          false, // five bytes
		"/eth2/zz2c5cdb/beacon_block":            false, // not hex
		"/simpar/onedir/a":                       false,
		"":                                       false,
	} {
		_, ok := topicDigest(topic)
		require.Equal(t, want, ok, topic)
	}
}

func TestEncodeGossipKnownAnswers(t *testing.T) {
	for n, w := range map[int]struct {
		length int
		sha    string
		head   string
	}{
		0:     {6, "346d08f479d422f0cdb25cfefdff72fe6275a517b9bdabcb21f124378b2047d8", "040c04000000"},
		1:     {7, "f84d10342808a56b28b78f4836610c0940152d641b3d15ab7a5a125bb3606cc0", "05100400000001"},
		1000:  {303, "5ae7f92dbb7e7a4656114ee0e4531c3b9e68b905d362c9c48fee907abd25657d", "ec07f4050104000000f7030a11181f26"},
		32768: {1792, "354df16111d4cb17505f4e71d0e901582ab85102bbb20aaf3de157c4d29aa361", "848002f40501040000008a91989fa6ad"},
	} {
		var buf bytes.Buffer
		written, err := EncodeGossip(&buf, &consensus.ExecutionPayloadSegment{Segment: filler(n, n)})
		require.NoError(t, err)
		require.Equal(t, w.length, written, n)
		require.Equal(t, w.length, buf.Len(), n)
		h := sha256.Sum256(buf.Bytes())
		require.Equal(t, w.sha, hex.EncodeToString(h[:]), n)
		require.Equal(t, w.head, hex.EncodeToString(buf.Bytes()[:min(16, buf.Len())]), n)

		var back consensus.ExecutionPayloadSegment
		require.NoError(t, DecodeGossip(buf.Bytes(), &back))
		require.Equal(t, true, bytes.Equal(filler(n, n), back.Segment), n)
	}
}

func TestEncodeGossipSidecarKnownAnswer(t *testing.T) {
	sc := &consensus.DataColumnSidecar{
		Index: 77,
		SignedBlockHeader: &consensus.SignedBeaconBlockHeader{
			Message: &consensus.BeaconBlockHeader{
				Slot: 12345, ProposerIndex: 678,
				ParentRoot: filler(1000, 32), StateRoot: filler(2000, 32), BodyRoot: filler(3000, 32),
			},
			Signature: filler(50, 96),
		},
	}
	for i := range 3 {
		sc.Column = append(sc.Column, filler(10+i, 2048))
		sc.KzgCommitments = append(sc.KzgCommitments, filler(20+i, 48))
		sc.KzgProofs = append(sc.KzgProofs, filler(30+i, 48))
	}
	for i := range 4 {
		sc.KzgCommitmentsInclusionProof = append(sc.KzgCommitmentsInclusionProof, filler(40+i, 32))
	}
	var buf bytes.Buffer
	_, err := EncodeGossip(&buf, sc)
	require.NoError(t, err)
	require.Equal(t, 678, buf.Len())
	h := sha256.Sum256(buf.Bytes())
	require.Equal(t, "1979e79d98f4594b5e5cbd60cec2eaf7392db161b9ab39fcd04f7776f8146139", hex.EncodeToString(h[:]))

	var back consensus.DataColumnSidecar
	require.NoError(t, DecodeGossip(buf.Bytes(), &back))
	require.DeepEqual(t, sc, &back)
}

func TestGossipSizeLimits(t *testing.T) {
	// A payload of MAX_PAYLOAD_SIZE bytes of SSZ encodes; one byte more does not.
	var buf bytes.Buffer
	_, err := EncodeGossip(&buf, rawSSZ(make([]byte, consensus.MaxPayloadSize)))
	require.NoError(t, err)
	_, err = EncodeGossip(&buf, rawSSZ(make([]byte, consensus.MaxPayloadSize+1)))
	require.ErrorIs(t, err, ErrTooLarge)

	// Decoding reads the decompressed length from the header and refuses it before decompressing.
	big := snappy.Encode(nil, make([]byte, 1000))
	_, err = DecodeSnappy(big, 999)
	require.ErrorIs(t, err, ErrTooLarge)
	d, err := DecodeSnappy(big, 1000)
	require.NoError(t, err)
	require.Equal(t, 1000, len(d))
	_, err = DecodeSnappy([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, 1000)
	require.NotNil(t, err, "a header that is not a length")

	require.ErrorIs(t, DecodeGossip(make([]byte, MaxCompressedLen(consensus.MaxPayloadSize)+1), &rawSSZ{}), ErrTooLarge,
		"more compressed bytes than max_compressed_len allows")
}

// rawSSZ is a container whose serialization is its bytes.
type rawSSZ []byte

func (r rawSSZ) MarshalSSZ() ([]byte, error)  { return r, nil }
func (r *rawSSZ) UnmarshalSSZ(b []byte) error { *r = b; return nil }

func TestGossipSubParams(t *testing.T) {
	// The known answer prints all 31 fields in their order.
	const want = "{D:8 Dlo:6 Dhi:12 Dscore:4 Dout:2 HistoryLength:6 HistoryGossip:3 Dlazy:6 GossipFactor:0.25 " +
		"GossipRetransmission:3 HeartbeatInitialDelay:100ms HeartbeatInterval:700ms SlowHeartbeatWarning:0.1 " +
		"FanoutTTL:1m0s PrunePeers:16 PruneBackoff:1m0s UnsubscribeBackoff:10s Connectors:8 MaxPendingConnections:128 " +
		"ConnectionTimeout:30s DirectConnectTicks:300 DirectConnectInitialDelay:1s OpportunisticGraftTicks:60 " +
		"OpportunisticGraftPeers:2 GraftFloodThreshold:10s MaxIHaveLength:5000 MaxIHaveMessages:10 MaxIDontWantLength:10 " +
		"MaxIDontWantMessages:1000 IWantFollowupTime:3s IDontWantMessageThreshold:1024 IDontWantMessageTTL:3}"
	require.Equal(t, want, fmt.Sprintf("%+v", GossipSubParams()))

	// Every field the specification leaves open is the library's default today.
	p, lib := GossipSubParams(), pubsub.DefaultGossipSubParams()
	p.D, p.Dlo, p.Dhi, p.Dlazy, p.HeartbeatInterval, p.FanoutTTL, p.HistoryLength, p.HistoryGossip =
		lib.D, lib.Dlo, lib.Dhi, lib.Dlazy, lib.HeartbeatInterval, lib.FanoutTTL, lib.HistoryLength, lib.HistoryGossip
	require.Equal(t, lib, p)
}
