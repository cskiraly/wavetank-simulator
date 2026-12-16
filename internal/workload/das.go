// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package workload

// The column proxy's encodings (internal/cell/das.go's head comment says what it is): the column topics,
// the node ids and their custody, the row subnets, the column roots, the commitments and stub
// proofs, a block's bytes, and the stub verifiers of a cell and of a sidecar.

import (
	"bytes"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"sort"

	"github.com/cskiraly/wavetank-simulator/internal/clp2pinterface"
	"github.com/cskiraly/wavetank-simulator/internal/consensus"
)

const (
	DasColumns    = 128
	DasProofBytes = 48
)

// DasTopic names column c's topic. Under Topic's prefix, so the structured-id function
// gives its cells structured ids.
func DasTopic(c int) string { return fmt.Sprintf("%s/col/%d", Topic(), c) }

// DasNodeID is node i's id in the custody draw: a hash of the seed and the index, standing in for
// the discv5 node id the harness's hosts do not have when the graph is drawn.
func DasNodeID(seed uint64, i int) consensus.NodeID {
	var b [8 + 16]byte
	copy(b[:8], "dasnode1")
	binary.LittleEndian.PutUint64(b[8:], seed)
	binary.LittleEndian.PutUint64(b[16:], uint64(i)) // lint:ignore uintcast -- a node index.
	return consensus.NodeID(sha256.Sum256(b[:]))
}

// DasCustodyOf is cell.DasCustody returning its error: das-core's get_custody_groups and
// compute_columns_for_custody_group for one id, the node's custody columns, sorted.
func DasCustodyOf(id consensus.NodeID, cgc int) ([]int, error) {
	groups, err := consensus.CustodyGroups(id, uint64(cgc)) // lint:ignore uintcast -- at most 128.
	if err != nil {
		return nil, err
	}
	var cols []int
	for _, g := range groups {
		cs, err := consensus.ColumnsForCustodyGroup(g)
		if err != nil {
			return nil, err
		}
		for _, c := range cs {
			cols = append(cols, int(c)) // lint:ignore uintcast -- a column index below 128.
		}
	}
	sort.Ints(cols)
	return cols, nil
}

// DasColumnRoot is column c's group root in a block.
func DasColumnRoot(blockRoot [32]byte, c int) [32]byte {
	var b [7 + 32 + 4]byte
	copy(b[:7], "das-col")
	copy(b[7:39], blockRoot[:])
	binary.LittleEndian.PutUint32(b[39:], uint32(c)) // lint:ignore uintcast -- a column index below 128.
	return sha256.Sum256(b[:])
}

// DasStubProof is the stub verifier's proof of a cell: what a KZG cell proof is to the cell, a 48-byte
// value binding it to its (block, column, row), here a hash of the prefix that names them and the cell.
// DasSlotOK is level 1's slot check (protocol-v2.md §1's table, the verify row; protocol.md §3's
// validate_chunk; spec f6c19db): a copy whose slot is not its header's is rejected. A cell block's root
// is CellBlockRoot of its header's slot (cell.DasBuild), so the copy names its header's slot exactly when
// its block root is that slot's.
func DasSlotOK(k SegKey) bool {
	return k.BlockRoot == CellBlockRoot(consensus.Slot(k.Slot))
}

func DasStubProof(prefix, cell []byte) []byte {
	h := sha512.New()
	h.Write(prefix)
	h.Write(cell)
	return h.Sum(nil)[:DasProofBytes]
}

// DasCommitment stands in for row r's KZG commitment in a block: 48 bytes that do not compress.
func DasCommitment(blockRoot [32]byte, r int) []byte {
	h := sha512.New()
	h.Write([]byte("das-commitment"))
	h.Write(blockRoot[:])
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], uint32(r)) // lint:ignore uintcast -- a row below 2^31.
	h.Write(b[:])
	return h.Sum(nil)[:48]
}

// DasBytes is a block's bytes (DasEncode): its slot and root, each column's root, the cells' wire
// bytes per column and row, and on the whole arm each column's sidecar on the wire.
type DasBytes struct {
	Slot      consensus.Slot
	BlockRoot [32]byte
	Roots     [][32]byte // per column
	Wire      [][][]byte // [column][row]
	Side      [][]byte   // per column, with sidecars
}

// DasEncode makes block m's bytes. Cell data is seeded pseudo-random: cells of an erasure-coded blob
// do not compress, so the gossip encoder's snappy leaves them their size.
func DasEncode(rows, cellBytes int, sidecars bool, m int) (*DasBytes, error) {
	slot := consensus.Slot(2048)
	if m > 1 {
		slot = consensus.Slot(4096 + m) // lint:ignore uintcast -- m is a small positive message number.
	}
	b := &DasBytes{Slot: slot, BlockRoot: CellBlockRoot(slot)}
	b.Roots = make([][32]byte, DasColumns)
	b.Wire = make([][][]byte, DasColumns)
	var header *consensus.SignedBeaconBlockHeader
	var commitments, inclusion [][]byte
	if sidecars {
		b.Side = make([][]byte, DasColumns)
		// The header's body root carries the block root, from which the stub verifier derives the
		// column root; the other roots, the signature and the inclusion proof are bytes of their
		// sizes that do not compress, as the real ones do not, and are not checked.
		filler := func(k, n int) []byte {
			var out []byte
			for len(out) < n {
				out = append(out, DasCommitment(b.BlockRoot, -1-k-len(out))...)
			}
			return out[:n]
		}
		header = &consensus.SignedBeaconBlockHeader{
			Message:   &consensus.BeaconBlockHeader{Slot: slot, ParentRoot: filler(1000, 32), StateRoot: filler(2000, 32), BodyRoot: bytes.Clone(b.BlockRoot[:])},
			Signature: filler(3000, 96),
		}
		for r := range rows {
			commitments = append(commitments, DasCommitment(b.BlockRoot, r))
		}
		for i := range 4 {
			inclusion = append(inclusion, filler(4000+100*i, 32))
		}
	}
	for c := range DasColumns {
		b.Roots[c] = DasColumnRoot(b.BlockRoot, c)
		b.Wire[c] = make([][]byte, rows)
		var cells, proofs [][]byte
		for r := range rows {
			rng := rand.New(rand.NewPCG(uint64(m)<<32|uint64(c), uint64(r))) // lint:ignore uintcast -- small indices.
			cell := make([]byte, cellBytes)
			for i := 0; i < len(cell); i += 8 {
				var w [8]byte
				binary.LittleEndian.PutUint64(w[:], rng.Uint64())
				copy(cell[i:], w[:])
			}
			k := SegKey{Slot: uint64(slot), BlockRoot: b.BlockRoot, Group: b.Roots[c], Index: uint32(r)} // lint:ignore uintcast -- a row below 32.
			prefix := k.Encode()
			proof := DasStubProof(prefix, cell)
			seg := append(append(append([]byte(nil), prefix...), cell...), proof...)
			var buf bytes.Buffer
			if _, err := clp2pinterface.EncodeGossip(&buf, &consensus.ExecutionPayloadSegment{Segment: seg}); err != nil {
				return nil, err
			}
			b.Wire[c][r] = bytes.Clone(buf.Bytes())
			cells, proofs = append(cells, cell), append(proofs, proof)
		}
		if sidecars {
			sc := &consensus.DataColumnSidecar{Index: uint64(c), Column: cells, KzgCommitments: commitments, KzgProofs: proofs, // lint:ignore uintcast -- a column below 128.
				SignedBlockHeader: header, KzgCommitmentsInclusionProof: inclusion}
			var buf bytes.Buffer
			if _, err := clp2pinterface.EncodeGossip(&buf, sc); err != nil {
				return nil, err
			}
			b.Side[c] = bytes.Clone(buf.Bytes())
		}
	}
	return b, nil
}

// DasVerifySidecar is the stub verifier for a sidecar on column c's topic: a DataColumnSidecar of
// column c with a cell of the right length and a stub proof per row, each proof binding its cell
// to the block (the header's body root here) and the column, as DasVerify's does for one cell. It
// stands in for verify_data_column_sidecar and its KZG proofs; the header's signature and the
// inclusion proof are not checked, and the cost is SEGMENT_DAS_VERIFY_US's.
func DasVerifySidecar(data []byte, c, rows, cellBytes int) bool {
	sc := &consensus.DataColumnSidecar{}
	if err := clp2pinterface.DecodeGossip(data, sc); err != nil {
		return false
	}
	h := sc.GetSignedBlockHeader().GetMessage()
	if sc.Index != uint64(c) || len(sc.Column) != rows || len(sc.KzgProofs) != rows || h == nil || len(h.BodyRoot) != 32 { // lint:ignore uintcast -- a column below 128.
		return false
	}
	var root [32]byte
	copy(root[:], h.BodyRoot)
	group := DasColumnRoot(root, c)
	for r := range rows {
		k := SegKey{Slot: uint64(h.Slot), BlockRoot: root, Group: group, Index: uint32(r)} // lint:ignore uintcast -- a row below 2^31.
		if len(sc.Column[r]) != cellBytes || !bytes.Equal(sc.KzgProofs[r], DasStubProof(k.Encode(), sc.Column[r])) {
			return false
		}
	}
	return true
}

// DasVerify is the stub verifier for column c's topic: the message must be a cell of a block's
// column c, of the right length, with its stub proof. It stands in for
// verify_data_column_sidecar_kzg_proofs per cell, without its cost (SEGMENT_PROC_US prices it) and
// without the commitments' binding to the block.
func DasVerify(data []byte, c, rows, cellBytes int) bool {
	k, ok := PrefixFromGossip(data)
	if !ok || k.Index >= uint32(rows) || k.Group != DasColumnRoot(k.BlockRoot, c) || !DasSlotOK(k) { // lint:ignore uintcast -- rows below 2^31.
		return false
	}
	decoded, err := clp2pinterface.DecodeSnappy(data, consensus.MaxPayloadSize)
	if err != nil || len(decoded) != SSZBytesFieldOffset+PrefixLen+cellBytes+DasProofBytes {
		return false
	}
	seg := decoded[SSZBytesFieldOffset:]
	prefix, cell, proof := seg[:PrefixLen], seg[PrefixLen:PrefixLen+cellBytes], seg[PrefixLen+cellBytes:]
	return bytes.Equal(proof, DasStubProof(prefix, cell))
}

// DasRowSubnet is EIP-8371's get_row_subnet over a node id: bytes 8 to 16 of its hash, little
// endian, modulo the subnet count (the toy's row_subnet).
func DasRowSubnet(id consensus.NodeID, count int) int {
	h := sha256.Sum256(id[:])
	return int(binary.LittleEndian.Uint64(h[8:16]) % uint64(count)) // lint:ignore uintcast -- a subnet index.
}
