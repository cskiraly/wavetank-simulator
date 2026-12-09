// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package consensus

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"slices"
)

// CustodyGroups returns the custody groups of a node that custodies count of them, sorted:
// get_custody_groups (specs/fulu/das-core.md). Starting from the node id as a Uint256, each step
// takes the SHA-256 of the id's 32 little-endian bytes, reads its first 8 bytes as a
// little-endian uint64, keeps that modulo NUMBER_OF_CUSTODY_GROUPS as a group if it is new, and
// moves to the next id, wrapping from 2^256-1 to 0.
func CustodyGroups(id NodeID, count uint64) ([]uint64, error) {
	if count > NumberOfCustodyGroups {
		return nil, fmt.Errorf("consensus: custody of %d groups, there are %d", count, NumberOfCustodyGroups)
	}
	groups := make([]uint64, 0, count)
	if count == NumberOfCustodyGroups {
		for g := range uint64(NumberOfCustodyGroups) {
			groups = append(groups, g)
		}
		return groups, nil
	}
	current := id // big-endian, as NodeID reads
	seen := make(map[uint64]bool, count)
	for uint64(len(groups)) < count {
		var le [32]byte
		for i := range le {
			le[i] = current[31-i]
		}
		h := sha256.Sum256(le[:])
		g := binary.LittleEndian.Uint64(h[:8]) % NumberOfCustodyGroups
		if !seen[g] {
			seen[g] = true
			groups = append(groups, g)
		}
		increment(&current)
	}
	slices.Sort(groups)
	return groups, nil
}

// increment adds one to a big-endian 256-bit number, wrapping from 2^256-1 to 0.
func increment(n *NodeID) {
	for i := len(n) - 1; i >= 0; i-- {
		n[i]++
		if n[i] != 0 {
			return
		}
	}
}

// ColumnsForCustodyGroup returns the columns of a custody group: compute_columns_for_custody_group
// (specs/fulu/das-core.md), every NUMBER_OF_CUSTODY_GROUPS-th column from the group's own index.
func ColumnsForCustodyGroup(group uint64) ([]uint64, error) {
	if group >= NumberOfCustodyGroups {
		return nil, fmt.Errorf("consensus: custody group %d, there are %d", group, NumberOfCustodyGroups)
	}
	perGroup := NumberOfColumns / NumberOfCustodyGroups
	cols := make([]uint64, 0, perGroup)
	for i := range uint64(perGroup) {
		cols = append(cols, NumberOfCustodyGroups*i+group)
	}
	return cols, nil
}
