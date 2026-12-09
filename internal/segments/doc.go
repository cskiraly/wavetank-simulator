// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

// Package segments splits a large message into segments committed by a Merkle tree, so that each
// segment can be authenticated on its own, and adds Reed-Solomon parity: a GF(2^8) matrix code,
// and Leopard-RS over GF(2^8) and GF(2^16). The simulations cut and code their payloads with it,
// so that the chunks they send are the bytes a client would send.
package segments
