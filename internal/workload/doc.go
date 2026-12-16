// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

// Package workload holds how a payload becomes the bytes of its gossip messages and the ids those messages
// carry: the segment topics, the structured-id codec, the whole, segmented and Reed-Solomon coded
// encodings, and the data-availability sampling cell's columns (their topics, custody, row subnets, roots,
// stub proofs and verifiers, and a block's bytes). Its functions return errors; it reads no knob and imports no
// test package.
package workload
