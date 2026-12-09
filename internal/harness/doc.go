// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

// Package harness runs Wavetank's simulation cells. A cell is a test: it runs inside a
// testing/synctest bubble, in virtual time, and reads its settings (its knobs) through
// internal/scenario, from the environment, a scenario file and -set overrides. The cells are
// built into one test binary with go test -c and run one at a time with -test.run, or by the
// wavetank program (cmd/wavetank); see the README and docs/architecture.md.
package harness
