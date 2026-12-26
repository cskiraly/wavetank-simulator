// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package gossipsub

import (
	"strings"
	"testing"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
)

// TestReleasesByClass: the first announcement of a large own message names its node's class where the cell has classes.
func TestReleasesByClass(t *testing.T) {
	for _, c := range []struct {
		class []string
		want  string
	}{{nil, "by node 0: "}, {[]string{"home"}, "by node 0 (home): "}} {
		var l ownReleases
		l.add(0, pubsub.OwnGossipRelease{Topic: "a topic", Size: 1 << 20})
		if lines := l.lines(c.class); len(lines) != 1 || !strings.Contains(lines[0], c.want) {
			t.Errorf("class %v: %q lacks %q", c.class, lines, c.want)
		}
	}
}
