/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package ledger

import "testing"

// DialAddress builds the WebSocket URL for "ws", the transport name reach and
// the mesh address table write, and host:port for every other name: the TLS
// bootstrap's "tls" dials the host, and a spelling no transport writes ("wss")
// gets no URL of its own.
func TestDialAddressReadsTheOneTransportVocabulary(t *testing.T) {
	for _, c := range []struct{ proto, want string }{
		{"ws", "wss://seed.example/mesh/ws"},
		{"tls", "seed.example:443"},
		{"noise", "seed.example:443"},
		{"wss", "seed.example:443"},
	} {
		a := ReachAddress{Host: "seed.example", Port: 443, Proto: c.proto, Scope: "public"}
		if got := a.DialAddress(); got != c.want {
			t.Errorf("DialAddress(%q) = %q, want %q", c.proto, got, c.want)
		}
	}
}
