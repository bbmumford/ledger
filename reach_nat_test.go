/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package ledger

import (
	"encoding/json"
	"testing"
)

// TestReachRecordCarriesTheNATPair: a reach record's body carries the node's
// RFC 5780 classification as natMapping and natFiltering and no single-valued
// NAT field, and an unclassified node's body carries neither.
func TestReachRecordCarriesTheNATPair(t *testing.T) {
	var r ReachRecord
	if err := json.Unmarshal([]byte(`{"nodeId":"n1","natMapping":3,"natFiltering":2}`), &r); err != nil {
		t.Fatal(err)
	}
	if r.NATMapping != 3 || r.NATFiltering != 2 {
		t.Fatalf("decoded NATMapping, NATFiltering = %d, %d; want 3, 2", r.NATMapping, r.NATFiltering)
	}
	body := bodyKeys(t, r)
	if body["natMapping"] != float64(3) || body["natFiltering"] != float64(2) {
		t.Fatalf("encoded natMapping, natFiltering = %v, %v; want 3, 2", body["natMapping"], body["natFiltering"])
	}
	for _, k := range []string{"natType", "natObserved"} {
		if _, ok := body[k]; ok {
			t.Errorf("the body carries %q beside the pair", k)
		}
	}
	unclassified := bodyKeys(t, ReachRecord{NodeID: "n2"})
	for _, k := range []string{"natMapping", "natFiltering"} {
		if _, ok := unclassified[k]; ok {
			t.Errorf("an unclassified node's body carries %q", k)
		}
	}
}

func bodyKeys(t *testing.T, r ReachRecord) map[string]any {
	t.Helper()
	b, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	return m
}
