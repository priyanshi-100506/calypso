package statemachine

import "testing"

func TestKVStateMachine(t *testing.T) {
	sm := NewKVStateMachine()

	sm.Put("k1", "v1")
	if v, ok := sm.Get("k1"); !ok || v != "v1" {
		t.Fatalf("expected (v1, true), got (%q, %v)", v, ok)
	}

	sm.Apply(map[string]string{"op": "set", "key": "k2", "value": "v2"})
	if v, ok := sm.Get("k2"); !ok || v != "v2" {
		t.Fatalf("expected (v2, true), got (%q, %v)", v, ok)
	}

	sm.Apply(map[string]string{"op": "del", "key": "k1"})
	if _, ok := sm.Get("k1"); ok {
		t.Fatal("expected k1 to be deleted")
	}

	snap := sm.Snapshot()
	if len(snap) != 1 || snap["k2"] != "v2" {
		t.Fatalf("unexpected snapshot: %v", snap)
	}
}
