package node

import "testing"

func TestSingleNodePutGet(t *testing.T) {
	n, err := NewFileBackedNode("n1", t.TempDir()+"/node.db")
	if err != nil {
		t.Fatalf("NewFileBackedNode returned error: %v", err)
	}
	defer func() {
		if err := n.Close(); err != nil {
			t.Fatalf("Close returned error: %v", err)
		}
	}()

	if err := n.Put("hello", "world"); err != nil {
		t.Fatalf("Put returned error: %v", err)
	}

	if v, ok := n.Get("hello"); !ok || v != "world" {
		t.Fatalf("Get returned %q, %t; want %q, true", v, ok, "world")
	}
}
