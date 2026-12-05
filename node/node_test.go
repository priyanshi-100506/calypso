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

func TestSingleNodeRestartDurability(t *testing.T) {
	dbPath := t.TempDir() + "/node.db"

	n1, err := NewFileBackedNode("n1", dbPath)
	if err != nil {
		t.Fatalf("NewFileBackedNode (1) returned error: %v", err)
	}
	if err := n1.Put("k1", "v1"); err != nil {
		t.Fatalf("Put k1 returned error: %v", err)
	}
	if err := n1.Put("k2", "v2"); err != nil {
		t.Fatalf("Put k2 returned error: %v", err)
	}
	if err := n1.Close(); err != nil {
		t.Fatalf("Close (1) returned error: %v", err)
	}

	n2, err := NewFileBackedNode("n1", dbPath)
	if err != nil {
		t.Fatalf("NewFileBackedNode (2) returned error: %v", err)
	}
	defer func() {
		if err := n2.Close(); err != nil {
			t.Fatalf("Close (2) returned error: %v", err)
		}
	}()

	for k, want := range map[string]string{"k1": "v1", "k2": "v2"} {
		if got, ok := n2.Get(k); !ok || got != want {
			t.Fatalf("after restart Get(%q) = (%q, %t); want (%q, true)", k, got, ok, want)
		}
	}

	if err := n2.Put("k3", "v3"); err != nil {
		t.Fatalf("Put k3 after restart returned error: %v", err)
	}
	if got, ok := n2.Get("k3"); !ok || got != "v3" {
		t.Fatalf("Get(k3) = (%q, %t); want (%q, true)", got, ok, "v3")
	}
}
