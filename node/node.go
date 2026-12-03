package node

import (
	"fmt"
	"os"
	"path/filepath"

	"calypso/statemachine"
	"calypso/wal"
)

// Node is a minimal single-node CALYPSO node.
type Node struct {
	id       string
	dbPath   string
	state    *statemachine.KVStateMachine
	wal      *wal.WAL
	lastIndex uint64
}

func NewFileBackedNode(id, dbPath string) (*Node, error) {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		return nil, fmt.Errorf("create node dir: %w", err)
	}

	state := statemachine.NewKVStateMachine()
	w, err := wal.New(dbPath + ".wal")
	if err != nil {
		return nil, fmt.Errorf("create WAL: %w", err)
	}

	n := &Node{id: id, dbPath: dbPath, state: state, wal: w}
	if err := n.replay(); err != nil {
		_ = w.Close()
		return nil, fmt.Errorf("replay WAL: %w", err)
	}
	return n, nil
}

func (n *Node) Put(key, value string) error {
	entry := wal.LogEntry{
		Index:     n.lastIndex + 1,
		Term:      1,
		Operation: wal.OperationSet,
		Key:       key,
		Value:     value,
	}
	if err := n.wal.Append(entry); err != nil {
		return fmt.Errorf("append WAL: %w", err)
	}
	if value == "" {
		return nil
	}
	n.state.Put(key, value)
	n.lastIndex = entry.Index
	return nil
}

func (n *Node) Get(key string) (string, bool) {
	return n.state.Get(key)
}

func (n *Node) ID() string {
	return n.id
}

func (n *Node) replay() error {
	entries, err := wal.ReadAll(n.dbPath + ".wal")
	if err != nil {
		return err
	}
	for _, e := range entries {
		n.state.Apply(map[string]string{
			"op":    e.Operation,
			"key":   e.Key,
			"value": e.Value,
		})
		n.lastIndex = e.Index
	}
	return nil
}

func (n *Node) Close() error {
	if n == nil || n.wal == nil {
		return nil
	}
	return n.wal.Close()
}
