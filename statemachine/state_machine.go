package statemachine

import "sync"

// KVStateMachine is a minimal in-memory key-value store used by the node.
type KVStateMachine struct {
	mu    sync.RWMutex
	store map[string]string
}

func NewKVStateMachine() *KVStateMachine {
	return &KVStateMachine{store: make(map[string]string)}
}

func (m *KVStateMachine) Put(key, value string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.store[key] = value
}

func (m *KVStateMachine) Get(key string) (string, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	v, ok := m.store[key]
	return v, ok
}

func (m *KVStateMachine) Delete(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.store, key)
}

func (m *KVStateMachine) Snapshot() map[string]string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]string, len(m.store))
	for k, v := range m.store {
		out[k] = v
	}
	return out
}

func (m *KVStateMachine) Apply(entry interface{}) {
	// Minimal, intentionally simple command application for now.
	cmd, ok := entry.(map[string]string)
	if !ok {
		return
	}
	if cmd["op"] == "set" {
		m.Put(cmd["key"], cmd["value"])
	}
	if cmd["op"] == "del" {
		m.Delete(cmd["key"])
	}
}
