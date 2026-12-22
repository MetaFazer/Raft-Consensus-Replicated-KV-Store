package raft

import (
	"bytes"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
)

// ErrCorruptState is returned when persisted Raft state fails validation or CRC32 check.
var ErrCorruptState = errors.New("raft: corrupt persisted state")

// Persister stores and loads durable Raft consensus state.
type Persister interface {
	SaveState(data []byte) error
	LoadState() ([]byte, error)
}

// PersistentState is the durable subset of Figure 2 Raft state.
type PersistentState struct {
	CurrentTerm int
	VotedFor    int
	Log         []LogEntry
}

func encodePersistentState(s PersistentState) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(s); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func decodePersistentState(data []byte) (PersistentState, error) {
	var s PersistentState
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&s); err != nil {
		return s, fmt.Errorf("%w: %v", ErrCorruptState, err)
	}
	return s, nil
}

// MemoryPersister is an in-memory Persister for deterministic crash/restart tests.
type MemoryPersister struct {
	mu   sync.Mutex
	data []byte
}

// NewMemoryPersister creates an empty MemoryPersister.
func NewMemoryPersister() *MemoryPersister {
	return &MemoryPersister{}
}

// SaveState atomically stores a defensive copy of data.
func (m *MemoryPersister) SaveState(data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := make([]byte, len(data))
	copy(cp, data)
	m.data = cp
	return nil
}

// LoadState returns a defensive copy of stored state, or (nil, nil) if empty.
func (m *MemoryPersister) LoadState() ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.data == nil {
		return nil, nil
	}
	cp := make([]byte, len(m.data))
	copy(cp, m.data)
	return cp, nil
}

// Size returns the stored state length in bytes.
func (m *MemoryPersister) Size() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.data)
}
