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

const (
	stateFileName    = "raft_state.json"
	stateFileVersion = 1
)

type fileStateEnvelope struct {
	Version  int    `json:"version"`
	Checksum uint32 `json:"checksum"`
	Payload  []byte `json:"payload"`
}

// FilePersister durably writes Raft state using temp file + fsync + close + atomic rename,
// protected with a version header and CRC32 IEEE checksum.
type FilePersister struct {
	mu   sync.Mutex
	dir  string
	path string
}

// NewFilePersister returns a FilePersister rooted at dir.
func NewFilePersister(dir string) (*FilePersister, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("raft: create data dir: %w", err)
	}
	return &FilePersister{
		dir:  dir,
		path: filepath.Join(dir, stateFileName),
	}, nil
}

// Path returns the full path of the durable state file.
func (p *FilePersister) Path() string {
	return p.path
}

// SaveState writes data to a temporary file in the same directory, calls fsync,
// closes the handle (required on Windows before rename), and atomically renames it.
func (p *FilePersister) SaveState(data []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if err := os.MkdirAll(p.dir, 0o755); err != nil {
		return fmt.Errorf("raft: ensure data dir: %w", err)
	}

	env := fileStateEnvelope{
		Version:  stateFileVersion,
		Checksum: crc32.ChecksumIEEE(data),
		Payload:  data,
	}
	encoded, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("raft: marshal state envelope: %w", err)
	}

	tmp, err := os.CreateTemp(p.dir, "raft_state_*.tmp")
	if err != nil {
		return fmt.Errorf("raft: create temp state file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(encoded); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("raft: write temp state file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("raft: fsync temp state file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("raft: close temp state file: %w", err)
	}

	if err := os.Rename(tmpPath, p.path); err != nil {
		return fmt.Errorf("raft: atomic rename state file: %w", err)
	}
	cleanup = false
	return nil
}

// LoadState reads and validates the persisted state file.
// Returns (nil, nil) if the state file does not exist yet.
func (p *FilePersister) LoadState() ([]byte, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	raw, err := os.ReadFile(p.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("raft: read state file: %w", err)
	}

	var env fileStateEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("%w: invalid envelope JSON: %v", ErrCorruptState, err)
	}
	if env.Version != stateFileVersion {
		return nil, fmt.Errorf("%w: unsupported version %d", ErrCorruptState, env.Version)
	}
	if got := crc32.ChecksumIEEE(env.Payload); got != env.Checksum {
		return nil, fmt.Errorf("%w: checksum mismatch (got %08x, want %08x)", ErrCorruptState, got, env.Checksum)
	}

	out := make([]byte, len(env.Payload))
	copy(out, env.Payload)
	return out, nil
}
