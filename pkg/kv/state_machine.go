// Package kv implements a linearizable, deduplicated replicated key-value
// store backed by Raft consensus.
package kv

import "encoding/json"

// OpType identifies a KV operation replicated through the Raft log.
type OpType string

const (
	OpGet    OpType = "GET"
	OpPut    OpType = "PUT"
	OpDelete OpType = "DELETE"
)

// ErrCode represents the outcome of a KV operation.
type ErrCode string

const (
	ErrOK          ErrCode = "OK"
	ErrNotFound    ErrCode = "NOT_FOUND"
	ErrWrongLeader ErrCode = "WRONG_LEADER"
	ErrTimeout     ErrCode = "TIMEOUT"
	ErrShutdown    ErrCode = "SHUTDOWN"
)

// Command is the deterministic payload stored in each Raft log entry.
type Command struct {
	Type     OpType `json:"type"`
	Key      string `json:"key"`
	Value    string `json:"value,omitempty"`
	ClientID int64  `json:"client_id"`
	SeqNum   int64  `json:"seq_num"`
}

// OpResult is the outcome returned to clients and cached for write deduplication.
type OpResult struct {
	Err        ErrCode `json:"err"`
	Value      string  `json:"value,omitempty"`
	LeaderHint int     `json:"leader_hint"`
}

// EncodeCommand serializes a Command as JSON bytes for the Raft log.
func EncodeCommand(cmd Command) ([]byte, error) {
	return json.Marshal(cmd)
}

// DecodeCommand deserializes a Command from Raft log entry bytes.
func DecodeCommand(data []byte) (Command, error) {
	var cmd Command
	err := json.Unmarshal(data, &cmd)
	return cmd, err
}

// StateMachine is a deterministic in-memory KV map with per-client write
// deduplication (at-most-once execution for retried writes).
type StateMachine struct {
	data       map[string]string
	lastSeq    map[int64]int64
	lastResult map[int64]OpResult
}

// NewStateMachine constructs an empty KV StateMachine.
func NewStateMachine() *StateMachine {
	return &StateMachine{
		data:       make(map[string]string),
		lastSeq:    make(map[int64]int64),
		lastResult: make(map[int64]OpResult),
	}
}

// Apply executes cmd deterministically. All writes with (ClientID, SeqNum)
// already observed are deduplicated and return the cached result without
// re-mutating state.
func (sm *StateMachine) Apply(cmd Command) OpResult {
	if cmd.Type == OpGet {
		v, ok := sm.data[cmd.Key]
		if !ok {
			return OpResult{Err: ErrNotFound}
		}
		return OpResult{Err: ErrOK, Value: v}
	}

	// Write deduplication check for Put / Delete.
	if cmd.ClientID != 0 && cmd.SeqNum > 0 {
		if prevSeq, ok := sm.lastSeq[cmd.ClientID]; ok && cmd.SeqNum <= prevSeq {
			if cmd.SeqNum == prevSeq {
				return sm.lastResult[cmd.ClientID]
			}
			// Stale older sequence number already superseded; do not re-apply.
			return OpResult{Err: ErrOK}
		}
	}

	var res OpResult
	switch cmd.Type {
	case OpPut:
		sm.data[cmd.Key] = cmd.Value
		res = OpResult{Err: ErrOK}
	case OpDelete:
		delete(sm.data, cmd.Key)
		res = OpResult{Err: ErrOK}
	default:
		res = OpResult{Err: ErrOK}
	}

	if cmd.ClientID != 0 && cmd.SeqNum > 0 {
		sm.lastSeq[cmd.ClientID] = cmd.SeqNum
		sm.lastResult[cmd.ClientID] = res
	}
	return res
}

// Snapshot returns a defensive copy of the current KV map.
func (sm *StateMachine) Snapshot() map[string]string {
	out := make(map[string]string, len(sm.data))
	for k, v := range sm.data {
		out[k] = v
	}
	return out
}
