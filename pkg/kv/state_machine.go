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
