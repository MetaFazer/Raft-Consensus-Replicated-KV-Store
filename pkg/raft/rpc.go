// Package raft implements the extended Raft consensus algorithm (Figure 2,
// Ongaro & Ousterhout) from scratch for a linearizable replicated KV store.
package raft

// LogEntry represents a single entry in the 1-indexed Raft log.
// Index 0 holds a sentinel dummy entry {Term: 0, Index: 0}.
type LogEntry struct {
	Term    int
	Index   int
	Command []byte
}

// ApplyMsg is sent on applyCh when a log entry is committed and ready to be
// applied to the replicated state machine.
type ApplyMsg struct {
	CommandValid bool
	Command      []byte
	CommandIndex int
	CommandTerm  int
}

// RequestVoteArgs holds the arguments for the RequestVote RPC (Figure 2).
type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

// RequestVoteReply holds the reply for the RequestVote RPC (Figure 2).
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}
