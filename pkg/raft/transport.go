package raft

import "context"

// Transport abstracts RPC delivery between Raft peers so the same consensus
// core can run over both the deterministic SimNet and real HTTP/JSON.
type Transport interface {
	SendRequestVote(ctx context.Context, peer int, args *RequestVoteArgs, reply *RequestVoteReply) bool
	SendAppendEntries(ctx context.Context, peer int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool
}

// RPCHandler is implemented by Raft nodes and invoked by transports upon
// receiving an incoming RPC.
type RPCHandler interface {
	RequestVote(args *RequestVoteArgs, reply *RequestVoteReply)
	AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply)
}
