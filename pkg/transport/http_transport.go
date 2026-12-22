package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"raft-kv-store/pkg/raft"
)

const (
	// RequestVotePath is the HTTP endpoint for Raft RequestVote RPCs.
	RequestVotePath = "/raft/request_vote"
	// AppendEntriesPath is the HTTP endpoint for Raft AppendEntries RPCs.
	AppendEntriesPath = "/raft/append_entries"
	maxRPCBodyBytes   = 16 << 20 // 16 MiB safety cap
)

// HTTPTransport implements raft.Transport using JSON over persistent HTTP/1.1 connections.
type HTTPTransport struct {
	peers  map[int]string // peerID -> base URL (no trailing slash)
	client *http.Client
}

// NewHTTPTransport builds an HTTPTransport for the given peer ID -> base URL map.
func NewHTTPTransport(peers map[int]string) *HTTPTransport {
	normalized := make(map[int]string, len(peers))
	for id, u := range peers {
		normalized[id] = strings.TrimRight(u, "/")
	}
	tr := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   250 * time.Millisecond,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:        128,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     60 * time.Second,
	}
	return &HTTPTransport{
		peers: normalized,
		client: &http.Client{
			Transport: tr,
		},
	}
}

// SendRequestVote posts a RequestVote RPC to peer and decodes the JSON reply.
func (t *HTTPTransport) SendRequestVote(ctx context.Context, peer int, args *raft.RequestVoteArgs, reply *raft.RequestVoteReply) bool {
	base, ok := t.peers[peer]
	if !ok {
		return false
	}
	return t.postJSON(ctx, base+RequestVotePath, args, reply)
}

// SendAppendEntries posts an AppendEntries RPC to peer and decodes the JSON reply.
func (t *HTTPTransport) SendAppendEntries(ctx context.Context, peer int, args *raft.AppendEntriesArgs, reply *raft.AppendEntriesReply) bool {
	base, ok := t.peers[peer]
	if !ok {
		return false
	}
	return t.postJSON(ctx, base+AppendEntriesPath, args, reply)
}

func (t *HTTPTransport) postJSON(ctx context.Context, url string, reqBody any, respBody any) bool {
	raw, err := json.Marshal(reqBody)
	if err != nil {
		return false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := t.client.Do(req)
	if err != nil {
		return false
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return false
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxRPCBodyBytes)).Decode(respBody); err != nil {
		return false
	}
	return true
}

// RegisterRaftHandlers mounts the Raft RequestVote and AppendEntries JSON endpoints on mux.
func RegisterRaftHandlers(mux *http.ServeMux, handler raft.RPCHandler) {
	mux.HandleFunc("POST "+RequestVotePath, func(w http.ResponseWriter, r *http.Request) {
		var args raft.RequestVoteArgs
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRPCBodyBytes)).Decode(&args); err != nil {
			http.Error(w, "invalid RequestVote JSON", http.StatusBadRequest)
			return
		}
		var reply raft.RequestVoteReply
		handler.RequestVote(&args, &reply)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(&reply)
	})

	mux.HandleFunc("POST "+AppendEntriesPath, func(w http.ResponseWriter, r *http.Request) {
		var args raft.AppendEntriesArgs
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRPCBodyBytes)).Decode(&args); err != nil {
			http.Error(w, "invalid AppendEntries JSON", http.StatusBadRequest)
			return
		}
		var reply raft.AppendEntriesReply
		handler.AppendEntries(&args, &reply)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(&reply)
	})
}
