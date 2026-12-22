package transport

import (
	"context"
	"math/rand"
	"sync"
	"time"

	"raft-kv-store/pkg/raft"
)

// NetworkStats records RPC counts observed by SimNet for assertions and benchmarks.
type NetworkStats struct {
	RequestVoteSent     int64
	AppendEntriesSent   int64
	RequestVoteDrop     int64
	AppendEntriesDrop   int64
	RequestVoteOK       int64
	AppendEntriesOK     int64
	ByPeerAppendEntries map[int]int64
}

// SimNet is a deterministic, fault-injecting in-memory network implementing
// raft.Transport for repeatable testing and linearizability verification.
type SimNet struct {
	mu           sync.Mutex
	handlers     map[int]raft.RPCHandler
	connected    map[int]bool
	blockedLinks map[[2]int]bool // [from, to] -> blocked
	dropProb     float64
	minDelay     time.Duration
	maxDelay     time.Duration
	rng          *rand.Rand
	stats        NetworkStats
}

// NewSimNet constructs a SimNet driven by a deterministic random seed.
func NewSimNet(seed int64) *SimNet {
	return &SimNet{
		handlers:     make(map[int]raft.RPCHandler),
		connected:    make(map[int]bool),
		blockedLinks: make(map[[2]int]bool),
		rng:          rand.New(rand.NewSource(seed)),
		stats: NetworkStats{
			ByPeerAppendEntries: make(map[int]int64),
		},
	}
}

// Register binds a node ID to its RPCHandler and marks it connected.
func (n *SimNet) Register(id int, handler raft.RPCHandler) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.handlers[id] = handler
	n.connected[id] = true
}

// Unregister removes a node's handler (simulating process stop/crash).
func (n *SimNet) Unregister(id int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.handlers, id)
	n.connected[id] = false
}

// Client returns a raft.Transport bound to source node id.
func (n *SimNet) Client(fromID int) raft.Transport {
	return &simClient{net: n, from: fromID}
}

// SetConnected connects or disconnects a node from all peers.
func (n *SimNet) SetConnected(id int, up bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.connected[id] = up
}

// Disconnect isolates node id from the network.
func (n *SimNet) Disconnect(id int) { n.SetConnected(id, false) }

// Reconnect restores node id's connectivity.
func (n *SimNet) Reconnect(id int) { n.SetConnected(id, true) }
