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

// SetLink enables or blocks directed traffic from -> to (asymmetric partition support).
func (n *SimNet) SetLink(from, to int, up bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	key := [2]int{from, to}
	if up {
		delete(n.blockedLinks, key)
	} else {
		n.blockedLinks[key] = true
	}
}

// Partition splits the cluster into isolated symmetric groups.
func (n *SimNet) Partition(groups [][]int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blockedLinks = make(map[[2]int]bool)
	groupOf := make(map[int]int)
	for gi, g := range groups {
		for _, id := range g {
			groupOf[id] = gi
		}
	}
	for a, ga := range groupOf {
		for b, gb := range groupOf {
			if a != b && ga != gb {
				n.blockedLinks[[2]int{a, b}] = true
			}
		}
	}
}

// Heal removes all link blocks and reconnects every registered node.
func (n *SimNet) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blockedLinks = make(map[[2]int]bool)
	for id := range n.handlers {
		n.connected[id] = true
	}
}

// SetDropProb sets the probability [0, 1] of dropping each RPC request or reply.
func (n *SimNet) SetDropProb(p float64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if p < 0 {
		p = 0
	}
	if p > 1 {
		p = 1
	}
	n.dropProb = p
}

// SetDelay configures uniform random one-way delay in [min, max].
func (n *SimNet) SetDelay(min, max time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if min < 0 {
		min = 0
	}
	if max < min {
		max = min
	}
	n.minDelay = min
	n.maxDelay = max
}

// Stats returns a snapshot copy of network RPC counters.
func (n *SimNet) Stats() NetworkStats {
	n.mu.Lock()
	defer n.mu.Unlock()
	cp := n.stats
	cp.ByPeerAppendEntries = make(map[int]int64, len(n.stats.ByPeerAppendEntries))
	for k, v := range n.stats.ByPeerAppendEntries {
		cp.ByPeerAppendEntries[k] = v
	}
	return cp
}

// ResetStats clears all RPC counters.
func (n *SimNet) ResetStats() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.stats = NetworkStats{
		ByPeerAppendEntries: make(map[int]int64),
	}
}

func (n *SimNet) routeLocked(from, to int) (handler raft.RPCHandler, ok bool, drop bool, delay time.Duration) {
	h, exists := n.handlers[to]
	if !exists || !n.connected[from] || !n.connected[to] {
		return nil, false, true, 0
	}
	if n.blockedLinks[[2]int{from, to}] {
		return nil, false, true, 0
	}
	if n.dropProb > 0 && n.rng.Float64() < n.dropProb {
		return nil, true, true, 0
	}
	if n.maxDelay > 0 {
		spread := n.maxDelay - n.minDelay
		if spread > 0 {
			delay = n.minDelay + time.Duration(n.rng.Int63n(int64(spread)+1))
		} else {
			delay = n.minDelay
		}
	}
	return h, true, false, delay
}

func (n *SimNet) replyAllowedLocked(from, to int) (drop bool, delay time.Duration) {
	if !n.connected[from] || !n.connected[to] || n.blockedLinks[[2]int{to, from}] {
		return true, 0
	}
	if n.dropProb > 0 && n.rng.Float64() < n.dropProb {
		return true, 0
	}
	if n.maxDelay > 0 {
		spread := n.maxDelay - n.minDelay
		if spread > 0 {
			delay = n.minDelay + time.Duration(n.rng.Int63n(int64(spread)+1))
		} else {
			delay = n.minDelay
		}
	}
	return false, delay
}

func sleepWithCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

type simClient struct {
	net  *SimNet
	from int
}

func (c *simClient) SendRequestVote(ctx context.Context, peer int, args *raft.RequestVoteArgs, reply *raft.RequestVoteReply) bool {
	c.net.mu.Lock()
	c.net.stats.RequestVoteSent++
	handler, exists, reqDrop, reqDelay := c.net.routeLocked(c.from, peer)
	if !exists || reqDrop {
		c.net.stats.RequestVoteDrop++
		c.net.mu.Unlock()
		return false
	}
	c.net.mu.Unlock()

	if !sleepWithCtx(ctx, reqDelay) {
		return false
	}

	reqCopy := *args
	var repCopy raft.RequestVoteReply
	handler.RequestVote(&reqCopy, &repCopy)

	c.net.mu.Lock()
	repDrop, repDelay := c.net.replyAllowedLocked(c.from, peer)
	if repDrop {
		c.net.stats.RequestVoteDrop++
		c.net.mu.Unlock()
		return false
	}
	c.net.mu.Unlock()

	if !sleepWithCtx(ctx, repDelay) {
		return false
	}

	*reply = repCopy
	c.net.mu.Lock()
	c.net.stats.RequestVoteOK++
	c.net.mu.Unlock()
	return true
}

func (c *simClient) SendAppendEntries(ctx context.Context, peer int, args *raft.AppendEntriesArgs, reply *raft.AppendEntriesReply) bool {
	c.net.mu.Lock()
	c.net.stats.AppendEntriesSent++
	c.net.stats.ByPeerAppendEntries[peer]++
	handler, exists, reqDrop, reqDelay := c.net.routeLocked(c.from, peer)
	if !exists || reqDrop {
		c.net.stats.AppendEntriesDrop++
		c.net.mu.Unlock()
		return false
	}
	c.net.mu.Unlock()

	if !sleepWithCtx(ctx, reqDelay) {
		return false
	}

	reqCopy := cloneAppendEntriesArgs(args)
	var repCopy raft.AppendEntriesReply
	handler.AppendEntries(&reqCopy, &repCopy)

	c.net.mu.Lock()
	repDrop, repDelay := c.net.replyAllowedLocked(c.from, peer)
	if repDrop {
		c.net.stats.AppendEntriesDrop++
		c.net.mu.Unlock()
		return false
	}
	c.net.mu.Unlock()

	if !sleepWithCtx(ctx, repDelay) {
		return false
	}

	*reply = repCopy
	c.net.mu.Lock()
	c.net.stats.AppendEntriesOK++
	c.net.mu.Unlock()
	return true
}

func cloneAppendEntriesArgs(src *raft.AppendEntriesArgs) raft.AppendEntriesArgs {
	cp := *src
	if src.Entries != nil {
		cp.Entries = make([]raft.LogEntry, len(src.Entries))
		for i, e := range src.Entries {
			ec := e
			if e.Command != nil {
				ec.Command = make([]byte, len(e.Command))
				copy(ec.Command, e.Command)
			}
			cp.Entries[i] = ec
		}
	}
	return cp
}
