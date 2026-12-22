package kv

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// ErrClientTimeout is returned when a KVClient operation exceeds its context deadline.
var ErrClientTimeout = errors.New("kv: request timed out")

// CallFunc invokes a single KV RPC against the target serverID.
// Returns (result, true) if a reply was received, or (zero, false) on transport error.
type CallFunc func(ctx context.Context, serverID int, cmd Command) (OpResult, bool)

// KVClient issues linearizable, deduplicated Get/Put/Delete requests against a
// Raft-backed KV cluster with automatic leader-hint redirects and retries.
type KVClient struct {
	mu       sync.Mutex
	clientID int64
	seqNum   int64
	servers  []int
	serverOK map[int]bool
	leaderID int
	call     CallFunc
}

var fallbackClientSeq atomic.Int64

func randomClientID() int64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err == nil {
		id := int64(binary.LittleEndian.Uint64(b[:]) & 0x7fffffffffffffff)
		if id != 0 {
			return id
		}
	}
	return fallbackClientSeq.Add(1)
}

// NewKVClient creates a client with a unique ClientID and monotonic SeqNum counter.
func NewKVClient(servers []int, call CallFunc) *KVClient {
	cp := make([]int, len(servers))
	copy(cp, servers)
	valid := make(map[int]bool, len(cp))
	for _, s := range cp {
		valid[s] = true
	}
	leader := -1
	if len(cp) > 0 {
		leader = cp[0]
	}
	return &KVClient{
		clientID: randomClientID(),
		servers:  cp,
		serverOK: valid,
		leaderID: leader,
		call:     call,
	}
}

// ClientID returns this client's unique identifier.
func (c *KVClient) ClientID() int64 { return c.clientID }

func (c *KVClient) nextSeq() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seqNum++
	return c.seqNum
}

func (c *KVClient) currentLeader() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.leaderID
}

func (c *KVClient) setLeader(id int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.serverOK[id] {
		c.leaderID = id
	}
}

func (c *KVClient) nextServer(after int) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.servers) == 0 {
		return -1
	}
	for i, id := range c.servers {
		if id == after {
			next := c.servers[(i+1)%len(c.servers)]
			c.leaderID = next
			return next
		}
	}
	c.leaderID = c.servers[0]
	return c.leaderID
}

// Execute submits cmd with automatic leader-hint following and bounded backoff
// retries until committed or ctx is canceled.
func (c *KVClient) Execute(ctx context.Context, cmd Command) (OpResult, error) {
	if cmd.ClientID == 0 {
		cmd.ClientID = c.clientID
	}
	if cmd.SeqNum == 0 {
		cmd.SeqNum = c.nextSeq()
	}

	target := c.currentLeader()
	backoff := 15 * time.Millisecond
	const maxBackoff = 120 * time.Millisecond

	for {
		if err := ctx.Err(); err != nil {
			return OpResult{}, ErrClientTimeout
		}

		res, ok := c.call(ctx, target, cmd)
		if ok {
			switch res.Err {
			case ErrOK, ErrNotFound:
				c.setLeader(target)
				return res, nil
			case ErrWrongLeader:
				if c.serverOK[res.LeaderHint] && res.LeaderHint != target {
					c.setLeader(res.LeaderHint)
					target = res.LeaderHint
					continue
				}
				target = c.nextServer(target)
			case ErrTimeout, ErrShutdown:
				if c.serverOK[res.LeaderHint] && res.LeaderHint != target {
					c.setLeader(res.LeaderHint)
					target = res.LeaderHint
				} else {
					target = c.nextServer(target)
				}
			default:
				target = c.nextServer(target)
			}
		} else {
			target = c.nextServer(target)
		}

		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return OpResult{}, ErrClientTimeout
		case <-timer.C:
		}
		if backoff < maxBackoff {
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
	}
}

// Get retrieves key using a linearizable read routed through Raft.
func (c *KVClient) Get(ctx context.Context, key string) (string, bool, error) {
	res, err := c.Execute(ctx, Command{Type: OpGet, Key: key})
	if err != nil {
		return "", false, err
	}
	if res.Err == ErrNotFound {
		return "", false, nil
	}
	return res.Value, true, nil
}

// Put stores key=value with at-most-once deduplication semantics.
func (c *KVClient) Put(ctx context.Context, key, value string) error {
	_, err := c.Execute(ctx, Command{Type: OpPut, Key: key, Value: value})
	return err
}

// Delete removes key with at-most-once deduplication semantics.
func (c *KVClient) Delete(ctx context.Context, key string) error {
	_, err := c.Execute(ctx, Command{Type: OpDelete, Key: key})
	return err
}
