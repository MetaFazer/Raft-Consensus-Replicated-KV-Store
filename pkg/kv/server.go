package kv

import (
	"context"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"raft-kv-store/pkg/raft"
)

const (
	// DefaultRequestTimeout bounds how long a leader waits for Raft commit
	// before telling the client to retry (handles silent partitions).
	DefaultRequestTimeout = 1500 * time.Millisecond
	recentAppliedWindow   = 256
)

type waiter struct {
	term int
	ch   chan OpResult
}

type appliedRecord struct {
	term int
	res  OpResult
}

// KVServer wraps a Raft consensus node and exposes linearizable Get/Put/Delete
// operations by routing every request (including reads) through the Raft log.
//
// Tradeoff note: routing Get through Raft guarantees linearizable reads without
// clock assumptions or lease renewals, at the cost of one consensus round-trip
// per read (compared to ReadIndex or leader leases).
type KVServer struct {
	mu             sync.Mutex
	id             int
	rf             *raft.Raft
	applyCh        chan raft.ApplyMsg
	sm             *StateMachine
	waiters        map[int]waiter
	lastAppliedIdx int
	recent         map[int]appliedRecord

	dead atomic.Bool
	done chan struct{}
	wg   sync.WaitGroup
}

// NewKVServer attaches a linearizable KV server to a new Raft node configured
// by cfg (cfg.ApplyCh is allocated internally if nil).
func NewKVServer(cfg raft.Config) *KVServer {
	applyCh := cfg.ApplyCh
	if applyCh == nil {
		applyCh = make(chan raft.ApplyMsg, 512)
		cfg.ApplyCh = applyCh
	}
	rf := raft.NewRaft(cfg)

	s := &KVServer{
		id:      cfg.ID,
		rf:      rf,
		applyCh: applyCh,
		sm:      NewStateMachine(),
		waiters: make(map[int]waiter),
		recent:  make(map[int]appliedRecord),
		done:    make(chan struct{}),
	}
	s.wg.Add(1)
	go s.applyLoop()
	return s
}

// ID returns the server's node ID.
func (s *KVServer) ID() int { return s.id }

// Raft returns the underlying Raft node for status inspection and transport registration.
func (s *KVServer) Raft() *raft.Raft { return s.rf }

// StateSnapshot returns a copy of the committed KV state machine map.
func (s *KVServer) StateSnapshot() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sm.Snapshot()
}

// Close stops the KV server and its underlying Raft node cleanly.
func (s *KVServer) Close() {
	if s.dead.CompareAndSwap(false, true) {
		close(s.done)
	}
	s.rf.Kill()
	s.wg.Wait()

	s.mu.Lock()
	for idx, w := range s.waiters {
		select {
		case w.ch <- OpResult{Err: ErrShutdown, LeaderHint: -1}:
		default:
		}
		delete(s.waiters, idx)
	}
	s.mu.Unlock()
}

func (s *KVServer) applyLoop() {
	defer s.wg.Done()
	for {
		select {
		case <-s.done:
			return
		case msg, ok := <-s.applyCh:
			if !ok {
				return
			}
			if !msg.CommandValid {
				continue
			}
			cmd, err := DecodeCommand(msg.Command)
			if err != nil {
				log.Printf("kv S=%d: decode command at idx %d failed: %v", s.id, msg.CommandIndex, err)
				continue
			}

			s.mu.Lock()
			res := s.sm.Apply(cmd)
			s.lastAppliedIdx = msg.CommandIndex
			s.recent[msg.CommandIndex] = appliedRecord{term: msg.CommandTerm, res: res}
			// Keep bounded recent window so fast Start()->Apply() races resolve cleanly.
			if old := msg.CommandIndex - recentAppliedWindow; old > 0 {
				delete(s.recent, old)
			}

			if w, exists := s.waiters[msg.CommandIndex]; exists {
				delete(s.waiters, msg.CommandIndex)
				if w.term == msg.CommandTerm {
					select {
					case w.ch <- res:
					default:
					}
				} else {
					// Leadership changed and a different command committed at this index.
					select {
					case w.ch <- OpResult{Err: ErrWrongLeader, LeaderHint: s.rf.LeaderID()}:
					default:
					}
				}
			}
			s.mu.Unlock()
		}
	}
}

// Execute proposes cmd through Raft and waits until committed, leadership is lost,
// or ctx expires.
func (s *KVServer) Execute(ctx context.Context, cmd Command) OpResult {
	if s.dead.Load() {
		return OpResult{Err: ErrShutdown, LeaderHint: -1}
	}
	payload, err := EncodeCommand(cmd)
	if err != nil {
		return OpResult{Err: ErrTimeout, LeaderHint: s.rf.LeaderID()}
	}

	idx, term, isLeader := s.rf.Start(payload)
	if !isLeader {
		return OpResult{Err: ErrWrongLeader, LeaderHint: s.rf.LeaderID()}
	}

	ch := make(chan OpResult, 1)
	s.mu.Lock()
	if s.dead.Load() {
		s.mu.Unlock()
		return OpResult{Err: ErrShutdown, LeaderHint: -1}
	}
	// Guard against the entry applying before we registered our waiter.
	if idx <= s.lastAppliedIdx {
		if rec, ok := s.recent[idx]; ok {
			s.mu.Unlock()
			if rec.term == term {
				return rec.res
			}
			return OpResult{Err: ErrWrongLeader, LeaderHint: s.rf.LeaderID()}
		}
		s.mu.Unlock()
		return OpResult{Err: ErrTimeout, LeaderHint: s.rf.LeaderID()}
	}
	s.waiters[idx] = waiter{term: term, ch: ch}
	s.mu.Unlock()

	cleanup := func() {
		s.mu.Lock()
		if cur, ok := s.waiters[idx]; ok && cur.ch == ch {
			delete(s.waiters, idx)
		}
		s.mu.Unlock()
	}

	timer := time.NewTimer(DefaultRequestTimeout)
	defer timer.Stop()

	select {
	case res := <-ch:
		return res
	case <-ctx.Done():
		cleanup()
		return OpResult{Err: ErrTimeout, LeaderHint: s.rf.LeaderID()}
	case <-timer.C:
		cleanup()
		return OpResult{Err: ErrTimeout, LeaderHint: s.rf.LeaderID()}
	case <-s.done:
		cleanup()
		return OpResult{Err: ErrShutdown, LeaderHint: -1}
	}
}
