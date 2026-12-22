package raft

import (
	"context"
	"log"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// State represents the role of a Raft node.
type State int

const (
	Follower State = iota
	Candidate
	Leader
)

func (s State) String() string {
	switch s {
	case Follower:
		return "FOLLOWER"
	case Candidate:
		return "CANDIDATE"
	case Leader:
		return "LEADER"
	default:
		return "UNKNOWN"
	}
}

// Timing parameters tuned for fast failover (<1s) and modest heartbeat rate
// (~11–12 heartbeats/sec per peer).
const (
	HeartbeatInterval  = 85 * time.Millisecond
	ElectionTimeoutMin = 300 * time.Millisecond
	ElectionTimeoutMax = 500 * time.Millisecond
	RPCTimeout         = 250 * time.Millisecond
)

// Config specifies construction parameters for a Raft node.
type Config struct {
	ID                int
	Peers             []int // All peer IDs in the cluster (duplicates and self handled)
	Transport         Transport
	Persister         Persister // Defaults to MemoryPersister when nil
	ApplyCh           chan ApplyMsg
	RandSeed          int64 // Optional seed for deterministic election timeouts (0 uses time-mixed seed)
	DisableFastBackup bool  // Optional flag for benchmarking naive decrement-by-1 backup
}

// pendingPersist holds an encoded snapshot of persistent state tagged with a
// monotonic sequence number so disk fsync runs outside rf.mu without reordering.
type pendingPersist struct {
	needed bool
	seq    uint64
	data   []byte
}

// Raft implements a single consensus node following Figure 2 of the Raft paper.
type Raft struct {
	mu                sync.Mutex
	persistMu         sync.Mutex
	id                int
	peers             []int // All other peer IDs (excludes self)
	allPeers          int   // Total cluster size (including self)
	transport         Transport
	persister         Persister
	applyCh           chan ApplyMsg
	disableFastBackup bool

	// Persistent state on all servers (persisted before replying or acting).
	currentTerm      int
	votedFor         int
	log              []LogEntry // 1-indexed; log[0] is sentinel {Term: 0, Index: 0}
	persistSeq       uint64
	lastPersistedSeq uint64

	// Volatile state on all servers.
	commitIndex int
	lastApplied int
	state       State
	leaderID    int

	// Volatile state on leaders (reinitialized after election).
	nextIndex  map[int]int
	matchIndex map[int]int

	// Election, replication & applier coordination.
	electionReset   time.Time
	electionTimeout time.Duration
	replicateCh     chan struct{}
	applyCond       *sync.Cond
	rng             *rand.Rand
	dead            atomic.Bool
	ctx             context.Context
	cancel          context.CancelFunc
	wg              sync.WaitGroup
}
