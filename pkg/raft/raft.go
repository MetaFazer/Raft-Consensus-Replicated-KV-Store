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

// NewRaft creates and starts a Raft node, restoring persisted state if present.
func NewRaft(cfg Config) *Raft {
	seen := make(map[int]bool, len(cfg.Peers)+1)
	seen[cfg.ID] = true
	otherPeers := make([]int, 0, len(cfg.Peers))
	for _, p := range cfg.Peers {
		if !seen[p] {
			seen[p] = true
			otherPeers = append(otherPeers, p)
		}
	}

	persister := cfg.Persister
	if persister == nil {
		persister = NewMemoryPersister()
	}

	seed := cfg.RandSeed
	if seed == 0 {
		seed = time.Now().UnixNano() ^ int64(cfg.ID)*1_000_003
	}

	ctx, cancel := context.WithCancel(context.Background())
	rf := &Raft{
		id:                cfg.ID,
		peers:             otherPeers,
		allPeers:          len(otherPeers) + 1,
		transport:         cfg.Transport,
		persister:         persister,
		applyCh:           cfg.ApplyCh,
		disableFastBackup: cfg.DisableFastBackup,
		votedFor:          -1,
		leaderID:          -1,
		state:             Follower,
		log:               []LogEntry{{Term: 0, Index: 0}},
		replicateCh:       make(chan struct{}, 1),
		rng:               rand.New(rand.NewSource(seed)),
		ctx:               ctx,
		cancel:            cancel,
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.readPersist()
	rf.resetElectionTimerLocked()

	rf.wg.Add(2)
	go rf.ticker()
	go rf.applier()

	return rf
}

func (rf *Raft) readPersist() {
	data, err := rf.persister.LoadState()
	if err != nil {
		log.Printf("raft S=%d: failed to load persisted state: %v", rf.id, err)
		return
	}
	if len(data) == 0 {
		return
	}
	state, err := decodePersistentState(data)
	if err != nil {
		log.Printf("raft S=%d: failed to decode persisted state: %v", rf.id, err)
		return
	}
	rf.currentTerm = state.CurrentTerm
	rf.votedFor = state.VotedFor
	if len(state.Log) > 0 {
		rf.log = state.Log
	}
	debugLog(rf.currentTerm, rf.id, rf.state.String(), "restored state (votedFor=%d, logLen=%d)", rf.votedFor, len(rf.log))
}

func (rf *Raft) snapshotPersistLocked() pendingPersist {
	rf.persistSeq++
	logCopy := make([]LogEntry, len(rf.log))
	for i, e := range rf.log {
		logCopy[i] = cloneEntry(e)
	}
	data, err := encodePersistentState(PersistentState{
		CurrentTerm: rf.currentTerm,
		VotedFor:    rf.votedFor,
		Log:         logCopy,
	})
	if err != nil {
		log.Printf("raft S=%d: encode persistent state failed: %v", rf.id, err)
		return pendingPersist{}
	}
	return pendingPersist{
		needed: true,
		seq:    rf.persistSeq,
		data:   data,
	}
}

// flushPersist writes the encoded state to durable storage outside rf.mu,
// serializing writes by monotonic sequence number so stale states never overwrite newer ones.
func (rf *Raft) flushPersist(p pendingPersist) {
	if !p.needed {
		return
	}
	rf.persistMu.Lock()
	defer rf.persistMu.Unlock()
	if p.seq <= rf.lastPersistedSeq {
		return
	}
	if err := rf.persister.SaveState(p.data); err != nil {
		log.Printf("raft S=%d: persist SaveState failed: %v", rf.id, err)
		return
	}
	rf.lastPersistedSeq = p.seq
}

// GetState returns the node's current term and whether it believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == Leader
}

// LeaderID returns the last known leader ID, or -1 if unknown.
func (rf *Raft) LeaderID() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.leaderID
}

// Role returns the node's current Raft role.
func (rf *Raft) Role() State {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.state
}

// CommitIndex returns the node's current commit index.
func (rf *Raft) CommitIndex() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.commitIndex
}

// LastApplied returns the index of the highest log entry sent to applyCh.
func (rf *Raft) LastApplied() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.lastApplied
}

// LogLen returns the total number of entries in the log (including sentinel at 0).
func (rf *Raft) LogLen() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return len(rf.log)
}

// LogSnapshot returns a deep copy of the node's log for inspection and tests.
func (rf *Raft) LogSnapshot() []LogEntry {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	out := make([]LogEntry, len(rf.log))
	for i, e := range rf.log {
		out[i] = cloneEntry(e)
	}
	return out
}

// Start begins agreement on a new log entry if this node is the leader.
// It persists the appended entry before replicating or returning.
func (rf *Raft) Start(command []byte) (int, int, bool) {
	rf.mu.Lock()
	if rf.killed() || rf.state != Leader {
		rf.mu.Unlock()
		return -1, -1, false
	}

	idx := len(rf.log)
	term := rf.currentTerm
	cmdCopy := make([]byte, len(command))
	copy(cmdCopy, command)
	rf.log = append(rf.log, LogEntry{
		Term:    term,
		Index:   idx,
		Command: cmdCopy,
	})
	pending := rf.snapshotPersistLocked()
	isSingle := rf.allPeers == 1
	debugLog(term, rf.id, rf.state.String(), "Start appended idx=%d (%d bytes)", idx, len(cmdCopy))
	rf.mu.Unlock()

	// Persist before replicating or committing.
	rf.flushPersist(pending)

	if isSingle {
		rf.mu.Lock()
		if !rf.killed() && rf.state == Leader && rf.currentTerm == term {
			rf.advanceCommitIndexLocked()
		}
		rf.mu.Unlock()
	} else {
		rf.triggerReplication()
	}
	return idx, term, true
}

// Kill stops the node's background goroutines and marks it inactive.
func (rf *Raft) Kill() {
	if rf.dead.CompareAndSwap(false, true) {
		rf.cancel()
		rf.mu.Lock()
		rf.applyCond.Broadcast()
		rf.mu.Unlock()
	}
	rf.wg.Wait()
}

func (rf *Raft) killed() bool {
	return rf.dead.Load()
}

func (rf *Raft) triggerReplication() {
	select {
	case rf.replicateCh <- struct{}{}:
	default:
	}
}

func cloneEntry(e LogEntry) LogEntry {
	cp := e
	if e.Command != nil {
		cp.Command = make([]byte, len(e.Command))
		copy(cp.Command, e.Command)
	}
	return cp
}

func (rf *Raft) lastLogLocked() (index int, term int) {
	last := rf.log[len(rf.log)-1]
	return last.Index, last.Term
}

func (rf *Raft) resetElectionTimerLocked() {
	rf.electionReset = time.Now()
	spread := int64(ElectionTimeoutMax - ElectionTimeoutMin)
	rf.electionTimeout = ElectionTimeoutMin + time.Duration(rf.rng.Int63n(spread+1))
}

func (rf *Raft) stepDownLocked(term int) bool {
	wasLeader := rf.state == Leader
	changed := false
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
		rf.leaderID = -1
		changed = true
	}
	rf.state = Follower
	// Prevent a deposed leader whose election timer expired while isolated
	// from immediately starting a disruptive election on the next ticker tick.
	if wasLeader {
		rf.resetElectionTimerLocked()
	}
	return changed
}

// isCandidateUpToDateLocked checks the Figure 2 election restriction:
// candidate's log is at least as up-to-date as receiver's log.
func (rf *Raft) isCandidateUpToDateLocked(lastLogIndex, lastLogTerm int) bool {
	localIdx, localTerm := rf.lastLogLocked()
	if lastLogTerm != localTerm {
		return lastLogTerm > localTerm
	}
	return lastLogIndex >= localIdx
}

// RequestVote handles incoming RequestVote RPCs (Figure 2), persisting any
// change to currentTerm or votedFor before returning the reply.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	var pending pendingPersist

	rf.mu.Lock()
	reply.VoteGranted = false
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		rf.mu.Unlock()
		return
	}

	dirty := false
	if args.Term > rf.currentTerm {
		dirty = rf.stepDownLocked(args.Term) || dirty
	}

	reply.Term = rf.currentTerm
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateID) &&
		rf.isCandidateUpToDateLocked(args.LastLogIndex, args.LastLogTerm) {
		if rf.votedFor != args.CandidateID {
			rf.votedFor = args.CandidateID
			dirty = true
		}
		rf.resetElectionTimerLocked()
		reply.VoteGranted = true
		debugLog(rf.currentTerm, rf.id, rf.state.String(), "granted vote to S=%d", args.CandidateID)
	}
	if dirty {
		pending = rf.snapshotPersistLocked()
	}
	rf.mu.Unlock()

	rf.flushPersist(pending)
}
