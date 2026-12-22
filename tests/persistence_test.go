package tests

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"sync"
	"testing"
	"time"

	"raft-kv-store/pkg/raft"
	"raft-kv-store/pkg/transport"
)

type persistCluster struct {
	t         *testing.T
	n         int
	seed      int64
	net       *transport.SimNet
	nodes     []*raft.Raft
	persister []*raft.MemoryPersister
	applyCh   []chan raft.ApplyMsg
	peerIDs   []int

	mu      sync.Mutex
	applied []map[int][]byte
	done    chan struct{}
}

func newPersistCluster(t *testing.T, n int, seed int64) *persistCluster {
	t.Helper()
	net := transport.NewSimNet(seed)
	peerIDs := make([]int, n)
	for i := 0; i < n; i++ {
		peerIDs[i] = i
	}
	pc := &persistCluster{
		t:         t,
		n:         n,
		seed:      seed,
		net:       net,
		nodes:     make([]*raft.Raft, n),
		persister: make([]*raft.MemoryPersister, n),
		applyCh:   make([]chan raft.ApplyMsg, n),
		peerIDs:   peerIDs,
		applied:   make([]map[int][]byte, n),
		done:      make(chan struct{}),
	}
	for i := 0; i < n; i++ {
		pc.persister[i] = raft.NewMemoryPersister()
		pc.applied[i] = make(map[int][]byte)
		pc.startNode(i)
	}
	t.Cleanup(pc.shutdown)
	return pc
}

func (pc *persistCluster) startNode(id int) {
	ch := make(chan raft.ApplyMsg, 256)
	pc.applyCh[id] = ch
	go func(nodeID int, applyCh chan raft.ApplyMsg) {
		for {
			select {
			case <-pc.done:
				return
			case msg, ok := <-applyCh:
				if !ok {
					return
				}
				if !msg.CommandValid {
					continue
				}
				pc.mu.Lock()
				if prev, exists := pc.applied[nodeID][msg.CommandIndex]; exists {
					if !bytes.Equal(prev, msg.Command) {
						pc.mu.Unlock()
						pc.t.Errorf("SAFETY VIOLATION: node %d index %d applied %q then %q", nodeID, msg.CommandIndex, prev, msg.Command)
						continue
					}
				}
				// Cross-node agreement check at the same index.
				for other := 0; other < pc.n; other++ {
					if other == nodeID {
						continue
					}
					if prev, exists := pc.applied[other][msg.CommandIndex]; exists {
						if !bytes.Equal(prev, msg.Command) {
							pc.mu.Unlock()
							pc.t.Errorf("SAFETY VIOLATION: index %d node %d applied %q vs node %d applied %q", msg.CommandIndex, nodeID, msg.Command, other, prev)
							continue
						}
					}
				}
				cp := make([]byte, len(msg.Command))
				copy(cp, msg.Command)
				pc.applied[nodeID][msg.CommandIndex] = cp
				pc.mu.Unlock()
			}
		}
	}(id, ch)

	rf := raft.NewRaft(raft.Config{
		ID:        id,
		Peers:     pc.peerIDs,
		Transport: pc.net.Client(id),
		Persister: pc.persister[id],
		ApplyCh:   ch,
		RandSeed:  pc.seed + int64(id+1)*1301 + time.Now().UnixNano()%997,
	})
	pc.nodes[id] = rf
	pc.net.Register(id, rf)
}

func (pc *persistCluster) crashNode(id int) {
	rf := pc.nodes[id]
	if rf == nil {
		return
	}
	pc.net.Unregister(id)
	rf.Kill()
	pc.nodes[id] = nil
}

func (pc *persistCluster) shutdown() {
	select {
	case <-pc.done:
	default:
		close(pc.done)
	}
	for i := 0; i < pc.n; i++ {
		pc.crashNode(i)
	}
}

func (pc *persistCluster) countApplied(idx int, cmd []byte) int {
	pc.mu.Lock()
	defer pc.mu.Unlock()
	cnt := 0
	for i := 0; i < pc.n; i++ {
		if got, ok := pc.applied[i][idx]; ok && bytes.Equal(got, cmd) {
			cnt++
		}
	}
	return cnt
}

func (pc *persistCluster) submit(cmd []byte, expectedReplicas int, timeout time.Duration) (int, bool) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		leaderIdx := -1
		for i, rf := range pc.nodes {
			if rf == nil {
				continue
			}
			if _, isLeader := rf.GetState(); isLeader {
				leaderIdx = i
				break
			}
		}
		if leaderIdx == -1 {
			time.Sleep(25 * time.Millisecond)
			continue
		}
		rf := pc.nodes[leaderIdx]
		if rf == nil {
			continue
		}
		idx, _, ok := rf.Start(cmd)
		if !ok {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		waitEnd := time.Now().Add(2 * time.Second)
		for time.Now().Before(waitEnd) {
			if pc.countApplied(idx, cmd) >= expectedReplicas {
				return idx, true
			}
			time.Sleep(15 * time.Millisecond)
		}
	}
	return -1, false
}

func (pc *persistCluster) waitConverged(minLen int, timeout time.Duration) {
	pc.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		base := pc.nodes[0].LogSnapshot()
		if len(base) >= minLen {
			allMatch := true
			for i := 1; i < pc.n; i++ {
				snap := pc.nodes[i].LogSnapshot()
				if len(snap) != len(base) {
					allMatch = false
					break
				}
				for j := range base {
					if snap[j].Term != base[j].Term ||
						snap[j].Index != base[j].Index ||
						!bytes.Equal(snap[j].Command, base[j].Command) {
						allMatch = false
						break
					}
				}
				if !allMatch {
					break
				}
			}
			if allMatch {
				return
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	pc.t.Fatalf("logs did not converge (minLen=%d) within %v", minLen, timeout)
}

func TestPersistenceFilePersister(t *testing.T) {
	dir := t.TempDir()
	fp, err := raft.NewFilePersister(dir)
	if err != nil {
		t.Fatalf("NewFilePersister: %v", err)
	}

	// Missing file returns (nil, nil).
	data, err := fp.LoadState()
	if err != nil || data != nil {
		t.Fatalf("expected (nil, nil) for missing file, got (%v, %v)", data, err)
	}

	// Save & reload exact state.
	want := []byte(`{"term":7,"votedFor":3,"entries":[1,2,3]}`)
	if err := fp.SaveState(want); err != nil {
		t.Fatalf("SaveState: %v", err)
	}
	got, err := fp.LoadState()
	if err != nil {
		t.Fatalf("LoadState: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("LoadState = %q, want %q", got, want)
	}

	// Overwrite with newer state atomically.
	want2 := []byte("newer-state-payload-after-rename")
	if err := fp.SaveState(want2); err != nil {
		t.Fatalf("SaveState overwrite: %v", err)
	}
	got2, err := fp.LoadState()
	if err != nil || !bytes.Equal(got2, want2) {
		t.Fatalf("overwrite LoadState = (%q, %v), want %q", got2, err, want2)
	}

	// Flip a byte -> CRC32 mismatch detected.
	raw, err := os.ReadFile(fp.Path())
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	corrupted := append([]byte(nil), raw...)
	// Modify payload base64 area near the end (just before closing quote/brace).
	if len(corrupted) > 5 {
		corrupted[len(corrupted)-4] ^= 0x01
	}
	if err := os.WriteFile(fp.Path(), corrupted, 0o644); err != nil {
		t.Fatalf("WriteFile corrupt: %v", err)
	}
	if _, err := fp.LoadState(); !errors.Is(err, raft.ErrCorruptState) {
		t.Fatalf("expected ErrCorruptState on bit-flip, got %v", err)
	}

	// Truncate file -> corruption detected.
	if err := os.WriteFile(fp.Path(), raw[:len(raw)/2], 0o644); err != nil {
		t.Fatalf("WriteFile truncate: %v", err)
	}
	if _, err := fp.LoadState(); !errors.Is(err, raft.ErrCorruptState) {
		t.Fatalf("expected ErrCorruptState on truncation, got %v", err)
	}
}

func TestPersistenceCrashLeaderMidWrite(t *testing.T) {
	pc := newPersistCluster(t, 5, 2101)

	committed := make(map[int][]byte)
	for i := 1; i <= 10; i++ {
		cmd := []byte(fmt.Sprintf("before-%02d", i))
		idx, ok := pc.submit(cmd, 5, 5*time.Second)
		if !ok {
			t.Fatalf("failed to commit %q", cmd)
		}
		committed[idx] = cmd
	}

	// Find leader, append a few writes, and crash it immediately.
	leader := -1
	for i, rf := range pc.nodes {
		if _, isLeader := rf.GetState(); isLeader {
			leader = i
			break
		}
	}
	if leader == -1 {
		t.Fatalf("no leader found")
	}
	oldTerm, _ := pc.nodes[leader].GetState()

	// Fire a write that may or may not commit before crash.
	pc.nodes[leader].Start([]byte("mid-flight-1"))
	pc.nodes[leader].Start([]byte("mid-flight-2"))
	pc.crashNode(leader)

	// Remaining 4 nodes must elect a new leader and keep committing.
	for i := 1; i <= 10; i++ {
		cmd := []byte(fmt.Sprintf("after-%02d", i))
		idx, ok := pc.submit(cmd, 4, 6*time.Second)
		if !ok {
			t.Fatalf("failed to commit %q after leader crash", cmd)
		}
		committed[idx] = cmd
	}

	// Restart crashed leader from its durable MemoryPersister state.
	pc.startNode(leader)
	restartedTerm, _ := pc.nodes[leader].GetState()
	if restartedTerm < oldTerm {
		t.Fatalf("restarted node lost term: got %d, had %d", restartedTerm, oldTerm)
	}

	pc.waitConverged(len(committed)+1, 5*time.Second)

	// Verify every acknowledged write survived on every node.
	snap := pc.nodes[leader].LogSnapshot()
	for idx, want := range committed {
		if idx >= len(snap) || !bytes.Equal(snap[idx].Command, want) {
			t.Fatalf("lost acknowledged write at idx %d: want %q", idx, want)
		}
	}
}

func TestPersistenceFigure8(t *testing.T) {
	pc := newPersistCluster(t, 5, 2202)
	rng := rand.New(rand.NewSource(2202))

	// First commit a baseline entry.
	if _, ok := pc.submit([]byte("fig8-init"), 5, 5*time.Second); !ok {
		t.Fatalf("failed to commit baseline entry")
	}

	// Repeatedly submit commands while crashing/restarting random nodes
	// to provoke rapid term changes and partial replication (Figure 8 scenario).
	for iter := 0; iter < 15; iter++ {
		for k := 0; k < 3; k++ {
			for i := 0; i < pc.n; i++ {
				if pc.nodes[i] != nil {
					pc.nodes[i].Start([]byte(fmt.Sprintf("fig8-%d-%d", iter, k)))
				}
			}
		}

		// Crash up to 2 random nodes (leaving quorum of 3 alive).
		perm := rng.Perm(pc.n)
		crashed := perm[:2]
		time.Sleep(time.Duration(rng.Intn(80)) * time.Millisecond)
		for _, id := range crashed {
			pc.crashNode(id)
		}
		time.Sleep(time.Duration(40+rng.Intn(120)) * time.Millisecond)
		for _, id := range crashed {
			pc.startNode(id)
		}
	}

	// After chaos settles, cluster must elect a leader, commit a fresh entry,
	// and converge identically with zero safety violations (checked in apply goroutines).
	finalIdx, ok := pc.submit([]byte("fig8-final"), 5, 8*time.Second)
	if !ok {
		t.Fatalf("failed to commit fig8-final after Figure 8 stress")
	}
	pc.waitConverged(finalIdx+1, 5*time.Second)
}

func TestPersistenceUnreliableNetworkWithCrashes(t *testing.T) {
	pc := newPersistCluster(t, 5, 2303)
	pc.net.SetDropProb(0.15)
	pc.net.SetDelay(0, 25*time.Millisecond)

	rng := rand.New(rand.NewSource(2303))
	committed := make(map[int][]byte)

	for i := 1; i <= 20; i++ {
		// Periodically crash and restart a random node under lossy/reordered network.
		if i%5 == 0 {
			victim := rng.Intn(pc.n)
			pc.crashNode(victim)
			time.Sleep(150 * time.Millisecond)
			pc.startNode(victim)
		}
		cmd := []byte(fmt.Sprintf("unrel-%02d", i))
		idx, ok := pc.submit(cmd, 3, 12*time.Second)
		if !ok {
			t.Fatalf("failed to commit %q under unreliable network", cmd)
		}
		committed[idx] = cmd
	}

	// Heal network and verify full convergence + zero lost acknowledged writes.
	pc.net.SetDropProb(0)
	pc.net.SetDelay(0, 0)
	pc.net.Heal()

	finalIdx, ok := pc.submit([]byte("unrel-final"), 5, 8*time.Second)
	if !ok {
		t.Fatalf("failed to commit final entry after healing")
	}
	pc.waitConverged(finalIdx+1, 6*time.Second)

	snap := pc.nodes[0].LogSnapshot()
	for idx, want := range committed {
		if idx >= len(snap) || !bytes.Equal(snap[idx].Command, want) {
			t.Fatalf("lost acknowledged write at idx %d: want %q", idx, want)
		}
	}
}
