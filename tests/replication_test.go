package tests

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
	"time"
)

type logCollector struct {
	mu      sync.Mutex
	applied []map[int][]byte // nodeID -> index -> command
}

func newLogCollector(tc *testCluster) *logCollector {
	lc := &logCollector{
		applied: make([]map[int][]byte, tc.n),
	}
	for i := 0; i < tc.n; i++ {
		lc.applied[i] = make(map[int][]byte)
		id := i
		ch := tc.applyCh[i]
		go func() {
			for msg := range ch {
				if !msg.CommandValid {
					continue
				}
				lc.mu.Lock()
				if prev, ok := lc.applied[id][msg.CommandIndex]; ok {
					if !bytes.Equal(prev, msg.Command) {
						lc.mu.Unlock()
						tc.t.Errorf("node %d applied conflicting command at idx %d: %q vs %q", id, msg.CommandIndex, prev, msg.Command)
						continue
					}
				}
				cp := make([]byte, len(msg.Command))
				copy(cp, msg.Command)
				lc.applied[id][msg.CommandIndex] = cp
				lc.mu.Unlock()
			}
		}()
	}
	return lc
}

func (lc *logCollector) countCommitted(idx int, cmd []byte) int {
	lc.mu.Lock()
	defer lc.mu.Unlock()
	cnt := 0
	for _, m := range lc.applied {
		if got, ok := m[idx]; ok && bytes.Equal(got, cmd) {
			cnt++
		}
	}
	return cnt
}

func (lc *logCollector) hasEntry(nodeID, idx int) ([]byte, bool) {
	lc.mu.Lock()
	defer lc.mu.Unlock()
	b, ok := lc.applied[nodeID][idx]
	return b, ok
}

func (lc *logCollector) maxIndex(nodeID int) int {
	lc.mu.Lock()
	defer lc.mu.Unlock()
	best := 0
	for idx := range lc.applied[nodeID] {
		if idx > best {
			best = idx
		}
	}
	return best
}

func submitAndWait(t *testing.T, tc *testCluster, lc *logCollector, cmd []byte, expectedReplicas int, timeout time.Duration) int {
	t.Helper()
	return submitAndWaitOn(t, tc, lc, tc.peerIDs, cmd, expectedReplicas, timeout)
}

func submitAndWaitOn(t *testing.T, tc *testCluster, lc *logCollector, candidates []int, cmd []byte, expectedReplicas int, timeout time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var idx int
		var ok bool
		for _, id := range candidates {
			rf := tc.nodes[id]
			if rf == nil {
				continue
			}
			var term int
			idx, term, ok = rf.Start(cmd)
			_ = term
			if ok {
				break
			}
		}
		if ok {
			waitEnd := time.Now().Add(2 * time.Second)
			for time.Now().Before(waitEnd) {
				if lc.countCommitted(idx, cmd) >= expectedReplicas {
					return idx
				}
				time.Sleep(15 * time.Millisecond)
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("failed to commit %q on %d replicas within %v", cmd, expectedReplicas, timeout)
	return -1
}

func waitLogsIdentical(t *testing.T, tc *testCluster, minLen int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		base := tc.nodes[0].LogSnapshot()
		if len(base) >= minLen {
			allMatch := true
			for i := 1; i < tc.n; i++ {
				snap := tc.nodes[i].LogSnapshot()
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
	for i := 0; i < tc.n; i++ {
		t.Logf("node %d logLen=%d commitIdx=%d", i, tc.nodes[i].LogLen(), tc.nodes[i].CommitIndex())
	}
	t.Fatalf("logs did not converge identically (minLen=%d) within %v", minLen, timeout)
}

func TestReplicationBasicAgreement(t *testing.T) {
	tc := newTestCluster(t, 5, 1101)
	lc := newLogCollector(tc)
	tc.checkOneLeader(3 * time.Second)

	for i := 1; i <= 20; i++ {
		cmd := []byte(fmt.Sprintf("cmd-%02d", i))
		idx := submitAndWait(t, tc, lc, cmd, 5, 5*time.Second)
		if idx != i {
			t.Fatalf("expected index %d for %q, got %d", i, cmd, idx)
		}
	}
	waitLogsIdentical(t, tc, 21, 3*time.Second)
}

func TestReplicationPartitionedFollowerCatchesUp(t *testing.T) {
	tc := newTestCluster(t, 5, 1202)
	lc := newLogCollector(tc)
	leader, _ := tc.checkOneLeader(3 * time.Second)

	// Pick a follower and disconnect it.
	victim := (leader + 1) % tc.n
	tc.net.Disconnect(victim)

	for i := 1; i <= 15; i++ {
		cmd := []byte(fmt.Sprintf("write-%02d", i))
		submitAndWait(t, tc, lc, cmd, 4, 5*time.Second)
	}

	if got := lc.maxIndex(victim); got != 0 {
		t.Fatalf("disconnected follower applied entries up to %d", got)
	}

	tc.net.Reconnect(victim)
	waitLogsIdentical(t, tc, 16, 4*time.Second)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if lc.maxIndex(victim) == 15 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("reconnected follower maxApplied=%d, want 15", lc.maxIndex(victim))
}

func TestReplicationConflictOverwrite(t *testing.T) {
	tc := newTestCluster(t, 5, 1303)
	lc := newLogCollector(tc)
	oldLeader, _ := tc.checkOneLeader(3 * time.Second)

	// Commit 2 baseline entries across all nodes.
	submitAndWait(t, tc, lc, []byte("base-1"), 5, 4*time.Second)
	submitAndWait(t, tc, lc, []byte("base-2"), 5, 4*time.Second)

	// Isolate oldLeader alone so it accepts uncommitted conflicting entries.
	minority := []int{oldLeader}
	majority := make([]int, 0, 4)
	for i := 0; i < 5; i++ {
		if i != oldLeader {
			majority = append(majority, i)
		}
	}
	tc.net.Partition([][]int{minority, majority})

	for i := 1; i <= 5; i++ {
		idx, _, ok := tc.nodes[oldLeader].Start([]byte(fmt.Sprintf("stale-%d", i)))
		if !ok {
			t.Fatalf("expected isolated oldLeader %d to accept Start before stepping down", oldLeader)
		}
		if idx != 2+i {
			t.Fatalf("expected stale idx %d, got %d", 2+i, idx)
		}
	}

	// Wait for majority to elect a new leader and commit 6 different entries.
	time.Sleep(600 * time.Millisecond)
	for i := 1; i <= 6; i++ {
		cmd := []byte(fmt.Sprintf("real-%d", i))
		submitAndWaitOn(t, tc, lc, majority, cmd, 4, 5*time.Second)
	}

	// Confirm oldLeader never committed its stale entries.
	if max := lc.maxIndex(oldLeader); max > 2 {
		t.Fatalf("isolated old leader committed stale entry up to %d", max)
	}

	// Heal partition -> oldLeader must overwrite stale suffix and match majority.
	tc.net.Heal()
	waitLogsIdentical(t, tc, 9, 4*time.Second)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if lc.maxIndex(oldLeader) == 8 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if lc.maxIndex(oldLeader) != 8 {
		t.Fatalf("old leader failed to apply overwritten entries: max=%d", lc.maxIndex(oldLeader))
	}
	for i := 1; i <= 6; i++ {
		got, ok := lc.hasEntry(oldLeader, 2+i)
		want := []byte(fmt.Sprintf("real-%d", i))
		if !ok || !bytes.Equal(got, want) {
			t.Fatalf("idx %d on oldLeader = %q (ok=%v), want %q", 2+i, got, ok, want)
		}
	}
}
