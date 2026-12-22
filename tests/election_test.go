package tests

import (
	"testing"
	"time"

	"raft-kv-store/pkg/raft"
	"raft-kv-store/pkg/transport"
)

type testCluster struct {
	t       *testing.T
	n       int
	net     *transport.SimNet
	nodes   []*raft.Raft
	applyCh []chan raft.ApplyMsg
	peerIDs []int
}

func newTestCluster(t *testing.T, n int, seed int64) *testCluster {
	t.Helper()
	net := transport.NewSimNet(seed)
	peerIDs := make([]int, n)
	for i := 0; i < n; i++ {
		peerIDs[i] = i
	}
	nodes := make([]*raft.Raft, n)
	applyCh := make([]chan raft.ApplyMsg, n)
	for i := 0; i < n; i++ {
		ch := make(chan raft.ApplyMsg, 256)
		applyCh[i] = ch
		rf := raft.NewRaft(raft.Config{
			ID:        i,
			Peers:     peerIDs,
			Transport: net.Client(i),
			ApplyCh:   ch,
			RandSeed:  seed + int64(i+1)*997,
		})
		nodes[i] = rf
		net.Register(i, rf)
	}
	tc := &testCluster{
		t:       t,
		n:       n,
		net:     net,
		nodes:   nodes,
		applyCh: applyCh,
		peerIDs: peerIDs,
	}
	t.Cleanup(tc.shutdown)
	return tc
}

func (tc *testCluster) shutdown() {
	for i, rf := range tc.nodes {
		if rf != nil {
			tc.net.Unregister(i)
			rf.Kill()
			tc.nodes[i] = nil
		}
	}
}

// checkOneLeader waits up to timeout for exactly one leader in the highest term
// among the specified node IDs (or all nodes if none specified).
func (tc *testCluster) checkOneLeader(timeout time.Duration) (int, int) {
	tc.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		leadersByTerm := make(map[int][]int)
		for i, rf := range tc.nodes {
			if rf == nil {
				continue
			}
			term, isLeader := rf.GetState()
			if isLeader {
				leadersByTerm[term] = append(leadersByTerm[term], i)
			}
		}
		lastTermWithLeader := -1
		for term, leaders := range leadersByTerm {
			if len(leaders) > 1 {
				tc.t.Fatalf("safety violation: term %d has multiple leaders %v", term, leaders)
			}
			if term > lastTermWithLeader {
				lastTermWithLeader = term
			}
		}
		if lastTermWithLeader != -1 {
			return leadersByTerm[lastTermWithLeader][0], lastTermWithLeader
		}
		time.Sleep(25 * time.Millisecond)
	}
	tc.t.Fatalf("expected one leader within %v, found none", timeout)
	return -1, -1
}

func (tc *testCluster) checkNoLeader(duration time.Duration, ids []int) {
	tc.t.Helper()
	deadline := time.Now().Add(duration)
	for time.Now().Before(deadline) {
		for _, id := range ids {
			if tc.nodes[id] == nil {
				continue
			}
			if term, isLeader := tc.nodes[id].GetState(); isLeader {
				tc.t.Fatalf("unexpected leader S=%d in term %d among %v", id, term, ids)
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func TestElectionInitial(t *testing.T) {
	tc := newTestCluster(t, 5, 101)
	leader, term := tc.checkOneLeader(3 * time.Second)
	t.Logf("initial leader: S=%d term=%d", leader, term)

	// Confirm stability for two election timeouts.
	time.Sleep(1 * time.Second)
	leader2, term2 := tc.checkOneLeader(1 * time.Second)
	if leader2 != leader || term2 != term {
		t.Fatalf("leader changed unexpectedly: (%d,T=%d) -> (%d,T=%d)", leader, term, leader2, term2)
	}
}

func TestElectionReElectionAfterDisconnect(t *testing.T) {
	tc := newTestCluster(t, 5, 202)
	leader1, term1 := tc.checkOneLeader(3 * time.Second)

	tc.net.Disconnect(leader1)

	deadline := time.Now().Add(3 * time.Second)
	var leader2, term2 int
	for time.Now().Before(deadline) {
		leaders := make(map[int][]int)
		for i, rf := range tc.nodes {
			if i == leader1 {
				continue
			}
			term, isLeader := rf.GetState()
			if isLeader {
				leaders[term] = append(leaders[term], i)
			}
		}
		maxTerm := -1
		for tm, ls := range leaders {
			if len(ls) > 1 {
				t.Fatalf("multiple leaders %v in term %d", ls, tm)
			}
			if tm > maxTerm {
				maxTerm = tm
			}
		}
		if maxTerm > term1 {
			leader2 = leaders[maxTerm][0]
			term2 = maxTerm
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if term2 <= term1 || leader2 == leader1 {
		t.Fatalf("expected new leader with term > %d, got S=%d term=%d", term1, leader2, term2)
	}

	// Reconnect old leader; it must step down to follower and adopt >= term2.
	tc.net.Reconnect(leader1)
	time.Sleep(400 * time.Millisecond)

	oldTerm, oldIsLeader := tc.nodes[leader1].GetState()
	if oldIsLeader {
		t.Fatalf("reconnected old leader S=%d failed to step down", leader1)
	}
	if oldTerm < term2 {
		t.Fatalf("reconnected old leader term %d < new term %d", oldTerm, term2)
	}

	finalLeader, _ := tc.checkOneLeader(2 * time.Second)
	if finalLeader != leader2 {
		t.Logf("note: leadership moved from %d to %d after reconnect", leader2, finalLeader)
	}
}

func TestElectionQuorumLoss(t *testing.T) {
	tc := newTestCluster(t, 5, 303)
	leader, _ := tc.checkOneLeader(3 * time.Second)

	// Isolate 3 nodes so only 2 nodes (minority) remain connected to each other.
	majority := make([]int, 0, 3)
	minority := make([]int, 0, 2)
	majority = append(majority, leader)
	for i := 0; i < 5; i++ {
		if i == leader {
			continue
		}
		if len(majority) < 3 {
			majority = append(majority, i)
		} else {
			minority = append(minority, i)
		}
	}
	for _, id := range majority {
		tc.net.Disconnect(id)
	}

	tc.checkNoLeader(1200*time.Millisecond, minority)

	// Reconnect the 3 nodes -> cluster regains quorum and elects 1 leader.
	for _, id := range majority {
		tc.net.Reconnect(id)
	}
	newLeader, newTerm := tc.checkOneLeader(3 * time.Second)
	t.Logf("recovered leader after quorum restore: S=%d term=%d", newLeader, newTerm)
}

func TestElectionHeartbeatBudgetAndStability(t *testing.T) {
	tc := newTestCluster(t, 5, 404)
	leader1, term1 := tc.checkOneLeader(3 * time.Second)

	// Wait a beat so initial election traffic settles, then measure 3 seconds.
	time.Sleep(200 * time.Millisecond)
	tc.net.ResetStats()
	time.Sleep(3 * time.Second)

	stats := tc.net.Stats()
	leader2, term2 := tc.checkOneLeader(1 * time.Second)
	if leader2 != leader1 || term2 != term1 {
		t.Fatalf("spurious election on healthy cluster: (%d,T=%d) -> (%d,T=%d)", leader1, term1, leader2, term2)
	}

	// 4 followers * ~11.8 heartbeats/sec * 3s ≈ 141 RPCs; cap generously at 200.
	if stats.AppendEntriesSent == 0 {
		t.Fatalf("expected heartbeats to be sent")
	}
	perPeerPerSec := float64(stats.AppendEntriesSent) / 4.0 / 3.0
	t.Logf("heartbeat rate: %.2f AppendEntries/s/peer (total=%d)", perPeerPerSec, stats.AppendEntriesSent)
	if perPeerPerSec > 16.0 {
		t.Fatalf("heartbeat rate too high: %.2f/s/peer (budget <= 16/s/peer)", perPeerPerSec)
	}
	if stats.RequestVoteSent != 0 {
		t.Fatalf("unexpected RequestVote RPCs on stable cluster: %d", stats.RequestVoteSent)
	}
}
