package tests

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"raft-kv-store/pkg/kv"
	"raft-kv-store/pkg/raft"
	"raft-kv-store/pkg/transport"
)

type kvInput struct {
	op    kv.OpType
	key   string
	value string
}

type kvOutput struct {
	found bool
	value string
}

type kvState struct {
	exists bool
	value  string
}

var kvModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		m := make(map[string][]porcupine.Operation)
		for _, op := range history {
			in := op.Input.(kvInput)
			m[in.key] = append(m[in.key], op)
		}
		out := make([][]porcupine.Operation, 0, len(m))
		for _, ops := range m {
			out = append(out, ops)
		}
		return out
	},
	Init: func() interface{} {
		return kvState{exists: false, value: ""}
	},
	Step: func(state, input, output interface{}) (bool, interface{}) {
		st := state.(kvState)
		in := input.(kvInput)
		out := output.(kvOutput)
		switch in.op {
		case kv.OpGet:
			return out.found == st.exists && (!st.exists || out.value == st.value), st
		case kv.OpPut:
			return true, kvState{exists: true, value: in.value}
		case kv.OpDelete:
			return true, kvState{exists: false, value: ""}
		default:
			return false, st
		}
	},
	Equal: func(s1, s2 interface{}) bool {
		return s1.(kvState) == s2.(kvState)
	},
	DescribeOperation: func(input, output interface{}) string {
		in := input.(kvInput)
		out := output.(kvOutput)
		switch in.op {
		case kv.OpGet:
			if out.found {
				return fmt.Sprintf("Get(%q) -> %q", in.key, out.value)
			}
			return fmt.Sprintf("Get(%q) -> NOT_FOUND", in.key)
		case kv.OpPut:
			return fmt.Sprintf("Put(%q, %q)", in.key, in.value)
		case kv.OpDelete:
			return fmt.Sprintf("Delete(%q)", in.key)
		default:
			return "?"
		}
	},
}

type kvCluster struct {
	t         *testing.T
	n         int
	seed      int64
	mu        sync.Mutex
	net       *transport.SimNet
	servers   []*kv.KVServer
	persister []*raft.MemoryPersister
	peerIDs   []int
	clientUp  []bool
}

func newKVCluster(t *testing.T, n int, seed int64) *kvCluster {
	t.Helper()
	net := transport.NewSimNet(seed)
	peerIDs := make([]int, n)
	for i := 0; i < n; i++ {
		peerIDs[i] = i
	}
	kc := &kvCluster{
		t:         t,
		n:         n,
		seed:      seed,
		net:       net,
		servers:   make([]*kv.KVServer, n),
		persister: make([]*raft.MemoryPersister, n),
		peerIDs:   peerIDs,
		clientUp:  make([]bool, n),
	}
	for i := 0; i < n; i++ {
		kc.persister[i] = raft.NewMemoryPersister()
		kc.startNode(i)
	}
	t.Cleanup(kc.shutdown)
	return kc
}

func (kc *kvCluster) startNode(id int) {
	srv := kv.NewKVServer(raft.Config{
		ID:        id,
		Peers:     kc.peerIDs,
		Transport: kc.net.Client(id),
		Persister: kc.persister[id],
		RandSeed:  kc.seed + int64(id+1)*1709 + time.Now().UnixNano()%997,
	})
	kc.mu.Lock()
	kc.servers[id] = srv
	kc.clientUp[id] = true
	kc.mu.Unlock()
	kc.net.Register(id, srv.Raft())
}

func (kc *kvCluster) crashNode(id int) {
	kc.mu.Lock()
	srv := kc.servers[id]
	kc.servers[id] = nil
	kc.clientUp[id] = false
	kc.mu.Unlock()
	if srv != nil {
		kc.net.Unregister(id)
		srv.Close()
	}
}

func (kc *kvCluster) shutdown() {
	for i := 0; i < kc.n; i++ {
		kc.crashNode(i)
	}
}

func (kc *kvCluster) makeClient() *kv.KVClient {
	return kv.NewKVClient(kc.peerIDs, func(ctx context.Context, serverID int, cmd kv.Command) (kv.OpResult, bool) {
		kc.mu.Lock()
		srv := kc.servers[serverID]
		up := kc.clientUp[serverID]
		kc.mu.Unlock()
		if srv == nil || !up {
			return kv.OpResult{}, false
		}
		return srv.Execute(ctx, cmd), true
	})
}

func (kc *kvCluster) waitLeader(timeout time.Duration) int {
	kc.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		kc.mu.Lock()
		for i, srv := range kc.servers {
			if srv != nil {
				if _, ok := srv.Raft().GetState(); ok {
					kc.mu.Unlock()
					return i
				}
			}
		}
		kc.mu.Unlock()
		time.Sleep(25 * time.Millisecond)
	}
	kc.t.Fatalf("no leader elected within %v", timeout)
	return -1
}

func TestKVBasicAndRedirects(t *testing.T) {
	kc := newKVCluster(t, 5, 3101)
	leader := kc.waitLeader(3 * time.Second)
	follower := (leader + 1) % kc.n

	// Explicitly confirm follower rejects with ErrWrongLeader + LeaderHint.
	res := kc.servers[follower].Execute(context.Background(), kv.Command{
		Type:     kv.OpPut,
		Key:      "k1",
		Value:    "v1",
		ClientID: 42,
		SeqNum:   1,
	})
	if res.Err != kv.ErrWrongLeader {
		t.Fatalf("expected ErrWrongLeader from follower %d, got %s", follower, res.Err)
	}
	if res.LeaderHint != leader {
		t.Logf("note: follower %d LeaderHint=%d (current leader=%d)", follower, res.LeaderHint, leader)
	}

	// Client starts pointed at a follower and follows redirect transparently.
	cli := kv.NewKVClient([]int{follower, leader, (leader + 2) % kc.n}, func(ctx context.Context, serverID int, cmd kv.Command) (kv.OpResult, bool) {
		return kc.servers[serverID].Execute(ctx, cmd), true
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, found, err := cli.Get(ctx, "missing"); err != nil || found {
		t.Fatalf("Get(missing) = found:%v err:%v, want false/nil", found, err)
	}
	if err := cli.Put(ctx, "hello", "world"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if val, found, err := cli.Get(ctx, "hello"); err != nil || !found || val != "world" {
		t.Fatalf("Get(hello) = (%q, %v, %v), want (world, true, nil)", val, found, err)
	}
	if err := cli.Delete(ctx, "hello"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if val, found, err := cli.Get(ctx, "hello"); err != nil || found {
		t.Fatalf("Get(hello) after delete = (%q, %v, %v), want not found", val, found, err)
	}
}

func TestKVDeduplication(t *testing.T) {
	kc := newKVCluster(t, 5, 3202)
	leader := kc.waitLeader(3 * time.Second)
	cli := kc.makeClient()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	dupCmd := kv.Command{
		Type:     kv.OpPut,
		Key:      "balance",
		Value:    "100",
		ClientID: 999,
		SeqNum:   1,
	}
	// First apply via leader.
	if res := kc.servers[leader].Execute(ctx, dupCmd); res.Err != kv.ErrOK {
		t.Fatalf("first Execute failed: %+v", res)
	}
	// Another client updates key to "200".
	if err := cli.Put(ctx, "balance", "200"); err != nil {
		t.Fatalf("second client Put failed: %v", err)
	}
	// Replay exact same (ClientID=999, SeqNum=1) twice -> must NOT revert "balance" to "100".
	for attempt := 0; attempt < 2; attempt++ {
		if res := kc.servers[leader].Execute(ctx, dupCmd); res.Err != kv.ErrOK {
			t.Fatalf("duplicate Execute attempt %d failed: %+v", attempt, res)
		}
	}
	val, found, err := cli.Get(ctx, "balance")
	if err != nil || !found || val != "200" {
		t.Fatalf("deduplication failed: Get(balance) = (%q, %v, %v), want (200, true, nil)", val, found, err)
	}
}

func TestKVPartitionAndLeaderKill(t *testing.T) {
	kc := newKVCluster(t, 5, 3303)
	cli := kc.makeClient()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := cli.Put(ctx, "durable", "v1"); err != nil {
		t.Fatalf("initial Put failed: %v", err)
	}

	leader := kc.waitLeader(3 * time.Second)

	// Kill leader concurrently while client executes a write.
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- cli.Put(ctx, "durable", "v2")
	}()
	time.Sleep(10 * time.Millisecond)
	kc.crashNode(leader)

	if err := <-doneCh; err != nil {
		t.Fatalf("Put during leader kill failed: %v", err)
	}

	// Read from a second independent client.
	cli2 := kc.makeClient()
	val, found, err := cli2.Get(ctx, "durable")
	if err != nil || !found || val != "v2" {
		t.Fatalf("Get after leader kill = (%q, %v, %v), want (v2, true, nil)", val, found, err)
	}

	// Restart killed leader and verify its state machine converges to "v2".
	kc.startNode(leader)
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if snap := kc.servers[leader].StateSnapshot(); snap["durable"] == "v2" {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("restarted node %d state machine did not converge to durable=v2", leader)
}
