package tests

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"raft-kv-store/pkg/kv"
)

func chaosConfig() (time.Duration, int64) {
	dur := 15 * time.Second
	if v := os.Getenv("RAFT_CHAOS_DURATION"); v != "" {
		if parsed, err := time.ParseDuration(v); err == nil && parsed > 0 {
			dur = parsed
		}
	}
	seed := int64(65840)
	if v := os.Getenv("RAFT_CHAOS_SEED"); v != "" {
		if parsed, err := strconv.ParseInt(v, 10, 64); err == nil {
			seed = parsed
		}
	}
	return dur, seed
}

func TestChaosFuzzer(t *testing.T) {
	dur, seed := chaosConfig()
	t.Logf("starting chaos fuzzer: duration=%v seed=%d", dur, seed)

	kc := newKVCluster(t, 5, seed)
	kc.net.SetDropProb(0.15)
	kc.net.SetDelay(0, 20*time.Millisecond)

	const numClients = 6
	contendedKeys := []string{"k0", "k1", "k2"}

	t0 := time.Now()
	stopChaos := make(chan struct{})
	stopClients := make(chan struct{})

	var histMu sync.Mutex
	var history []porcupine.Operation
	ackUnique := make(map[string]string)

	// Fault injection loop: kills/restarts leaders & random nodes, symmetric &
	// asymmetric partitions, and packet drops.
	var chaosWG sync.WaitGroup
	chaosWG.Add(1)
	go func() {
		defer chaosWG.Done()
		rng := rand.New(rand.NewSource(seed ^ 0x5f3759df))
		crashed := make(map[int]bool)

		restartAll := func() {
			for i := 0; i < kc.n; i++ {
				if crashed[i] {
					kc.startNode(i)
					delete(crashed, i)
				}
			}
		}

		for {
			select {
			case <-stopChaos:
				restartAll()
				return
			case <-time.After(time.Duration(350+rng.Intn(450)) * time.Millisecond):
			}

			action := rng.Intn(5)
			switch action {
			case 0: // Crash current leader (if <=1 already crashed).
				if len(crashed) < 2 {
					kc.mu.Lock()
					leader := -1
					for i, srv := range kc.servers {
						if srv != nil && !crashed[i] {
							if _, ok := srv.Raft().GetState(); ok {
								leader = i
								break
							}
						}
					}
					kc.mu.Unlock()
					if leader != -1 {
						kc.crashNode(leader)
						crashed[leader] = true
					}
				} else {
					restartAll()
				}
			case 1: // Crash a random alive node (keep quorum of 3).
				if len(crashed) < 2 {
					id := rng.Intn(kc.n)
					if !crashed[id] {
						kc.crashNode(id)
						crashed[id] = true
					}
				} else {
					restartAll()
				}
			case 2: // Symmetric partition: 2 vs 3.
				perm := rng.Perm(kc.n)
				kc.net.Partition([][]int{perm[:2], perm[2:]})
			case 3: // Asymmetric link drop between two random peers.
				a := rng.Intn(kc.n)
				b := (a + 1 + rng.Intn(kc.n-1)) % kc.n
				kc.net.SetLink(a, b, false)
			case 4: // Heal partitions and restart crashed nodes so progress stays lively.
				kc.net.Heal()
				restartAll()
			}
		}
	}()

	// Concurrent client workload issuing contended ops + durable unique witness puts.
	var clientWG sync.WaitGroup
	for cid := 0; cid < numClients; cid++ {
		clientWG.Add(1)
		go func(clientIdx int) {
			defer clientWG.Done()
			cli := kc.makeClient()
			rng := rand.New(rand.NewSource(seed + int64(clientIdx+1)*313))
			step := 0
			for {
				select {
				case <-stopClients:
					return
				default:
				}
				step++
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)

				// Every 4th operation writes a unique key to verify zero lost acks.
				if step%4 == 0 {
					key := fmt.Sprintf("ack-c%d-s%d", clientIdx, step)
					val := fmt.Sprintf("v-%d-%d", clientIdx, step)
					callTime := time.Since(t0).Nanoseconds()
					err := cli.Put(ctx, key, val)
					retTime := time.Since(t0).Nanoseconds()
					cancel()
					if err != nil {
						t.Errorf("unique Put %s failed: %v", key, err)
						return
					}
					histMu.Lock()
					ackUnique[key] = val
					history = append(history, porcupine.Operation{
						ClientId: clientIdx,
						Input:    kvInput{op: kv.OpPut, key: key, value: val},
						Output:   kvOutput{},
						Call:     callTime,
						Return:   retTime,
					})
					histMu.Unlock()
					continue
				}

				key := contendedKeys[rng.Intn(len(contendedKeys))]
				roll := rng.Intn(10)
				var in kvInput
				var out kvOutput
				callTime := time.Since(t0).Nanoseconds()
				var err error
				switch {
				case roll < 4:
					in = kvInput{op: kv.OpGet, key: key}
					out.value, out.found, err = cli.Get(ctx, key)
				case roll < 8:
					val := fmt.Sprintf("c%d-s%d", clientIdx, step)
					in = kvInput{op: kv.OpPut, key: key, value: val}
					err = cli.Put(ctx, key, val)
				default:
					in = kvInput{op: kv.OpDelete, key: key}
					err = cli.Delete(ctx, key)
				}
				retTime := time.Since(t0).Nanoseconds()
				cancel()
				if err != nil {
					t.Errorf("client %d op %s(%s) failed: %v", clientIdx, in.op, in.key, err)
					return
				}
				histMu.Lock()
				history = append(history, porcupine.Operation{
					ClientId: clientIdx,
					Input:    in,
					Output:   out,
					Call:     callTime,
					Return:   retTime,
				})
				histMu.Unlock()
			}
		}(cid)
	}

	time.Sleep(dur)
	close(stopChaos)
	chaosWG.Wait()

	// Heal network so all in-flight client operations drain cleanly.
	kc.net.SetDropProb(0)
	kc.net.SetDelay(0, 0)
	kc.net.Heal()

	close(stopClients)
	clientWG.Wait()

	// Submit a final sentinel write so all replicas advance commitIndex to the end.
	finalCli := kc.makeClient()
	fCtx, fCancel := context.WithTimeout(context.Background(), 6*time.Second)
	if err := finalCli.Put(fCtx, "chaos-sentinel", "done"); err != nil {
		fCancel()
		t.Fatalf("final sentinel Put failed: %v", err)
	}
	fCancel()

	// Wait for full log and state-machine convergence across all 5 nodes.
	deadline := time.Now().Add(8 * time.Second)
	converged := false
	for time.Now().Before(deadline) {
		baseLog := kc.servers[0].Raft().LogSnapshot()
		baseSM := kc.servers[0].StateSnapshot()
		allOK := baseSM["chaos-sentinel"] == "done"
		for i := 1; i < kc.n && allOK; i++ {
			logI := kc.servers[i].Raft().LogSnapshot()
			if len(logI) != len(baseLog) {
				allOK = false
				break
			}
			for j := range baseLog {
				if logI[j].Term != baseLog[j].Term ||
					logI[j].Index != baseLog[j].Index ||
					!bytes.Equal(logI[j].Command, baseLog[j].Command) {
					allOK = false
					break
				}
			}
			if !allOK {
				break
			}
			smI := kc.servers[i].StateSnapshot()
			if len(smI) != len(baseSM) {
				allOK = false
				break
			}
			for k, v := range baseSM {
				if got, ok := smI[k]; !ok || got != v {
					allOK = false
					break
				}
			}
		}
		if allOK {
			converged = true
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	if !converged {
		for i := 0; i < kc.n; i++ {
			rf := kc.servers[i].Raft()
			t.Logf("node %d logLen=%d commitIdx=%d lastApplied=%d smKeys=%d",
				i, rf.LogLen(), rf.CommitIndex(), rf.LastApplied(), len(kc.servers[i].StateSnapshot()))
		}
		t.Fatalf("chaos cluster failed to converge identically across all 5 nodes")
	}

	// Verify every acknowledged unique write survived in the KV store.
	finalSM := kc.servers[0].StateSnapshot()
	for k, want := range ackUnique {
		if got, ok := finalSM[k]; !ok || got != want {
			t.Fatalf("lost acknowledged write %s: got (%q, ok=%v), want %q", k, got, ok, want)
		}
	}

	// Verify full operation history passes porcupine linearizability.
	res, _ := porcupine.CheckOperationsVerbose(kvModel, history, 20*time.Second)
	if res != porcupine.Ok {
		t.Fatalf("porcupine check returned %s across %d chaos ops", res, len(history))
	}

	t.Logf("PASS: %d chaos ops linearizable (%s), %d unique acks verified, all 5 logs (%d entries) & KV maps identical",
		len(history), res, len(ackUnique), kc.servers[0].Raft().LogLen())
}
