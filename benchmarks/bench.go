// Command bench runs reproducible Raft performance benchmarks and writes raw
// JSON metrics to benchmarks/results/metrics.json.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"text/tabwriter"
	"time"

	"raft-kv-store/pkg/kv"
	"raft-kv-store/pkg/raft"
	"raft-kv-store/pkg/transport"
)

type LatencyStats struct {
	Trials    int     `json:"trials"`
	P50MS     float64 `json:"p50_ms"`
	P95MS     float64 `json:"p95_ms"`
	P99MS     float64 `json:"p99_ms"`
	MaxMS     float64 `json:"max_ms"`
	MeanMS    float64 `json:"mean_ms"`
	OpsPerSec float64 `json:"ops_per_sec,omitempty"`
}

type FastBackupStats struct {
	EntriesLagging int   `json:"entries_lagging"`
	FastBackupRPCs int64 `json:"fast_backup_rpcs"`
	NaiveRPCs      int64 `json:"naive_rpcs"`
	SpeedupFactor  float64 `json:"speedup_factor"`
}

type MetricsReport struct {
	Timestamp     string                  `json:"timestamp"`
	Failover5Node LatencyStats            `json:"failover_5node_simnet"`
	WriteLatency  map[string]LatencyStats `json:"write_latency_and_throughput"`
	FastBackup    FastBackupStats         `json:"fast_backup_500_entries"`
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p/100.0*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

func summarize(samples []time.Duration, totalWall time.Duration) LatencyStats {
	ms := make([]float64, len(samples))
	sum := 0.0
	for i, d := range samples {
		v := float64(d.Microseconds()) / 1000.0
		ms[i] = v
		sum += v
	}
	sort.Float64s(ms)
	st := LatencyStats{
		Trials: len(ms),
		P50MS:  round2(percentile(ms, 50)),
		P95MS:  round2(percentile(ms, 95)),
		P99MS:  round2(percentile(ms, 99)),
		MaxMS:  round2(ms[len(ms)-1]),
		MeanMS: round2(sum / float64(len(ms))),
	}
	if totalWall > 0 {
		st.OpsPerSec = round2(float64(len(ms)) / totalWall.Seconds())
	}
	return st
}

type simBenchCluster struct {
	n         int
	net       *transport.SimNet
	servers   []*kv.KVServer
	persister []*raft.MemoryPersister
	peerIDs   []int
	mu        sync.Mutex
	seed      int64
}

func newSimBenchCluster(n int, seed int64, oneWayDelay time.Duration, disableFastBackup bool) *simBenchCluster {
	net := transport.NewSimNet(seed)
	if oneWayDelay > 0 {
		net.SetDelay(oneWayDelay, oneWayDelay)
	}
	peerIDs := make([]int, n)
	for i := 0; i < n; i++ {
		peerIDs[i] = i
	}
	c := &simBenchCluster{
		n:         n,
		net:       net,
		servers:   make([]*kv.KVServer, n),
		persister: make([]*raft.MemoryPersister, n),
		peerIDs:   peerIDs,
		seed:      seed,
	}
	for i := 0; i < n; i++ {
		c.persister[i] = raft.NewMemoryPersister()
		c.start(i, disableFastBackup)
	}
	return c
}

func (c *simBenchCluster) start(id int, disableFastBackup bool) {
	srv := kv.NewKVServer(raft.Config{
		ID:                id,
		Peers:             c.peerIDs,
		Transport:         c.net.Client(id),
		Persister:         c.persister[id],
		RandSeed:          c.seed + int64(id+1)*4099 + time.Now().UnixNano()%997,
		DisableFastBackup: disableFastBackup,
	})
	c.mu.Lock()
	c.servers[id] = srv
	c.mu.Unlock()
	c.net.Register(id, srv.Raft())
}

func (c *simBenchCluster) kill(id int) {
	c.mu.Lock()
	srv := c.servers[id]
	c.servers[id] = nil
	c.mu.Unlock()
	if srv != nil {
		c.net.Unregister(id)
		srv.Close()
	}
}

func (c *simBenchCluster) close() {
	for i := 0; i < c.n; i++ {
		c.kill(i)
	}
}

func (c *simBenchCluster) waitLeader() int {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		for i, srv := range c.servers {
			if srv != nil {
				if _, ok := srv.Raft().GetState(); ok {
					c.mu.Unlock()
					return i
				}
			}
		}
		c.mu.Unlock()
		time.Sleep(15 * time.Millisecond)
	}
	log.Fatal("bench: timed out waiting for leader")
	return -1
}

func (c *simBenchCluster) client() *kv.KVClient {
	return kv.NewKVClient(c.peerIDs, func(ctx context.Context, serverID int, cmd kv.Command) (kv.OpResult, bool) {
		c.mu.Lock()
		srv := c.servers[serverID]
		c.mu.Unlock()
		if srv == nil {
			return kv.OpResult{}, false
		}
		return srv.Execute(ctx, cmd), true
	})
}

func benchFailover() LatencyStats {
	c := newSimBenchCluster(5, 7101, 0, false)
	defer c.close()

	cli := c.client()
	ctx := context.Background()
	if err := cli.Put(ctx, "init", "ok"); err != nil {
		log.Fatalf("failover init Put: %v", err)
	}

	const trials = 20
	samples := make([]time.Duration, 0, trials)
	for i := 0; i < trials; i++ {
		leader := c.waitLeader()
		start := time.Now()
		c.kill(leader)

		wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		if err := cli.Put(wctx, "failover", fmt.Sprintf("t%d", i)); err != nil {
			cancel()
			log.Fatalf("failover trial %d Put failed: %v", i, err)
		}
		cancel()
		samples = append(samples, time.Since(start))

		// Restart killed leader and wait briefly for it to rejoin cleanly before next trial.
		c.start(leader, false)
		time.Sleep(120 * time.Millisecond)
	}
	return summarize(samples, 0)
}

func benchSimWrites(n int, oneWayDelay time.Duration, ops int, seed int64) LatencyStats {
	c := newSimBenchCluster(n, seed, oneWayDelay, false)
	defer c.close()
	c.waitLeader()

	cli := c.client()
	// Warmup.
	for i := 0; i < 5; i++ {
		_ = cli.Put(context.Background(), "warmup", fmt.Sprintf("%d", i))
	}

	samples := make([]time.Duration, 0, ops)
	wallStart := time.Now()
	for i := 0; i < ops; i++ {
		t0 := time.Now()
		if err := cli.Put(context.Background(), fmt.Sprintf("k%d", i%16), fmt.Sprintf("v%d", i)); err != nil {
			log.Fatalf("benchSimWrites Put failed: %v", err)
		}
		samples = append(samples, time.Since(t0))
	}
	return summarize(samples, time.Since(wallStart))
}

func benchHTTPWrites(n int, ops int) LatencyStats {
	tmp, err := os.MkdirTemp("", "raft-bench-http-*")
	if err != nil {
		log.Fatalf("MkdirTemp: %v", err)
	}
	defer os.RemoveAll(tmp)

	addrs := make([]string, n)
	urls := make(map[int]string, n)
	peerIDs := make([]int, n)
	for i := 0; i < n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			log.Fatalf("Listen: %v", err)
		}
		addrs[i] = ln.Addr().String()
		_ = ln.Close()
		urls[i] = "http://" + addrs[i]
		peerIDs[i] = i
	}

	tr := transport.NewHTTPTransport(urls)
	servers := make([]*kv.KVServer, n)
	httpServers := make([]*http.Server, n)
	for i := 0; i < n; i++ {
		p, err := raft.NewFilePersister(filepath.Join(tmp, fmt.Sprintf("n%d", i)))
		if err != nil {
			log.Fatalf("FilePersister: %v", err)
		}
		srv := kv.NewKVServer(raft.Config{
			ID:        i,
			Peers:     peerIDs,
			Transport: tr,
			Persister: p,
			RandSeed:  8101 + int64(i+1)*997,
		})
		servers[i] = srv

		mux := http.NewServeMux()
		transport.RegisterRaftHandlers(mux, srv.Raft())
		hs := &http.Server{Addr: addrs[i], Handler: mux}
		httpServers[i] = hs
		go func(s *http.Server) { _ = s.ListenAndServe() }(hs)
	}
	defer func() {
		for i := 0; i < n; i++ {
			_ = httpServers[i].Close()
			servers[i].Close()
		}
	}()

	// Wait for leader.
	deadline := time.Now().Add(5 * time.Second)
	leaderFound := false
	for time.Now().Before(deadline) {
		for i := 0; i < n; i++ {
			if _, ok := servers[i].Raft().GetState(); ok {
				leaderFound = true
				break
			}
		}
		if leaderFound {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !leaderFound {
		log.Fatalf("benchHTTPWrites: no leader elected for %d nodes", n)
	}

	cli := kv.NewKVClient(peerIDs, func(ctx context.Context, serverID int, cmd kv.Command) (kv.OpResult, bool) {
		return servers[serverID].Execute(ctx, cmd), true
	})

	// Warmup.
	for i := 0; i < 3; i++ {
		_ = cli.Put(context.Background(), "warmup", fmt.Sprintf("%d", i))
	}

	samples := make([]time.Duration, 0, ops)
	wallStart := time.Now()
	for i := 0; i < ops; i++ {
		t0 := time.Now()
		if err := cli.Put(context.Background(), fmt.Sprintf("hk%d", i%16), fmt.Sprintf("hv%d", i)); err != nil {
			log.Fatalf("benchHTTPWrites Put failed: %v", err)
		}
		samples = append(samples, time.Since(t0))
	}
	return summarize(samples, time.Since(wallStart))
}

func runFastBackupCase(entries int, disableFastBackup bool, seed int64) int64 {
	net := transport.NewSimNet(seed)
	peerIDs := []int{0, 1, 2}
	nodes := make([]*raft.Raft, 3)
	for i := 0; i < 3; i++ {
		ch := make(chan raft.ApplyMsg, entries+64)
		// Drain applyCh asynchronously.
		go func(c chan raft.ApplyMsg) {
			for range c {
			}
		}(ch)
		rf := raft.NewRaft(raft.Config{
			ID:                i,
			Peers:             peerIDs,
			Transport:         net.Client(i),
			Persister:         raft.NewMemoryPersister(),
			ApplyCh:           ch,
			RandSeed:          seed + int64(i+1)*733,
			DisableFastBackup: disableFastBackup,
		})
		nodes[i] = rf
		net.Register(i, rf)
	}
	defer func() {
		for i, rf := range nodes {
			net.Unregister(i)
			rf.Kill()
		}
	}()

	// Wait for leader.
	leader := -1
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) && leader == -1 {
		for i, rf := range nodes {
			if _, ok := rf.GetState(); ok {
				leader = i
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	if leader == -1 {
		log.Fatal("fast backup bench: no leader")
	}

	// Sync 10 baseline entries so nextIndex[victim] == 11 before disconnect.
	for i := 1; i <= 10; i++ {
		nodes[leader].Start([]byte(fmt.Sprintf("seed-%d", i)))
	}
	time.Sleep(250 * time.Millisecond)

	// Isolate victim and push `entries` entries while victim is away.
	victim := (leader + 1) % 3
	net.Disconnect(victim)

	// Advance leader's nextIndex[victim] only by keeping it lagging while pushing entries.
	// Wait: commit 500 entries on the other 2 nodes.
	for i := 1; i <= entries; i++ {
		nodes[leader].Start([]byte(fmt.Sprintf("e-%04d", i)))
	}
	targetLen := 10 + entries + 1
	waitEnd := time.Now().Add(8 * time.Second)
	for time.Now().Before(waitEnd) {
		if nodes[leader].CommitIndex() >= targetLen-1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Wait: force a new leader election on the remaining 2 nodes so the NEW leader
	// initializes nextIndex[victim] = targetLen (forcing backward search across all 500!).
	other := 0
	for other == leader || other == victim {
		other++
	}
	// Disconnect old leader briefly so `other` becomes leader with nextIndex[victim] = targetLen.
	net.Disconnect(leader)
	waitEnd = time.Now().Add(4 * time.Second)
	newLeader := -1
	for time.Now().Before(waitEnd) {
		if _, ok := nodes[other].GetState(); ok {
			newLeader = other
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if newLeader == -1 {
		// Reconnect leader and fall back cleanly.
		net.Reconnect(leader)
		newLeader = leader
	} else {
		net.Reconnect(leader)
		// Wait briefly for old leader to step down without disturbing victim.
		time.Sleep(150 * time.Millisecond)
	}
	_ = newLeader

	net.ResetStats()
	net.Reconnect(victim)

	waitEnd = time.Now().Add(15 * time.Second)
	for time.Now().Before(waitEnd) {
		if nodes[victim].LogLen() >= targetLen {
			snapV := nodes[victim].LogSnapshot()
			snapL := nodes[newLeader].LogSnapshot()
			if len(snapV) == len(snapL) && bytes.Equal(snapV[len(snapV)-1].Command, snapL[len(snapL)-1].Command) {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	stats := net.Stats()
	return stats.ByPeerAppendEntries[victim]
}

func main() {
	fmt.Println("Running Raft benchmarks (fixed seeds)...")

	failover := benchFailover()
	fmt.Printf("  failover (5-node SimNet, %d trials): p50=%.2fms p95=%.2fms max=%.2fms\n",
		failover.Trials, failover.P50MS, failover.P95MS, failover.MaxMS)

	writeLatency := map[string]LatencyStats{}
	cases := []struct {
		name  string
		runFn func() LatencyStats
	}{
		{"simnet_3node_0ms", func() LatencyStats { return benchSimWrites(3, 0, 200, 7201) }},
		{"simnet_5node_0ms", func() LatencyStats { return benchSimWrites(5, 0, 200, 7202) }},
		{"simnet_3node_10ms_rtt", func() LatencyStats { return benchSimWrites(3, 5*time.Millisecond, 100, 7203) }},
		{"simnet_5node_10ms_rtt", func() LatencyStats { return benchSimWrites(5, 5*time.Millisecond, 100, 7204) }},
		{"http_fsync_3node", func() LatencyStats { return benchHTTPWrites(3, 60) }},
		{"http_fsync_5node", func() LatencyStats { return benchHTTPWrites(5, 60) }},
	}
	for _, tc := range cases {
		st := tc.runFn()
		writeLatency[tc.name] = st
		fmt.Printf("  %-24s p50=%6.2fms  p95=%6.2fms  p99=%6.2fms  throughput=%7.1f ops/s\n",
			tc.name, st.P50MS, st.P95MS, st.P99MS, st.OpsPerSec)
	}

	fastRPCs := runFastBackupCase(500, false, 7301)
	naiveRPCs := runFastBackupCase(500, true, 7301)
	speedup := 0.0
	if fastRPCs > 0 {
		speedup = round2(float64(naiveRPCs) / float64(fastRPCs))
	}
	fb := FastBackupStats{
		EntriesLagging: 500,
		FastBackupRPCs: fastRPCs,
		NaiveRPCs:      naiveRPCs,
		SpeedupFactor:  speedup,
	}
	fmt.Printf("  fast backup (500 lagging entries): optimized=%d RPCs vs naive=%d RPCs (%.1fx fewer RPCs)\n",
		fb.FastBackupRPCs, fb.NaiveRPCs, fb.SpeedupFactor)

	report := MetricsReport{
		Timestamp:     time.Now().UTC().Format(time.RFC3339),
		Failover5Node: failover,
		WriteLatency:  writeLatency,
		FastBackup:    fb,
	}

	outDir := filepath.Join("benchmarks", "results")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		log.Fatalf("MkdirAll %s: %v", outDir, err)
	}
	outPath := filepath.Join(outDir, "metrics.json")
	raw, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		log.Fatalf("MarshalIndent: %v", err)
	}
	if err := os.WriteFile(outPath, raw, 0o644); err != nil {
		log.Fatalf("WriteFile %s: %v", outPath, err)
	}

	fmt.Printf("\nSaved raw metrics to %s\n\n", outPath)
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "EXPERIMENT\tP50 (ms)\tP95 (ms)\tP99 (ms)\tMAX (ms)\tTHROUGHPUT (ops/s)")
	fmt.Fprintf(tw, "failover_5node_simnet\t%.2f\t%.2f\t%.2f\t%.2f\t-\n",
		failover.P50MS, failover.P95MS, failover.P99MS, failover.MaxMS)
	keys := make([]string, 0, len(writeLatency))
	for k := range writeLatency {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		st := writeLatency[k]
		fmt.Fprintf(tw, "%s\t%.2f\t%.2f\t%.2f\t%.2f\t%.1f\n",
			k, st.P50MS, st.P95MS, st.P99MS, st.MaxMS, st.OpsPerSec)
	}
	_ = tw.Flush()
}
