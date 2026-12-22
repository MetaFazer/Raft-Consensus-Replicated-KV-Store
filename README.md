# Raft Consensus & Replicated Key-Value Store (Go)

A from-scratch implementation of the extended **Raft consensus algorithm** (Ongaro & Ousterhout, Figure 2) powering a **linearizable, fault-tolerant key-value store** in Go — modeled after MIT 6.5840 engineering standards.

No consensus libraries are used (`hashicorp/raft`, `etcd/raft`, etc.). The only external dependency is [`github.com/anishathalye/porcupine`](https://github.com/anishathalye/porcupine) strictly for linearizability verification in tests.

---

## Architecture

```mermaid
flowchart LR
    C["Client (kvctl / KVClient)"] -->|"GET / PUT / DELETE"| F["Follower KVServer"]
    F -->|"421 wrong_leader + LeaderHint"| C
    C -->|"Redirect to Leader"| L["Leader KVServer (dedup table)"]
    L -->|"Start(cmd)"| R["Raft Core (Figure 2)"]
    R -->|"Persist before reply/send"| P["FilePersister (temp + fsync + close + rename)"]
    R <-->|"RequestVote / AppendEntries"| T["Transport (SimNet | HTTP/JSON)"]
    T <--> Peers["Peer Raft Nodes"]
    R -->|"applyCh (strict index order)"| SM["Deterministic KV StateMachine"]
```

### Core Components
- **`pkg/raft/`** — 1-indexed log with sentinel entry at index `0`, leader election (`300–500ms` randomized timeout, `85ms` heartbeats), Figure 2 log replication, conflict-only truncation, fast log backup (`XTerm` / `XIndex` / `XLen`), Figure 8 current-term-only commit rule, `sync.Cond` applier goroutine, and atomic CRC32-verified persistence (`MemoryPersister` and `FilePersister`).
- **`pkg/kv/`** — Deterministic KV map with per-client `(ClientID, SeqNum)` at-most-once write deduplication, `KVServer` matching `(index, term)` on commit notification, and `KVClient` with automatic `LeaderHint` redirects and bounded backoff retries.
- **`pkg/transport/`** — Deterministic, seeded fault-injecting `SimNet` (disconnects, symmetric/asymmetric partitions, packet drop probability, random delay/reordering, RPC counters) and persistent-connection `HTTPTransport` (JSON over `net/http`).
- **`cmd/raftnode/`** — Multi-process server hosting Raft RPC endpoints (`/raft/request_vote`, `/raft/append_entries`), client KV endpoints (`/kv/{key}`), and node inspection (`/status`).
- **`cmd/kvctl/`** — CLI client supporting `put`, `get`, `delete`, and `status` with automatic leader redirect following.

---

## Enforced Safety Invariants
1. **Election Safety:** At most one leader elected per term; `RequestVote` enforces the Figure 2 log up-to-date check (`lastLogTerm > localLastTerm || (lastLogTerm == localLastTerm && lastLogIndex >= localLastIndex)`).
2. **Current-Term-Only Commit (Figure 8 Safety):** A leader advances `commitIndex` directly only for entries from its own `currentTerm` replicated on a majority; prior-term entries commit indirectly.
3. **Persist Before Reply / Send:** Mutations to `currentTerm`, `votedFor`, and `log[]` are encoded, written, `fsync`ed, closed, and atomically renamed (with CRC32 IEEE checksum verification) *before* replying to RPCs or acting on them. Disk writes are serialized by a monotonic sequence number outside `rf.mu`.
4. **Conflict-Only Truncation:** `AppendEntries` truncates existing entries only when terms mismatch, protecting matching suffixes from delayed/reordered RPCs.
5. **Linearizability & At-Most-Once Writes:** `Get`, `Put`, and `Delete` are all routed through the Raft log, and retried writes are deduplicated via `(ClientID, SeqNum)`.
6. **Concurrency Discipline:** Single `mu sync.Mutex` per Raft node; never held across RPCs, sleeps, disk `fsync`, or channel sends. All RPC reply handlers re-check `currentTerm`, `state`, and `killed()` after re-acquiring `mu`.

---

## Design Tradeoffs & Non-Goals
- **Linearizable reads via Raft log (vs. `ReadIndex` / leader leases):** Every `Get` passes through consensus to avoid clock-drift assumptions and stale reads after silent leadership loss, at the cost of one consensus round-trip per read.
- **JSON over HTTP/1.1 (vs. gRPC / Protobuf):** Chosen for zero extra toolchain dependencies and easy `curl`/browser inspection during debugging.
- **Not included (future extensions):** Log compaction/snapshotting (`InstallSnapshot`) and dynamic cluster membership changes (joint consensus / single-server changes).

---

## Verification & Benchmarks

### Correctness Suites (`go test -race`)
- **Phase 1 (`tests/election_test.go`):** Initial election, leader disconnect & re-election (with deposed-leader step-down), quorum loss (minority cannot elect), and 3-second stability/heartbeat budget (`11.67 AppendEntries/s/peer`, `0` spurious elections).
- **Phase 2 (`tests/replication_test.go`):** 20-command agreement, 15-write follower catch-up, conflicting uncommitted suffix overwrite, minority commit prohibition, and 500-entry fast backup.
- **Phase 3 (`tests/persistence_test.go`):** `FilePersister` atomic overwrite/truncation/CRC32 corruption detection, leader crash mid-write recovery, Figure 8 rapid-crash safety, and unreliable network (`15%` drops + delays/reordering) with crashes.
- **Phase 4 (`tests/kv_test.go`):** Follower redirects with `LeaderHint`, `(ClientID, SeqNum)` deduplication replay protection, mid-`Put` leader kill survival, and 8-client `porcupine` linearizability check (`Ok`, `120` contended ops).
- **Phase 5 (`tests/http_cluster_test.go`):** Real 3-process OS cluster over HTTP + `FilePersister` on disk, verifying `kvctl` follower redirects, real process kill/failover, restart catch-up, and `status` output.
- **Phase 6 (`tests/chaos_test.go`):** 15-second seeded random failure fuzzer (`RAFT_CHAOS_SEED=65840`) combining `15%` packet drops, `0–20ms` random delays, symmetric/asymmetric partitions, and random leader kills/restarts:
  - `1,729` concurrent operations verified **linearizable (`Ok`)** by `porcupine`
  - `430 / 430` unique acknowledged writes verified durable
  - All 5 node logs (`1,745` entries) and KV maps identical post-heal

### Reproducible Benchmarks (`benchmarks/results/metrics.json`)

Measured on Windows (`go1.27.5 windows/amd64`) using `go run ./benchmarks/bench.go` (fixed seeds):

| Experiment | Trials | P50 (ms) | P95 (ms) | P99 (ms) | Max (ms) | Mean (ms) | Throughput (ops/s) |
|---|---:|---:|---:|---:|---:|---:|---:|
| `failover_5node_simnet` | 20 | 346.99 | 468.20 | 469.02 | 469.02 | 377.32 | — |
| `simnet_3node_0ms` | 200 | 0.00* | 0.57 | 1.10 | 1.21 | 0.17 | 5,842.79 |
| `simnet_5node_0ms` | 200 | 0.00* | 0.58 | 1.05 | 1.12 | 0.27 | 3,681.52 |
| `simnet_3node_10ms_rtt` | 100 | 11.35 | 12.08 | 12.76 | 13.01 | 11.35 | 88.07 |
| `simnet_5node_10ms_rtt` | 100 | 11.09 | 11.77 | 12.03 | 12.78 | 11.13 | 89.82 |
| `http_fsync_3node` | 60 | 7.99 | 10.36 | 12.37 | 12.37 | 7.87 | 127.08 |
| `http_fsync_5node` | 60 | 10.32 | 14.35 | 68.26 | 68.26 | 11.31 | 88.38 |

*\*Windows clock resolution rounds sub-0.5ms in-memory commits; see `mean_ms` for sub-millisecond average.*

**Fast Log Backup (`500` lagging entries):**
- Optimized (`XTerm` / `XIndex` / `XLen`): **`3` RPCs**
- Naive decrement-by-1: **`501` RPCs**
- Speedup: **`167.0×` fewer RPCs**

---

## Quickstart

### Run All Tests & Benchmarks

**PowerShell:**
```powershell
# On Windows, point CC to a 64-bit UCRT gcc (e.g. MSYS2) if needed for -race
$env:CC = "C:\msys64\ucrt64\bin\gcc.exe"
$env:CGO_ENABLED = "1"

go vet ./...
go test -race -v -count=1 ./...
go run ./benchmarks/bench.go

# Optional: longer chaos fuzzer run with custom seed
$env:RAFT_CHAOS_DURATION = "30s"
$env:RAFT_CHAOS_SEED = "42"
go test -race -v -count=1 ./tests -run TestChaos
```

**Bash:**
```bash
go vet ./...
go test -race -v -count=1 ./...
go run ./benchmarks/bench.go

# Optional: longer chaos fuzzer run with custom seed
RAFT_CHAOS_DURATION=30s RAFT_CHAOS_SEED=42 go test -race -v -count=1 ./tests -run TestChaos
```

### Launch a Local 3-Node Multi-Process Cluster

**PowerShell (run each node in its own terminal, or via `Start-Process`):**
```powershell
go build -o bin/raftnode.exe ./cmd/raftnode
go build -o bin/kvctl.exe ./cmd/kvctl

$peers = "0=http://127.0.0.1:9000,1=http://127.0.0.1:9001,2=http://127.0.0.1:9002"
$urls  = "http://127.0.0.1:9000,http://127.0.0.1:9001,http://127.0.0.1:9002"

Start-Process ./bin/raftnode.exe -ArgumentList "--id 0 --addr 127.0.0.1:9000 --peers $peers --data-dir ./data/n0"
Start-Process ./bin/raftnode.exe -ArgumentList "--id 1 --addr 127.0.0.1:9001 --peers $peers --data-dir ./data/n1"
Start-Process ./bin/raftnode.exe -ArgumentList "--id 2 --addr 127.0.0.1:9002 --peers $peers --data-dir ./data/n2"

./bin/kvctl.exe --peers $urls status
./bin/kvctl.exe --peers $urls put greeting "hello-raft"
./bin/kvctl.exe --peers $urls get greeting
./bin/kvctl.exe --peers $urls delete greeting
```

**Bash:**
```bash
go build -o bin/raftnode ./cmd/raftnode
go build -o bin/kvctl ./cmd/kvctl

PEERS="0=http://127.0.0.1:9000,1=http://127.0.0.1:9001,2=http://127.0.0.1:9002"
URLS="http://127.0.0.1:9000,http://127.0.0.1:9001,http://127.0.0.1:9002"

./bin/raftnode --id 0 --addr 127.0.0.1:9000 --peers "$PEERS" --data-dir ./data/n0 &
./bin/raftnode --id 1 --addr 127.0.0.1:9001 --peers "$PEERS" --data-dir ./data/n1 &
./bin/raftnode --id 2 --addr 127.0.0.1:9002 --peers "$PEERS" --data-dir ./data/n2 &

./bin/kvctl --peers "$URLS" status
./bin/kvctl --peers "$URLS" put greeting "hello-raft"
./bin/kvctl --peers "$URLS" get greeting
./bin/kvctl --peers "$URLS" delete greeting
```

Set `RAFT_DEBUG=1` to enable structured consensus trace logs (`[T=3 S=2 LEADER] ...`).
