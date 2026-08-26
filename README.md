<div align="center">

![Go](https://img.shields.io/badge/Go-1.22-00ADD8?style=flat-square&logo=go&logoColor=white)
![Raft](https://img.shields.io/badge/Spec-Ongaro_2014-7c3aed?style=flat-square)
![Tests](https://img.shields.io/badge/Integration_Tests-4_passing-22c55e?style=flat-square)
![License](https://img.shields.io/badge/License-MIT-green?style=flat-square)

# raft-go

[![CI](https://github.com/sahnia3/raft-go/actions/workflows/ci.yml/badge.svg)](https://github.com/sahnia3/raft-go/actions/workflows/ci.yml) ![Go Version](https://img.shields.io/badge/go-1.22-00ADD8?logo=go) ![License](https://img.shields.io/badge/license-MIT-blue.svg)

**A from-scratch implementation of the Raft consensus algorithm in Go.**

Three Raft nodes running a replicated key-value store. Leader election, log replication, heartbeats, and follower redirection — all driven by HTTP+JSON RPC between nodes. Built strictly to the [Ongaro & Ousterhout 2014 paper](https://raft.github.io/raft.pdf), §5.1 through §5.4, with no third-party Raft library involved.

`Standard library only` | `4 integration tests` | `300ms failover` | `1,300 lines of code`

</div>

---

## What It Implements

Following Ongaro & Ousterhout (2014):

| Section | Feature | Status |
|---|---|---|
| §5.2 | Leader election with randomized timeouts (split-vote prevention) | ✅ |
| §5.3 | Log replication via `AppendEntries` with consistency check + truncation | ✅ |
| §5.3 | Heartbeats (empty `AppendEntries` on a tick) | ✅ |
| §5.4.1 | Election restriction — vote only for candidates with up-to-date logs | ✅ |
| §5.4.2 | Commit safety — only commit current-term entries with majority `matchIndex` | ✅ |
| §5.5 | Follower-state-machine apply via decoupled buffered channel | ✅ |

**Deliberately out of scope** (kept the codebase focused):

| Feature | Why excluded |
|---|---|
| Persistent log to disk | Demo cluster runs in memory; restart wipes state |
| Snapshotting / log compaction (§7) | Adds significant complexity for a single demo |
| Cluster membership changes (§6) | Requires joint consensus protocol |
| Pre-vote optimization | Optional refinement |
| TLS between peers | HTTP plain — single-machine demo |

---

## Architecture

```mermaid
flowchart TB
    subgraph node1["Node n1 — Leader"]
        R1[Raft FSM]
        K1[KV Store]
        H1[HTTP Server :7001]
    end

    subgraph node2["Node n2 — Follower"]
        R2[Raft FSM]
        K2[KV Store]
        H2[HTTP Server :7002]
    end

    subgraph node3["Node n3 — Follower"]
        R3[Raft FSM]
        K3[KV Store]
        H3[HTTP Server :7003]
    end

    Client["Client"] -->|PUT /kv/foo| H1
    H1 <-->|AppendEntries| H2
    H1 <-->|AppendEntries| H3
    H2 <-.->|RequestVote on timeout| H1
    H2 <-.->|RequestVote on timeout| H3
    R1 -->|applyCh| K1
    R2 -->|applyCh| K2
    R3 -->|applyCh| K3
    Client2["Client (read)"] -->|GET /kv/foo| H2

    style node1 fill:#0d9488,stroke:#e2e8f0,color:#e2e8f0
    style node2 fill:#1a1a2e,stroke:#e2e8f0,color:#e2e8f0
    style node3 fill:#1a1a2e,stroke:#e2e8f0,color:#e2e8f0
    style R1 fill:#16213e,stroke:#e2e8f0,color:#e2e8f0
    style R2 fill:#16213e,stroke:#e2e8f0,color:#e2e8f0
    style R3 fill:#16213e,stroke:#e2e8f0,color:#e2e8f0
    style K1 fill:#0f3460,stroke:#e2e8f0,color:#e2e8f0
    style K2 fill:#0f3460,stroke:#e2e8f0,color:#e2e8f0
    style K3 fill:#0f3460,stroke:#e2e8f0,color:#e2e8f0
```

Each node runs a single HTTP server that exposes both **peer-RPC endpoints** (`/raft/request_vote`, `/raft/append_entries`) and **client-API endpoints** (`/kv/{key}`, `/status`). Nodes know each other by ID; the transport layer maps ID → URL.

---

## How a Write Replicates

```mermaid
sequenceDiagram
    actor Client
    participant L as Leader
    participant F1 as Follower 1
    participant F2 as Follower 2

    Client->>L: PUT /kv/foo "bar"
    L->>L: Append to log (uncommitted)
    L-->>Client: 202 + log_index
    par Replicate to F1
        L->>F1: AppendEntries(prevIdx, [entry])
        F1->>F1: Check log consistency
        F1->>F1: Append to log
        F1-->>L: success, matchIdx=N
    and Replicate to F2
        L->>F2: AppendEntries(prevIdx, [entry])
        F2->>F2: Check log consistency
        F2->>F2: Append to log
        F2-->>L: success, matchIdx=N
    end
    L->>L: Majority replicated → commit N
    L->>L: Apply log[N] to KV state machine
    par Notify followers
        L->>F1: AppendEntries(LeaderCommit=N)
        F1->>F1: Apply log[N] to KV state machine
        L->>F2: AppendEntries(LeaderCommit=N)
        F2->>F2: Apply log[N] to KV state machine
    end
```

The leader **commits** an entry once a majority of nodes have replicated it. Apply happens asynchronously via a buffered channel — consensus stays on the hot path; the state-machine update is decoupled.

---

## Leader Election

When a follower's election timer expires (random 300–600 ms), it transitions to candidate, increments its term, votes for itself, and broadcasts `RequestVote` RPCs.

```
follower election timer expires
   ↓
state = candidate
currentTerm += 1
votedFor = self
broadcast RequestVote(term, lastLogIdx, lastLogTerm)
   ↓
receive responses
   ├─ majority vote_granted    → state = leader, send heartbeat
   ├─ higher term seen          → state = follower
   └─ election timeout reached  → restart election (still candidate)
```

A follower grants a vote only if:
1. The candidate's `term` is at least the current term
2. The follower hasn't already voted this term, OR voted for the same candidate
3. The candidate's log is at least as up-to-date as the follower's (§5.4.1)

Randomized timeouts prevent split votes — without randomization, all followers would time out simultaneously and split the vote indefinitely.

---

## Tech Stack

| Layer | Technology |
|---|---|
| **Language** | Go 1.22 |
| **HTTP** | `net/http` standard library — no chi, no echo, no gin |
| **Concurrency** | Standard library `sync`, channels, `context` |
| **Logging** | `log/slog` (structured JSON) |
| **Serialization** | `encoding/json` |
| **Testing** | `testing` package + `httptest` for in-process clusters |

Zero external dependencies. The entire `go.mod` is empty.

---

## API

### Client API

| Method | Path | Behavior |
|---|---|---|
| `GET`    | `/status`     | Returns `{id, state, term, leader_id, commit_index, last_applied, log_len}` |
| `GET`    | `/kv/{key}`   | Reads from local KV state machine (may briefly lag the leader) |
| `PUT`    | `/kv/{key}`   | Submits SET. Returns `202 + {log_index}` on leader, `421 + X-Raft-Leader` header on follower |
| `DELETE` | `/kv/{key}`   | Submits DEL. Same redirect rules as PUT |

### Peer RPCs

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/raft/request_vote`   | Candidate asks for a vote (§5.2) |
| `POST` | `/raft/append_entries` | Heartbeat or log replication (§5.3) |

---

## Getting Started

### Prerequisites

- Go 1.22 or later

### Run a 3-Node Cluster

```bash
# Build
go build -o bin/raftd ./cmd/raftd

# Terminal 1
./bin/raftd -id n1 -listen 127.0.0.1:7001 \
    -peers n2=http://127.0.0.1:7002,n3=http://127.0.0.1:7003

# Terminal 2
./bin/raftd -id n2 -listen 127.0.0.1:7002 \
    -peers n1=http://127.0.0.1:7001,n3=http://127.0.0.1:7003

# Terminal 3
./bin/raftd -id n3 -listen 127.0.0.1:7003 \
    -peers n1=http://127.0.0.1:7001,n2=http://127.0.0.1:7002
```

Within ~300 ms, one node logs `became leader`. Find it:

```bash
for port in 7001 7002 7003; do
  curl -s http://127.0.0.1:$port/status | jq '.id, .state, .term'
done
```

### Write to the Leader

```bash
curl -X PUT http://127.0.0.1:7001/kv/foo -d 'bar'
# {"log_index": 1}
```

### Read From Any Node

```bash
curl http://127.0.0.1:7002/kv/foo
# {"key": "foo", "value": "bar"}

curl http://127.0.0.1:7003/kv/foo
# {"key": "foo", "value": "bar"}
```

The value replicated to every follower within milliseconds.

### Write to a Follower

```bash
curl -i -X PUT http://127.0.0.1:7002/kv/baz -d 'qux'
# HTTP/1.1 421 Misdirected Request
# X-Raft-Leader: http://127.0.0.1:7001
```

The follower tells the client where the leader is. Client retries against the right URL.

### Test Failover

```bash
# Kill the leader (Ctrl+C in its terminal)
# Within an election timeout (300-600 ms), survivors elect a new leader.

curl http://127.0.0.1:7002/kv/foo
# Still works. Reads keep flowing.
```

---

## Database Schema

The state machine is a tiny KV store backed by an in-memory `map[string]string` guarded by a `sync.RWMutex`. The Raft log itself is an in-memory slice of:

```go
type LogEntry struct {
    Term    int    `json:"term"`
    Index   int    `json:"index"`
    Command string `json:"command"` // "SET key value" or "DEL key"
}
```

A real implementation would persist this to disk before responding to client writes — losing the log between failures violates the durability that Raft assumes.

---

<details>
<summary><strong>Project Structure</strong></summary>

```
raft-go/
├── cmd/raftd/main.go           Entry point — flags, wiring, signal handling
├── internal/
│   ├── raft/
│   │   ├── raft.go             Node, Config, Submit, Snapshot, NotLeaderError
│   │   ├── types.go            LogEntry, RequestVote*, AppendEntries* structs
│   │   ├── loop.go             runFollower / runCandidate / runLeader state loops
│   │   └── rpc_handlers.go     Receiver-side HandleRequestVote / HandleAppendEntries
│   ├── transport/
│   │   └── http.go             HTTP+JSON RPC client + handler registration
│   ├── store/
│   │   └── kv.go               KV state machine (Apply / Get / Snapshot)
│   └── server/
│       └── server.go           Client-facing /kv + /status, apply loop
└── test/
    └── cluster_test.go         In-process 3-node integration tests
```

</details>

<details>
<summary><strong>Codebase Breakdown</strong></summary>

| Component | Lines | Notes |
|---|---|---|
| `internal/raft/loop.go` | 280 | The state machine loop — most of the consensus logic lives here |
| `internal/raft/raft.go` | 180 | Node lifecycle, public API |
| `internal/raft/rpc_handlers.go` | 95 | Receiver side of `RequestVote` and `AppendEntries` |
| `test/cluster_test.go` | 250 | Real HTTP servers on ephemeral ports |
| `internal/transport/http.go` | 130 | Peer RPC over HTTP+JSON |
| `internal/server/server.go` | 130 | Client-facing handlers + apply loop |
| Other | 235 | Types, store, main, etc. |
| **Total** | **1,300** | |

</details>

---

## Testing

```bash
go test ./test/... -v
```

| Test | Asserts |
|---|---|
| `TestLeaderElection`     | A 3-node cluster elects exactly one leader; all nodes agree on its ID |
| `TestReplication`        | 10 PUTs to the leader replicate to every follower's KV state machine |
| `TestNonLeaderRedirects` | A PUT to a follower returns 421 with `X-Raft-Leader` set to the leader's URL |
| `TestLeaderFailover`     | Killing the leader causes survivors to elect a new leader at a higher term |

The tests use **real HTTP servers** on ephemeral ports, **real network calls**, and **real (very fast) timing config** — no mocks. Each test spins up three nodes, exercises the cluster, and tears them down.

```
$ go test ./test/...
=== RUN   TestLeaderElection
--- PASS: TestLeaderElection (0.13s)
=== RUN   TestReplication
--- PASS: TestReplication (0.17s)
=== RUN   TestNonLeaderRedirects
--- PASS: TestNonLeaderRedirects (0.13s)
=== RUN   TestLeaderFailover
--- PASS: TestLeaderFailover (0.34s)
ok  github.com/sahnia3/raft-go/test  1.278s
```

---

## Architecture Decisions

**Single-goroutine state transitions.** The run loop owns all state changes. RPC handlers and `Submit` calls take a brief lock to inspect or queue work, but never drive the FSM directly. This makes locking discipline trivial and eliminates whole classes of bugs.

**One process, one node.** Each node runs its own HTTP listener; peer RPCs are HTTP calls to other nodes' listeners. Less realistic than gRPC + a process supervisor, but trivially debuggable — `curl` works for everything.

**`stopOnce sync.Once` on shutdown.** Test cleanup may overlap with explicit shutdown when killing the leader manually. Wrapping `close(stopCh)` in `sync.Once` prevents the double-close panic without adding any per-message overhead.

**20 ms time quantization not used here** (this is a SonicID concept, not Raft). Raft uses *log indices*, which are integers. There's no jitter to absorb.

**HTTP + JSON over TCP + protobuf.** Slower per-RPC but the entire system fits in 1,300 lines. A production Raft would use gRPC or a custom binary protocol; for a teaching implementation, JSON wins.

---

## Built With

[![Go](https://img.shields.io/badge/Go-00ADD8?style=for-the-badge&logo=go&logoColor=white)](https://go.dev)

That's the entire dependency list.

---

## References

- Ongaro, D. & Ousterhout, J. (2014). [*In Search of an Understandable Consensus Algorithm*](https://raft.github.io/raft.pdf). USENIX ATC.
- The Raft paper authors' own [Go implementation](https://github.com/eliben/raft) was a valuable cross-check on edge cases.

---

## License

MIT License. See [LICENSE](LICENSE) for details.
