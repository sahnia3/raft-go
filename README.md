<div align="center">

# raft-go

### A minimal but correct implementation of the Raft consensus algorithm.

Three Raft nodes running a replicated key-value store. Leader election, log replication,
heartbeats, and follower redirection — all driven by HTTP+JSON RPC between nodes.

![Go](https://img.shields.io/badge/Go-1.22-00ADD8?style=flat-square&logo=go&logoColor=white)
![Tests](https://img.shields.io/badge/integration%20tests-4%20passing-22c55e?style=flat-square)
![Paper](https://img.shields.io/badge/spec-Ongaro%202014-7c3aed?style=flat-square)

</div>

---

## What this implements

Following Ongaro & Ousterhout (2014) §5.1–§5.4:

- **Leader election** with randomized timeouts to prevent split votes (§5.2)
- **Log replication** via `AppendEntries`, including consistency check + truncation (§5.3)
- **Commit safety**: only commit current-term entries with majority `matchIndex` (§5.4.2)
- **Election restriction**: vote only for candidates whose log is at least as up-to-date (§5.4.1)
- **State machine apply** decoupled from consensus via a buffered channel
- **Follower redirect** at the HTTP API layer with `X-Raft-Leader` hint

What's deliberately omitted to keep the implementation small:
- Log persistence to disk (everything is in memory; restarts wipe state)
- Snapshotting / log compaction (§7)
- Cluster membership changes (§6)
- TLS between peers
- Pre-vote optimization

## Architecture

```mermaid
flowchart LR
    subgraph node1[Node n1]
        R1[Raft state machine]
        K1[KV store]
        H1[HTTP :7001]
    end
    subgraph node2[Node n2]
        R2[Raft state machine]
        K2[KV store]
        H2[HTTP :7002]
    end
    subgraph node3[Node n3]
        R3[Raft state machine]
        K3[KV store]
        H3[HTTP :7003]
    end
    Client[Client] -->|PUT /kv/foo| H1
    H1 -.->|stepDown / vote| H2
    H2 -.->|heartbeat / append| H3
    H3 -.->|heartbeat / append| H1
    R1 -->|applyCh| K1
    R2 -->|applyCh| K2
    R3 -->|applyCh| K3
```

Each node serves both peer-RPC endpoints (`/raft/request_vote`, `/raft/append_entries`) and client-API endpoints (`/kv/{key}`, `/status`) on the same HTTP listener.

## Quickstart — three nodes on one machine

```bash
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

Within ~300 ms one of them logs `became leader`. Find the leader:

```bash
for port in 7001 7002 7003; do
  curl -s http://127.0.0.1:$port/status | jq '.id, .state, .term, .leader_id'
done
```

Write to the leader:

```bash
curl -X PUT http://127.0.0.1:7001/kv/foo -d 'bar'
# {"log_index":1}
```

Read from any node — the value has been replicated:

```bash
curl http://127.0.0.1:7002/kv/foo
# {"key":"foo","value":"bar"}
curl http://127.0.0.1:7003/kv/foo
# {"key":"foo","value":"bar"}
```

Write to a follower — gets redirected:

```bash
curl -i -X PUT http://127.0.0.1:7002/kv/baz -d 'qux'
# HTTP/1.1 421 Misdirected Request
# X-Raft-Leader: http://127.0.0.1:7001
```

Kill the leader. Within an election timeout (300–600 ms) the cluster picks a new one and `/kv/foo` is still readable from the survivors.

## API

| Method | Path | Behavior |
|---|---|---|
| `GET`    | `/status`     | Returns `{id, state, term, leader_id, commit_index, last_applied, log_len}` |
| `GET`    | `/kv/{key}`   | Reads from the local state machine (may lag the leader briefly) |
| `PUT`    | `/kv/{key}`   | Submits SET; returns `202 + {log_index}` on leader, `421 + X-Raft-Leader` on follower |
| `DELETE` | `/kv/{key}`   | Submits DEL; same redirect rules |
| `POST`   | `/raft/request_vote`   | Peer-only, RequestVote RPC |
| `POST`   | `/raft/append_entries` | Peer-only, AppendEntries RPC |

## Tests

```bash
go test ./test/... -v
```

| Test | Asserts |
|---|---|
| `TestLeaderElection`     | A 3-node cluster elects exactly one leader, all nodes agree on its ID |
| `TestReplication`        | 10 PUTs to the leader replicate to every follower's KV state machine |
| `TestNonLeaderRedirects` | A PUT to a follower returns 421 with `X-Raft-Leader` set to the leader's URL |
| `TestLeaderFailover`     | Killing the leader causes survivors to elect a new leader at a higher term |

The tests use real HTTP servers on ephemeral ports, real network calls, and real (very fast) timing config — no mocks.

## Repository layout

```
raft-go/
├── cmd/
│   └── raftd/main.go                  Entry point: flags, wiring, signal handling
├── internal/
│   ├── raft/
│   │   ├── raft.go                    Node, Config, Submit, Snapshot, NotLeaderError
│   │   ├── types.go                   LogEntry, RequestVote*, AppendEntries*
│   │   ├── loop.go                    runFollower / runCandidate / runLeader
│   │   └── rpc_handlers.go            Receiver-side HandleRequestVote / HandleAppendEntries
│   ├── transport/http.go              HTTP+JSON RPC client + handler registration
│   ├── store/kv.go                    KV state machine (Apply / Get / Snapshot)
│   └── server/server.go               Client-facing /kv + /status, apply loop
└── test/cluster_test.go               In-process 3-node integration tests
```

## Design notes

- **Single-goroutine state transitions.** The run loop owns all state changes. Outside callers (RPC handlers, `Submit`) take a brief lock to inspect or queue work but never drive the FSM directly.
- **One process, one node.** Each node runs its own HTTP listener; peer RPCs are just HTTP calls to other nodes. This is unrealistic for production but keeps the demo trivially debuggable.
- **In-memory log.** The log lives on the heap. A real implementation would persist to disk before responding to client writes (otherwise we lose the durability that Raft assumes).
- **Tight timing for tests.** Default election timeout is 300–600 ms; the test cluster runs at 100–200 ms with 20 ms heartbeats, so a full election + replication cycle finishes in under 200 ms.
- **`stopOnce sync.Once`** wraps channel close so test cleanup doesn't double-close.

## References

- Ongaro, D. & Ousterhout, J. (2014). *[In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf)*. USENIX ATC.
- The Raft paper authors' own [Go implementation](https://github.com/eliben/raft) was a valuable check on edge cases.

## License

MIT.
