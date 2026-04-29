// Package raft implements a minimal but correct subset of the Raft consensus
// algorithm (Ongaro & Ousterhout, 2014). Single-process per node, in-memory log,
// HTTP-JSON transport. Sufficient for a 3-node demo cluster running a KV store.
//
// Design notes:
//   - All state transitions go through one goroutine (the run loop) to keep
//     locking simple. Outside callers (HTTP handlers) hold the lock briefly to
//     read state and queue commands.
//   - Election timeouts and heartbeat intervals are randomized per node to
//     reduce split votes (per the paper's recommendation).
//   - The `applyCh` decouples commit from apply: the run loop pushes committed
//     entries into the channel; a separate apply loop in the consumer handles
//     state machine updates without blocking the consensus path.
package raft

import (
	"context"
	"log/slog"
	"math/rand"
	"sync"
	"time"
)

// Transport abstracts the RPC layer. Each peer is reachable by ID.
type Transport interface {
	RequestVote(ctx context.Context, peer string, req RequestVoteRequest) (*RequestVoteResponse, error)
	AppendEntries(ctx context.Context, peer string, req AppendEntriesRequest) (*AppendEntriesResponse, error)
}

// Config tunes the Raft timings. Defaults are paper-recommended.
type Config struct {
	ID                string
	Peers             []string // peer IDs (this node not included)
	HeartbeatInterval time.Duration
	ElectionMin       time.Duration
	ElectionMax       time.Duration
}

func DefaultConfig(id string, peers []string) Config {
	return Config{
		ID:                id,
		Peers:             peers,
		HeartbeatInterval: 50 * time.Millisecond,
		ElectionMin:       300 * time.Millisecond,
		ElectionMax:       600 * time.Millisecond,
	}
}

// Node is a single Raft server.
type Node struct {
	cfg       Config
	transport Transport
	logger    *slog.Logger

	mu sync.Mutex
	// Persistent state — would be on disk in a real impl. We keep it in memory.
	currentTerm int
	votedFor    string
	log         []LogEntry // 1-indexed: log[0] is a dummy entry

	// Volatile state.
	state       State
	commitIndex int
	lastApplied int

	// Leader-only volatile state, indexed by peer ID.
	nextIndex  map[string]int
	matchIndex map[string]int

	// Plumbing.
	leaderID        string
	electionResetCh chan struct{}
	stepDownCh      chan struct{}
	commandQueue    []pendingCommand
	applyCh         chan LogEntry
	stopCh          chan struct{}
	stopOnce        sync.Once
	rng             *rand.Rand
}

type pendingCommand struct {
	cmd  string
	done chan int // receives the index it was placed at, or -1 on failure
}

// New constructs a node. Caller must call Run() to start the loop.
func New(cfg Config, t Transport, logger *slog.Logger) *Node {
	if logger == nil {
		logger = slog.Default()
	}
	return &Node{
		cfg:             cfg,
		transport:       t,
		logger:          logger.With("node", cfg.ID),
		state:           Follower,
		log:             []LogEntry{{Term: 0, Index: 0, Command: ""}}, // sentinel
		nextIndex:       make(map[string]int),
		matchIndex:      make(map[string]int),
		electionResetCh: make(chan struct{}, 1),
		stepDownCh:      make(chan struct{}, 1),
		applyCh:         make(chan LogEntry, 256),
		stopCh:          make(chan struct{}),
		rng:             rand.New(rand.NewSource(time.Now().UnixNano() + int64(hash(cfg.ID)))),
	}
}

// ApplyChan returns the channel of committed entries that consumers should
// apply to their state machine in order.
func (n *Node) ApplyChan() <-chan LogEntry { return n.applyCh }

// Stop halts the node loop. Idempotent — safe to call multiple times,
// useful when test cleanup may overlap with explicit shutdown.
func (n *Node) Stop() {
	n.stopOnce.Do(func() { close(n.stopCh) })
}

// Submit asks the leader to replicate a command. Returns the log index it was
// queued at, or -1 with err if this node is not the leader.
func (n *Node) Submit(cmd string) (int, error) {
	n.mu.Lock()
	if n.state != Leader {
		leaderID := n.leaderID
		n.mu.Unlock()
		return -1, &NotLeaderError{KnownLeader: leaderID}
	}
	idx := len(n.log)
	n.log = append(n.log, LogEntry{Term: n.currentTerm, Index: idx, Command: cmd})
	n.matchIndex[n.cfg.ID] = idx
	n.mu.Unlock()
	return idx, nil
}

// Snapshot returns a small status struct for /status endpoints.
type Snapshot struct {
	ID          string `json:"id"`
	State       string `json:"state"`
	Term        int    `json:"term"`
	LeaderID    string `json:"leader_id"`
	CommitIndex int    `json:"commit_index"`
	LastApplied int    `json:"last_applied"`
	LogLen      int    `json:"log_len"`
}

func (n *Node) Snapshot() Snapshot {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Snapshot{
		ID:          n.cfg.ID,
		State:       n.state.String(),
		Term:        n.currentTerm,
		LeaderID:    n.leaderID,
		CommitIndex: n.commitIndex,
		LastApplied: n.lastApplied,
		LogLen:      len(n.log) - 1, // exclude sentinel
	}
}

// NotLeaderError is returned from Submit when this node isn't the leader.
type NotLeaderError struct {
	KnownLeader string
}

func (e *NotLeaderError) Error() string {
	if e.KnownLeader == "" {
		return "not leader; no leader known"
	}
	return "not leader; known leader is " + e.KnownLeader
}

// hash is a tiny string hash used only to seed the RNG differently per node.
func hash(s string) uint32 {
	var h uint32 = 2166136261
	for _, c := range s {
		h = (h ^ uint32(c)) * 16777619
	}
	return h
}
