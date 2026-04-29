package raft

import (
	"context"
	"sync"
	"time"
)

// Run is the single-threaded state machine loop. Call in a goroutine.
func (n *Node) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-n.stopCh:
			return
		default:
		}

		n.mu.Lock()
		st := n.state
		n.mu.Unlock()

		switch st {
		case Follower:
			n.runFollower(ctx)
		case Candidate:
			n.runCandidate(ctx)
		case Leader:
			n.runLeader(ctx)
		}
	}
}

// runFollower waits for a leader's heartbeats. If none arrive within an
// election timeout, transitions to Candidate.
func (n *Node) runFollower(ctx context.Context) {
	timeout := n.randomElectionTimeout()
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-n.stopCh:
			return
		case <-n.electionResetCh:
			// Heartbeat received or vote granted — reset the clock.
			if !timer.Stop() {
				<-timer.C
			}
			timer.Reset(n.randomElectionTimeout())
		case <-timer.C:
			n.mu.Lock()
			n.state = Candidate
			n.mu.Unlock()
			return
		}
	}
}

// runCandidate runs an election. Wins (becomes Leader), loses (steps down to
// Follower because someone else won), or times out (starts a new election).
func (n *Node) runCandidate(ctx context.Context) {
	n.mu.Lock()
	n.currentTerm++
	n.votedFor = n.cfg.ID
	term := n.currentTerm
	lastIdx, lastTerm := n.lastLogInfo()
	n.leaderID = ""
	peers := append([]string(nil), n.cfg.Peers...)
	n.mu.Unlock()

	n.logger.Info("election started", "term", term)

	votes := 1 // self-vote
	cluster := len(peers) + 1
	majority := cluster/2 + 1

	type voteResult struct {
		peer string
		resp *RequestVoteResponse
		err  error
	}
	resultCh := make(chan voteResult, len(peers))

	for _, p := range peers {
		go func(peer string) {
			rctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
			defer cancel()
			resp, err := n.transport.RequestVote(rctx, peer, RequestVoteRequest{
				Term:         term,
				CandidateID:  n.cfg.ID,
				LastLogIndex: lastIdx,
				LastLogTerm:  lastTerm,
			})
			resultCh <- voteResult{peer: peer, resp: resp, err: err}
		}(p)
	}

	timeout := time.NewTimer(n.randomElectionTimeout())
	defer timeout.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-n.stopCh:
			return
		case <-timeout.C:
			// Election timeout — restart by remaining a Candidate.
			return
		case <-n.stepDownCh:
			n.mu.Lock()
			n.state = Follower
			n.mu.Unlock()
			return
		case r := <-resultCh:
			if r.err != nil || r.resp == nil {
				continue
			}
			if r.resp.Term > term {
				// Stale — step down.
				n.mu.Lock()
				n.currentTerm = r.resp.Term
				n.votedFor = ""
				n.state = Follower
				n.mu.Unlock()
				return
			}
			if r.resp.VoteGranted {
				votes++
				if votes >= majority {
					n.becomeLeader()
					return
				}
			}
		}
	}
}

func (n *Node) becomeLeader() {
	n.mu.Lock()
	n.state = Leader
	n.leaderID = n.cfg.ID
	lastIdx := len(n.log) - 1
	n.nextIndex = make(map[string]int, len(n.cfg.Peers))
	n.matchIndex = make(map[string]int, len(n.cfg.Peers))
	for _, p := range n.cfg.Peers {
		n.nextIndex[p] = lastIdx + 1
		n.matchIndex[p] = 0
	}
	n.matchIndex[n.cfg.ID] = lastIdx
	term := n.currentTerm
	n.mu.Unlock()
	n.logger.Info("became leader", "term", term)
}

// runLeader sends heartbeats on a tick and replicates pending entries.
func (n *Node) runLeader(ctx context.Context) {
	tick := time.NewTicker(n.cfg.HeartbeatInterval)
	defer tick.Stop()

	// Initial heartbeat to assert leadership.
	n.broadcastAppendEntries(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-n.stopCh:
			return
		case <-n.stepDownCh:
			n.mu.Lock()
			n.state = Follower
			n.mu.Unlock()
			return
		case <-tick.C:
			n.broadcastAppendEntries(ctx)
		}
	}
}

// broadcastAppendEntries fans out replication RPCs and processes responses
// to advance commitIndex and demote on stale-term replies.
func (n *Node) broadcastAppendEntries(ctx context.Context) {
	n.mu.Lock()
	if n.state != Leader {
		n.mu.Unlock()
		return
	}
	term := n.currentTerm
	commitIdx := n.commitIndex
	peers := append([]string(nil), n.cfg.Peers...)
	// Snapshot per-peer state so the sends below don't hold the lock.
	peerNextIdx := make(map[string]int, len(peers))
	peerPrevTerm := make(map[string]int, len(peers))
	peerEntries := make(map[string][]LogEntry, len(peers))
	for _, p := range peers {
		ni := n.nextIndex[p]
		if ni < 1 {
			ni = 1
		}
		prevIdx := ni - 1
		var prevTerm int
		if prevIdx >= 0 && prevIdx < len(n.log) {
			prevTerm = n.log[prevIdx].Term
		}
		var entries []LogEntry
		if ni < len(n.log) {
			entries = append([]LogEntry(nil), n.log[ni:]...)
		}
		peerNextIdx[p] = ni
		peerPrevTerm[p] = prevTerm
		peerEntries[p] = entries
	}
	n.mu.Unlock()

	var wg sync.WaitGroup
	for _, p := range peers {
		wg.Add(1)
		go func(peer string) {
			defer wg.Done()
			ni := peerNextIdx[peer]
			req := AppendEntriesRequest{
				Term:         term,
				LeaderID:     n.cfg.ID,
				PrevLogIndex: ni - 1,
				PrevLogTerm:  peerPrevTerm[peer],
				Entries:      peerEntries[peer],
				LeaderCommit: commitIdx,
			}
			rctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			defer cancel()
			resp, err := n.transport.AppendEntries(rctx, peer, req)
			if err != nil || resp == nil {
				return
			}
			n.handleAppendEntriesResponse(peer, req, resp)
		}(p)
	}
	wg.Wait()
}

func (n *Node) handleAppendEntriesResponse(peer string, req AppendEntriesRequest, resp *AppendEntriesResponse) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if resp.Term > n.currentTerm {
		n.currentTerm = resp.Term
		n.votedFor = ""
		n.state = Follower
		n.leaderID = ""
		select {
		case n.stepDownCh <- struct{}{}:
		default:
		}
		return
	}
	if n.state != Leader || resp.Term != n.currentTerm {
		return
	}

	if resp.Success {
		newMatch := req.PrevLogIndex + len(req.Entries)
		if newMatch > n.matchIndex[peer] {
			n.matchIndex[peer] = newMatch
		}
		n.nextIndex[peer] = newMatch + 1
		n.advanceCommitIndex()
		return
	}
	// Conflict: walk back. resp.MatchIndex is the follower's hint.
	if resp.MatchIndex > 0 {
		n.nextIndex[peer] = resp.MatchIndex + 1
	} else if n.nextIndex[peer] > 1 {
		n.nextIndex[peer]--
	}
}

// advanceCommitIndex finds the highest N such that a majority of matchIndex[i]
// >= N AND log[N].Term == currentTerm (§5.4.2 — only commit current-term entries).
func (n *Node) advanceCommitIndex() {
	majority := (len(n.cfg.Peers)+1)/2 + 1
	for N := len(n.log) - 1; N > n.commitIndex; N-- {
		if n.log[N].Term != n.currentTerm {
			continue
		}
		count := 0
		for _, mi := range n.matchIndex {
			if mi >= N {
				count++
			}
		}
		if count >= majority {
			n.commitIndex = N
			n.applyCommitted()
			return
		}
	}
}

func (n *Node) applyCommitted() {
	for n.lastApplied < n.commitIndex {
		n.lastApplied++
		entry := n.log[n.lastApplied]
		// Non-blocking push; if the channel is full the consumer is too slow.
		select {
		case n.applyCh <- entry:
		default:
			n.logger.Warn("apply channel full, dropping entry", "index", entry.Index)
		}
	}
}

func (n *Node) lastLogInfo() (idx int, term int) {
	if len(n.log) == 0 {
		return 0, 0
	}
	last := n.log[len(n.log)-1]
	return last.Index, last.Term
}

func (n *Node) randomElectionTimeout() time.Duration {
	span := n.cfg.ElectionMax - n.cfg.ElectionMin
	return n.cfg.ElectionMin + time.Duration(n.rng.Int63n(int64(span)))
}
