package raft

// HandleRequestVote implements the receiver side of RequestVote (§5.2).
func (n *Node) HandleRequestVote(req RequestVoteRequest) RequestVoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	resp := RequestVoteResponse{Term: n.currentTerm, VoteGranted: false}

	if req.Term < n.currentTerm {
		return resp
	}
	if req.Term > n.currentTerm {
		n.currentTerm = req.Term
		n.votedFor = ""
		n.state = Follower
		n.leaderID = ""
	}

	// Candidate's log must be at least as up-to-date as ours (§5.4.1).
	lastIdx, lastTerm := n.lastLogInfo()
	upToDate := req.LastLogTerm > lastTerm ||
		(req.LastLogTerm == lastTerm && req.LastLogIndex >= lastIdx)

	if (n.votedFor == "" || n.votedFor == req.CandidateID) && upToDate {
		n.votedFor = req.CandidateID
		resp.VoteGranted = true
		select {
		case n.electionResetCh <- struct{}{}:
		default:
		}
	}
	resp.Term = n.currentTerm
	return resp
}

// HandleAppendEntries implements the receiver side of AppendEntries (§5.3).
// Heartbeats arrive as requests with Entries == nil.
func (n *Node) HandleAppendEntries(req AppendEntriesRequest) AppendEntriesResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	resp := AppendEntriesResponse{Term: n.currentTerm, Success: false}

	if req.Term < n.currentTerm {
		return resp
	}
	if req.Term > n.currentTerm {
		n.currentTerm = req.Term
		n.votedFor = ""
	}
	// Recognize the sender as leader.
	n.state = Follower
	n.leaderID = req.LeaderID
	resp.Term = n.currentTerm

	// Reset election timer.
	select {
	case n.electionResetCh <- struct{}{}:
	default:
	}

	// Log consistency check: do we have an entry at PrevLogIndex with PrevLogTerm?
	if req.PrevLogIndex >= len(n.log) {
		resp.MatchIndex = len(n.log) - 1
		return resp
	}
	if req.PrevLogIndex >= 0 && n.log[req.PrevLogIndex].Term != req.PrevLogTerm {
		// Truncate any conflicting entries from PrevLogIndex onward and tell
		// the leader where to back up to.
		n.log = n.log[:req.PrevLogIndex]
		resp.MatchIndex = len(n.log) - 1
		return resp
	}

	// Append new entries, overwriting any conflict.
	for i, e := range req.Entries {
		idx := req.PrevLogIndex + 1 + i
		if idx < len(n.log) {
			if n.log[idx].Term != e.Term {
				n.log = n.log[:idx]
				n.log = append(n.log, e)
			}
			// else: identical entry, skip.
		} else {
			n.log = append(n.log, e)
		}
	}

	// Advance commit index if the leader's is higher.
	if req.LeaderCommit > n.commitIndex {
		newCommit := req.LeaderCommit
		if last := len(n.log) - 1; last < newCommit {
			newCommit = last
		}
		n.commitIndex = newCommit
		n.applyCommitted()
	}

	resp.Success = true
	resp.MatchIndex = len(n.log) - 1
	return resp
}
