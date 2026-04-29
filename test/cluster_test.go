// Package test exercises a 3-node cluster end-to-end. We spin up three real
// HTTP servers on ephemeral ports, connect them to each other via the HTTP
// transport, write commands to the leader, and verify they replicate to all
// three followers' state machines.
package test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sahnia3/raft-go/internal/raft"
	"github.com/sahnia3/raft-go/internal/server"
	"github.com/sahnia3/raft-go/internal/store"
	"github.com/sahnia3/raft-go/internal/transport"
)

type testNode struct {
	id   string
	url  string
	srv  *httptest.Server
	node *raft.Node
	kv   *store.KV
	api  *server.Server
}

func startCluster(t *testing.T, ids []string) []*testNode {
	t.Helper()

	// 1. Pre-allocate ephemeral listeners so each node knows every other's URL
	//    before any of them start.
	listeners := make(map[string]net.Listener, len(ids))
	urls := make(map[string]string, len(ids))
	for _, id := range ids {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		listeners[id] = l
		urls[id] = "http://" + l.Addr().String()
	}

	// 2. Build each node.
	nodes := make([]*testNode, 0, len(ids))
	for _, id := range ids {
		peerMap := make(map[string]string)
		peerIDs := []string{}
		for _, other := range ids {
			if other == id {
				continue
			}
			peerMap[other] = urls[other]
			peerIDs = append(peerIDs, other)
		}
		cfg := raft.DefaultConfig(id, peerIDs)
		// Use much faster timings for tests.
		cfg.HeartbeatInterval = 20 * time.Millisecond
		cfg.ElectionMin = 100 * time.Millisecond
		cfg.ElectionMax = 200 * time.Millisecond

		tr := transport.NewHTTPTransport(peerMap)
		node := raft.New(cfg, tr, nil)
		kv := store.New()
		api := &server.Server{Node: node, Store: kv, PeerURL: peerMap}

		mux := http.NewServeMux()
		transport.RegisterHandlers(mux, node)
		api.Routes(mux)

		srv := &httptest.Server{
			Listener: listeners[id],
			Config:   &http.Server{Handler: mux},
		}
		srv.Start()

		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		go node.Run(ctx)
		go api.RunApplyLoop(ctx)

		nodes = append(nodes, &testNode{id: id, url: urls[id], srv: srv, node: node, kv: kv, api: api})
	}

	t.Cleanup(func() {
		for _, n := range nodes {
			n.node.Stop()
			n.srv.Close()
		}
	})

	return nodes
}

// waitForLeader polls until exactly one node reports state=leader for the same
// term, or the timeout expires.
func waitForLeader(t *testing.T, nodes []*testNode, timeout time.Duration) *testNode {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var leader *testNode
		leaders := 0
		term := -1
		ok := true
		for _, n := range nodes {
			s := n.node.Snapshot()
			if s.State == "leader" {
				leaders++
				leader = n
				if term < 0 {
					term = s.Term
				} else if term != s.Term {
					ok = false
				}
			}
		}
		if leaders == 1 && ok {
			return leader
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("no leader elected within %v", timeout)
	return nil
}

func TestLeaderElection(t *testing.T) {
	nodes := startCluster(t, []string{"n1", "n2", "n3"})
	leader := waitForLeader(t, nodes, 3*time.Second)
	if leader == nil {
		t.Fatal("no leader")
	}
	// All three nodes should agree on the leader's ID.
	for _, n := range nodes {
		s := n.node.Snapshot()
		if s.LeaderID != leader.id {
			t.Errorf("node %s thinks leader is %q, expected %q", n.id, s.LeaderID, leader.id)
		}
	}
}

func TestReplication(t *testing.T) {
	nodes := startCluster(t, []string{"n1", "n2", "n3"})
	leader := waitForLeader(t, nodes, 3*time.Second)

	client := &http.Client{Timeout: 500 * time.Millisecond}

	// Submit 10 PUTs.
	want := map[string]string{}
	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("k%d", i)
		val := fmt.Sprintf("v%d", i)
		want[key] = val
		req, _ := http.NewRequest(http.MethodPut, leader.url+"/kv/"+key, strings.NewReader(val))
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("put: %v", err)
		}
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("put status: %d", resp.StatusCode)
		}
		resp.Body.Close()
	}

	// Wait for every node's KV state to converge to the expected map.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		converged := true
		for _, n := range nodes {
			snap := n.kv.Snapshot()
			if len(snap) != len(want) {
				converged = false
				break
			}
			for k, v := range want {
				if snap[k] != v {
					converged = false
					break
				}
			}
			if !converged {
				break
			}
		}
		if converged {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}

	for _, n := range nodes {
		t.Logf("node %s kv: %v", n.id, n.kv.Snapshot())
	}
	t.Fatal("nodes did not converge to expected KV state")
}

func TestNonLeaderRedirects(t *testing.T) {
	nodes := startCluster(t, []string{"n1", "n2", "n3"})
	leader := waitForLeader(t, nodes, 3*time.Second)

	// Find a follower.
	var follower *testNode
	for _, n := range nodes {
		if n.id != leader.id {
			follower = n
			break
		}
	}
	if follower == nil {
		t.Fatal("no follower")
	}

	client := &http.Client{Timeout: 500 * time.Millisecond}
	req, _ := http.NewRequest(http.MethodPut, follower.url+"/kv/foo", strings.NewReader("bar"))
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("put to follower: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusMisdirectedRequest {
		t.Errorf("expected 421, got %d", resp.StatusCode)
	}
	if got := resp.Header.Get("X-Raft-Leader"); got != leader.url {
		t.Errorf("X-Raft-Leader: want %q, got %q", leader.url, got)
	}
}

func TestLeaderFailover(t *testing.T) {
	nodes := startCluster(t, []string{"n1", "n2", "n3"})
	leader := waitForLeader(t, nodes, 3*time.Second)
	originalTerm := leader.node.Snapshot().Term

	// Stop the leader: close its HTTP server so its peers stop hearing from it.
	leader.node.Stop()
	leader.srv.Close()

	// Surviving nodes should elect a new leader.
	survivors := []*testNode{}
	for _, n := range nodes {
		if n.id != leader.id {
			survivors = append(survivors, n)
		}
	}
	newLeader := waitForLeader(t, survivors, 3*time.Second)
	if newLeader == nil {
		t.Fatal("no new leader after failover")
	}
	if newLeader.id == leader.id {
		t.Fatalf("new leader is the same as old leader: %s", newLeader.id)
	}
	newTerm := newLeader.node.Snapshot().Term
	if newTerm <= originalTerm {
		t.Errorf("new term %d should be > original term %d", newTerm, originalTerm)
	}
}
