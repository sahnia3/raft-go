// Package transport provides an HTTP+JSON RPC transport between Raft peers.
// Each node runs a small HTTP server exposing /raft/request_vote and
// /raft/append_entries; the client side hits those endpoints on remote peers.
package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/sahnia3/raft-go/internal/raft"
)

// HTTPTransport is the client side. It maps peer ID to URL.
type HTTPTransport struct {
	peers  map[string]string
	client *http.Client
}

func NewHTTPTransport(peers map[string]string) *HTTPTransport {
	return &HTTPTransport{
		peers: peers,
		client: &http.Client{
			Timeout: 250 * time.Millisecond,
		},
	}
}

func (t *HTTPTransport) RequestVote(ctx context.Context, peer string, req raft.RequestVoteRequest) (*raft.RequestVoteResponse, error) {
	var resp raft.RequestVoteResponse
	if err := t.post(ctx, peer, "/raft/request_vote", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (t *HTTPTransport) AppendEntries(ctx context.Context, peer string, req raft.AppendEntriesRequest) (*raft.AppendEntriesResponse, error) {
	var resp raft.AppendEntriesResponse
	if err := t.post(ctx, peer, "/raft/append_entries", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (t *HTTPTransport) post(ctx context.Context, peer, path string, body any, out any) error {
	url, ok := t.peers[peer]
	if !ok {
		return fmt.Errorf("unknown peer %q", peer)
	}
	buf, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url+path, bytes.NewReader(buf))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := t.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("peer %s %s: %d %s", peer, path, resp.StatusCode, string(b))
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

// RegisterHandlers attaches the receiver-side handlers onto a mux.
func RegisterHandlers(mux *http.ServeMux, node *raft.Node) {
	mux.HandleFunc("/raft/request_vote", func(w http.ResponseWriter, r *http.Request) {
		var req raft.RequestVoteRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		resp := node.HandleRequestVote(req)
		writeJSON(w, resp)
	})
	mux.HandleFunc("/raft/append_entries", func(w http.ResponseWriter, r *http.Request) {
		var req raft.AppendEntriesRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		resp := node.HandleAppendEntries(req)
		writeJSON(w, resp)
	})
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
