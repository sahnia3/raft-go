// Package server hosts the client-facing HTTP API:
//   GET  /kv/{key}            — read value (any node, may be stale)
//   PUT  /kv/{key}            — write value (must hit leader)
//   DELETE /kv/{key}          — delete (must hit leader)
//   GET  /status              — node role, term, log length, leader hint
//
// Writes go through Raft.Submit. If this node isn't the leader the API returns
// 421 Misdirected Request with the known leader's URL in a header so clients
// can retry against the right node.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/sahnia3/raft-go/internal/raft"
	"github.com/sahnia3/raft-go/internal/store"
)

type Server struct {
	Node    *raft.Node
	Store   *store.KV
	PeerURL map[string]string // peer ID -> base URL, for redirect hints
}

func (s *Server) Routes(mux *http.ServeMux) {
	mux.HandleFunc("/kv/", s.handleKV)
	mux.HandleFunc("/status", s.handleStatus)
}

// RunApplyLoop drains committed entries into the KV state machine.
// Blocks until ctx is canceled.
func (s *Server) RunApplyLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case e := <-s.Node.ApplyChan():
			s.Store.Apply(e)
		}
	}
}

func (s *Server) handleStatus(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.Node.Snapshot())
}

func (s *Server) handleKV(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/kv/")
	if key == "" {
		http.Error(w, "missing key", http.StatusBadRequest)
		return
	}

	switch r.Method {
	case http.MethodGet:
		v, ok := s.Store.Get(key)
		if !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"key": key, "value": v})
	case http.MethodPut:
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<16))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		val := string(body)
		s.submit(w, store.EncodeSet(key, val))
	case http.MethodDelete:
		s.submit(w, store.EncodeDel(key))
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *Server) submit(w http.ResponseWriter, cmd string) {
	idx, err := s.Node.Submit(cmd)
	if err != nil {
		var nle *raft.NotLeaderError
		if errors.As(err, &nle) {
			if leaderURL, ok := s.PeerURL[nle.KnownLeader]; ok {
				w.Header().Set("X-Raft-Leader", leaderURL)
			}
			http.Error(w, err.Error(), http.StatusMisdirectedRequest)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]int{"log_index": idx})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
