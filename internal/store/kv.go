// Package store is a tiny key-value state machine. Commands are encoded as
// "SET key value" or "DEL key". The Raft node feeds committed entries in via
// Apply(), which is the canonical state machine interface.
package store

import (
	"strings"
	"sync"

	"github.com/sahnia3/raft-go/internal/raft"
)

type KV struct {
	mu sync.RWMutex
	m  map[string]string
}

func New() *KV {
	return &KV{m: make(map[string]string)}
}

// Apply executes a committed Raft entry against the state machine.
func (s *KV) Apply(entry raft.LogEntry) {
	op, key, val := parse(entry.Command)
	s.mu.Lock()
	defer s.mu.Unlock()
	switch op {
	case "SET":
		s.m[key] = val
	case "DEL":
		delete(s.m, key)
	}
}

func (s *KV) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.m[key]
	return v, ok
}

func (s *KV) Snapshot() map[string]string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string]string, len(s.m))
	for k, v := range s.m {
		out[k] = v
	}
	return out
}

// parse splits "SET k v" or "DEL k" into (op, key, val).
func parse(cmd string) (op, key, val string) {
	parts := strings.SplitN(cmd, " ", 3)
	if len(parts) < 2 {
		return "", "", ""
	}
	op = strings.ToUpper(parts[0])
	key = parts[1]
	if len(parts) == 3 {
		val = parts[2]
	}
	return op, key, val
}

// EncodeSet builds a SET command.
func EncodeSet(key, val string) string { return "SET " + key + " " + val }

// EncodeDel builds a DEL command.
func EncodeDel(key string) string { return "DEL " + key }
