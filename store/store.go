// Package store implements the replicated state machine: a simple
// in-memory key-value map that is mutated only by applying committed Raft
// log entries, which is what gives every node in the cluster the same view
// of the data (linearizable reads from the leader, eventually-consistent
// reads if served from a follower).
package store

import (
	"sync"

	pb "github.com/example/kvstore/proto"
	"github.com/example/kvstore/raft"
)

type Store struct {
	mu   sync.RWMutex
	data map[string][]byte
}

func New() *Store {
	return &Store{data: make(map[string][]byte)}
}

// Get is a local read; callers needing linearizability should only issue
// reads against the current leader.
func (s *Store) Get(key string) ([]byte, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	return v, ok
}

// Apply is the raft.ApplyFunc wired into the Raft node: it is invoked once
// per committed log entry, in log order, and is the *only* place that
// mutates the map, which keeps every replica's state machine deterministic.
func (s *Store) Apply(msg raft.ApplyMsg) {
	if msg.Command == nil {
		return
	}
	switch msg.Command.Op {
	case pb.Command_PUT:
		s.mu.Lock()
		s.data[msg.Command.Key] = msg.Command.Value
		s.mu.Unlock()
	case pb.Command_DELETE:
		s.mu.Lock()
		delete(s.data, msg.Command.Key)
		s.mu.Unlock()
	case pb.Command_NOOP:
		// no-op entries are used only to help a new leader commit prior
		// terms' entries; nothing to apply.
	}
}

// Len reports the number of keys currently stored (useful for status/debug).
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}
