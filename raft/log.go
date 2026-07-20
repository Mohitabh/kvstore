package raft

import (
	"sync"

	pb "github.com/example/kvstore/proto"
)

// Log is a 1-indexed, in-memory representation of the replicated log.
// entries[0] is unused (index 0 means "no entry / before the log begins"),
// matching the convention used throughout the Raft paper.
type Log struct {
	mu      sync.RWMutex
	entries []*pb.LogEntry
}

// NewLog builds a Log from previously persisted entries (entries[0] is the
// sentinel and is inserted automatically if missing).
func NewLog(persisted []*pb.LogEntry) *Log {
	l := &Log{entries: []*pb.LogEntry{{Index: 0, Term: 0}}}
	if len(persisted) > 0 {
		// persisted already includes the sentinel from a prior save.
		l.entries = persisted
	}
	return l
}

func (l *Log) LastIndex() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.entries[len(l.entries)-1].Index
}

func (l *Log) LastIndexAndTerm() (uint64, uint64) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	last := l.entries[len(l.entries)-1]
	return last.Index, last.Term
}

// TermAt returns the term of the entry at index, or 0 if index is 0 / out
// of range (index 0 is the "before the log" sentinel).
func (l *Log) TermAt(index uint64) uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if index == 0 || int(index) >= len(l.entries)+int(l.entries[0].Index) {
		if index == 0 {
			return 0
		}
	}
	pos := l.posForIndex(index)
	if pos < 0 || pos >= len(l.entries) {
		return 0
	}
	return l.entries[pos].Term
}

// posForIndex converts an absolute log index into a slice position,
// accounting for entries[0]'s index (normally 0).
func (l *Log) posForIndex(index uint64) int {
	base := l.entries[0].Index
	if index < base {
		return -1
	}
	return int(index - base)
}

func (l *Log) At(index uint64) *pb.LogEntry {
	l.mu.RLock()
	defer l.mu.RUnlock()
	pos := l.posForIndex(index)
	if pos <= 0 || pos >= len(l.entries) {
		return nil
	}
	return l.entries[pos]
}

// EntriesFrom returns a copy of all entries starting at index (inclusive).
func (l *Log) EntriesFrom(index uint64) []*pb.LogEntry {
	l.mu.RLock()
	defer l.mu.RUnlock()
	pos := l.posForIndex(index)
	if pos < 0 {
		pos = 1
	}
	if pos >= len(l.entries) {
		return nil
	}
	out := make([]*pb.LogEntry, len(l.entries)-pos)
	copy(out, l.entries[pos:])
	return out
}

// Entries returns the full underlying slice (including the sentinel) for
// persistence. Callers must not mutate the result.
func (l *Log) Entries() []*pb.LogEntry {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.entries
}

// Append adds a new entry authored by the leader at the given term,
// returning the entry with its assigned index filled in.
func (l *Log) Append(term uint64, cmd *pb.Command) *pb.LogEntry {
	l.mu.Lock()
	defer l.mu.Unlock()
	idx := l.entries[len(l.entries)-1].Index + 1
	entry := &pb.LogEntry{Term: term, Index: idx, Command: cmd}
	l.entries = append(l.entries, entry)
	return entry
}

// AppendAfter enforces the log-matching property: it truncates any existing
// entries that conflict with the incoming ones (same index, different term)
// and appends whatever new entries the leader sent, skipping ones that are
// already present and identical (so idempotent retries don't truncate a
// longer, already-matching suffix).
func (l *Log) AppendAfter(prevIndex uint64, newEntries []*pb.LogEntry) {
	l.mu.Lock()
	defer l.mu.Unlock()

	insertPos := l.posForIndex(prevIndex) + 1
	for i, ne := range newEntries {
		pos := insertPos + i
		if pos < len(l.entries) {
			if l.entries[pos].Term == ne.Term {
				continue // already have this exact entry
			}
			// Conflict: truncate everything from here on.
			l.entries = l.entries[:pos]
		}
		l.entries = append(l.entries, ne)
	}
}

// FirstIndexOfTerm returns the smallest log index whose entry has the given
// term (used to build the ConflictIndex hint for fast backtracking).
func (l *Log) FirstIndexOfTerm(term uint64) uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	for _, e := range l.entries {
		if e.Term == term {
			return e.Index
		}
	}
	return 1
}

// LastIndexOfTerm returns the greatest log index whose entry has the given
// term, or 0 if no such entry exists.
func (l *Log) LastIndexOfTerm(term uint64) uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var last uint64
	for _, e := range l.entries {
		if e.Term == term {
			last = e.Index
		}
	}
	return last
}
