// Package raft implements a working subset of the Raft consensus algorithm
// (Ongaro & Ousterhout, "In Search of an Understandable Consensus Algorithm")
// sufficient to back a replicated, linearizable key-value store:
//
//   - Leader election with randomized election timeouts to avoid split votes.
//   - Log replication with the AppendEntries consistency check (log matching
//     property) and fast conflict backtracking.
//   - Safety: at most one leader per term, leader completeness via the
//     "up-to-date log" election restriction, and commitment only of entries
//     from the leader's current term.
//   - Durable persistence of currentTerm, votedFor and the log before a node
//     grants a vote or acknowledges a replicated entry.
package raft

import (
	"context"
	"log"
	"math/rand"
	"sync"
	"time"

	pb "github.com/example/kvstore/proto"
)

// Role is the node's current position in the Raft state machine.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return "unknown"
	}
}

const (
	minElectionTimeout = 300 * time.Millisecond
	maxElectionTimeout = 600 * time.Millisecond
	heartbeatInterval  = 75 * time.Millisecond
)

// ApplyMsg is delivered to the state machine once a log entry has been
// committed by a majority of the cluster.
type ApplyMsg struct {
	Index   uint64
	Term    uint64
	Command *pb.Command
}

// ApplyFunc is supplied by the caller (the KV store) to apply committed
// commands to the state machine.
type ApplyFunc func(ApplyMsg)

// Raft is a single participant in the consensus group.
type Raft struct {
	mu sync.Mutex

	id    string
	peers map[string]string // peerID -> "host:port", excludes self

	transport Transport

	// Persistent state (must survive a crash/restart before being acted on).
	persister   *Persister
	currentTerm uint64
	votedFor    string
	logStore    *Log

	// Volatile state, all nodes.
	role               Role
	commitIndex        uint64
	lastApplied        uint64
	leaderID           string
	electionResetEvent time.Time

	// Volatile state, leaders only. Reinitialized after every election.
	nextIndex  map[string]uint64
	matchIndex map[string]uint64

	apply ApplyFunc

	// notifyCommit lets callers block until a specific log index has been
	// applied (used to make client writes linearizable from the caller's
	// point of view).
	notifyCommit map[uint64]chan struct{}

	stopCh chan struct{}
	rng    *rand.Rand
}

// New constructs a Raft node. peers maps peerID -> address for every other
// member of the cluster (not including this node).
func New(id string, peers map[string]string, transport Transport, dataDir string, apply ApplyFunc) (*Raft, error) {
	p, err := NewPersister(dataDir)
	if err != nil {
		return nil, err
	}
	state, err := p.Load()
	if err != nil {
		return nil, err
	}

	r := &Raft{
		id:           id,
		peers:        peers,
		transport:    transport,
		persister:    p,
		currentTerm:  state.CurrentTerm,
		votedFor:     state.VotedFor,
		logStore:     NewLog(state.Log),
		role:         Follower,
		apply:        apply,
		notifyCommit: make(map[uint64]chan struct{}),
		stopCh:       make(chan struct{}),
		rng:          rand.New(rand.NewSource(time.Now().UnixNano() ^ int64(hash(id)))),
	}
	// Seed the election clock at construction time (not the zero value).
	// Without this, a freshly (re)started node's "time since last heard
	// from a leader" is effectively infinite, so it would call an election
	// on its very first ~10ms timer tick instead of giving a live leader
	// heartbeatInterval-scale time to reach it — needlessly bumping the
	// term and disrupting an otherwise healthy leader on every restart.
	r.electionResetEvent = time.Now()
	return r, nil
}

func hash(s string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= 16777619
	}
	return h
}

// Start begins the election timer and the apply loop. It must be called
// once, after RPC handlers are wired up to the transport.
func (r *Raft) Start() {
	go r.electionTimerLoop()
}

func (r *Raft) randomElectionTimeout() time.Duration {
	span := maxElectionTimeout - minElectionTimeout
	return minElectionTimeout + time.Duration(r.rng.Int63n(int64(span)))
}

// electionTimerLoop fires a new election any time the timeout elapses
// without a heartbeat/vote reset, per the Raft leader-liveness rule.
func (r *Raft) electionTimerLoop() {
	timeout := r.randomElectionTimeout()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-r.stopCh:
			return
		case <-ticker.C:
			r.mu.Lock()
			elapsed := time.Since(r.electionResetEvent)
			role := r.role
			r.mu.Unlock()

			if role != Leader && elapsed >= timeout {
				r.startElection()
				timeout = r.randomElectionTimeout()
			}
		}
	}
}

// startElection converts this node to a Candidate and requests votes from
// every peer in parallel (Raft §5.2).
func (r *Raft) startElection() {
	r.mu.Lock()
	r.role = Candidate
	r.currentTerm++
	term := r.currentTerm
	r.votedFor = r.id
	r.electionResetEvent = time.Now()
	lastIdx, lastTerm := r.logStore.LastIndexAndTerm()
	r.persister.SaveMust(PersistentState{CurrentTerm: r.currentTerm, VotedFor: r.votedFor, Log: r.logStore.Entries()})
	log.Printf("[%s] starting election for term %d", r.id, term)
	r.mu.Unlock()

	votes := 1 // vote for self
	var voteMu sync.Mutex
	majority := len(r.peers)/2 + 1

	won := make(chan struct{}, 1)

	for peerID, addr := range r.peers {
		go func(peerID, addr string) {
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			resp, err := r.transport.RequestVote(ctx, addr, &pb.RequestVoteRequest{
				Term:         term,
				CandidateId:  r.id,
				LastLogIndex: lastIdx,
				LastLogTerm:  lastTerm,
			})
			if err != nil {
				return
			}

			r.mu.Lock()
			if resp.Term > r.currentTerm {
				r.becomeFollowerLocked(resp.Term)
				r.mu.Unlock()
				return
			}
			stillCandidate := r.role == Candidate && r.currentTerm == term
			r.mu.Unlock()
			if !stillCandidate || !resp.VoteGranted {
				return
			}

			voteMu.Lock()
			votes++
			v := votes
			voteMu.Unlock()

			if v == majority {
				select {
				case won <- struct{}{}:
				default:
				}
			}
		}(peerID, addr)
	}

	select {
	case <-won:
		r.becomeLeader(term)
	case <-time.After(maxElectionTimeout):
		// Election timed out without a majority; the timer loop will retry.
	}
}

// becomeFollowerLocked steps down and adopts a newer term. Caller must hold r.mu.
func (r *Raft) becomeFollowerLocked(term uint64) {
	if term > r.currentTerm {
		r.currentTerm = term
		r.votedFor = ""
		r.persister.SaveMust(PersistentState{CurrentTerm: r.currentTerm, VotedFor: r.votedFor, Log: r.logStore.Entries()})
	}
	r.role = Follower
	r.electionResetEvent = time.Now()
}

// becomeLeader initializes leader-only volatile state and kicks off the
// heartbeat/replication goroutines for each peer (Raft §5.3).
func (r *Raft) becomeLeader(term uint64) {
	r.mu.Lock()
	if r.role != Candidate || r.currentTerm != term {
		r.mu.Unlock()
		return // stale win, e.g. we already stepped down
	}
	r.role = Leader
	r.leaderID = r.id
	lastIdx := r.logStore.LastIndex()
	r.nextIndex = make(map[string]uint64)
	r.matchIndex = make(map[string]uint64)
	for peerID := range r.peers {
		r.nextIndex[peerID] = lastIdx + 1
		r.matchIndex[peerID] = 0
	}
	log.Printf("[%s] elected leader for term %d", r.id, term)
	r.mu.Unlock()

	for peerID, addr := range r.peers {
		go r.leaderReplicationLoop(peerID, addr, term)
	}
}

// leaderReplicationLoop periodically sends AppendEntries (log entries, or an
// empty heartbeat) to a single peer until this node is no longer leader of
// the given term.
func (r *Raft) leaderReplicationLoop(peerID, addr string, term uint64) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	r.replicateOnce(peerID, addr, term)
	for {
		select {
		case <-r.stopCh:
			return
		case <-ticker.C:
			r.mu.Lock()
			stillLeader := r.role == Leader && r.currentTerm == term
			r.mu.Unlock()
			if !stillLeader {
				return
			}
			r.replicateOnce(peerID, addr, term)
		}
	}
}

func (r *Raft) replicateOnce(peerID, addr string, term uint64) {
	r.mu.Lock()
	if r.role != Leader || r.currentTerm != term {
		r.mu.Unlock()
		return
	}
	nextIdx := r.nextIndex[peerID]
	prevIdx := nextIdx - 1
	prevTerm := r.logStore.TermAt(prevIdx)
	entries := r.logStore.EntriesFrom(nextIdx)
	commitIdx := r.commitIndex
	r.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	resp, err := r.transport.AppendEntries(ctx, addr, &pb.AppendEntriesRequest{
		Term:         term,
		LeaderId:     r.id,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: commitIdx,
	})
	if err != nil {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if resp.Term > r.currentTerm {
		r.becomeFollowerLocked(resp.Term)
		return
	}
	if r.role != Leader || r.currentTerm != term {
		return
	}

	if resp.Success {
		matched := prevIdx + uint64(len(entries))
		if matched > r.matchIndex[peerID] {
			r.matchIndex[peerID] = matched
		}
		r.nextIndex[peerID] = matched + 1
		r.advanceCommitIndexLocked()
		return
	}

	// AppendEntries failed the log-matching check. Back off using the
	// follower's conflict hint so future retries converge in O(1) round
	// trips per differing term rather than one entry at a time.
	if resp.ConflictTerm != 0 {
		idx := r.logStore.LastIndexOfTerm(resp.ConflictTerm)
		if idx > 0 {
			r.nextIndex[peerID] = idx + 1
		} else {
			r.nextIndex[peerID] = resp.ConflictIndex
		}
	} else {
		r.nextIndex[peerID] = resp.ConflictIndex
	}
	if r.nextIndex[peerID] < 1 {
		r.nextIndex[peerID] = 1
	}
}

// advanceCommitIndexLocked implements the commitment rule from Raft §5.4.2:
// a leader may only advance commitIndex to N if a majority of matchIndex
// values are >= N *and* log[N].term == currentTerm (entries from prior
// terms are only committed indirectly, as a byproduct of committing a later
// entry). Caller must hold r.mu.
func (r *Raft) advanceCommitIndexLocked() {
	majority := len(r.peers)/2 + 1
	lastIdx := r.logStore.LastIndex()

	for n := lastIdx; n > r.commitIndex; n-- {
		if r.logStore.TermAt(n) != r.currentTerm {
			continue
		}
		count := 1 // self
		for peerID := range r.peers {
			if r.matchIndex[peerID] >= n {
				count++
			}
		}
		if count >= majority {
			r.commitIndex = n
			r.applyCommittedLocked()
			break
		}
	}
}

func (r *Raft) applyCommittedLocked() {
	for r.lastApplied < r.commitIndex {
		r.lastApplied++
		entry := r.logStore.At(r.lastApplied)
		if entry != nil && r.apply != nil {
			msg := ApplyMsg{Index: entry.Index, Term: entry.Term, Command: entry.Command}
			go r.apply(msg)
		}
		if ch, ok := r.notifyCommit[r.lastApplied]; ok {
			close(ch)
			delete(r.notifyCommit, r.lastApplied)
		}
	}
}

// Stop halts all background goroutines belonging to this node.
func (r *Raft) Stop() {
	close(r.stopCh)
}

// State returns a snapshot of the node's current view for status reporting.
func (r *Raft) State() (role Role, term uint64, leaderID string, commitIndex, lastApplied uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.role, r.currentTerm, r.leaderID, r.commitIndex, r.lastApplied
}

// IsLeader reports whether this node currently believes itself to be leader.
func (r *Raft) IsLeader() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.role == Leader
}
