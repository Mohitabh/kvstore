package raft

import (
	"context"
	"errors"
	"time"

	pb "github.com/example/kvstore/proto"
)

// Transport abstracts the network layer so raft.Raft never depends on gRPC
// directly. The production implementation (server.GRPCTransport) dials
// peers with grpc-go and Protocol Buffer-encoded messages.
type Transport interface {
	RequestVote(ctx context.Context, addr string, req *pb.RequestVoteRequest) (*pb.RequestVoteResponse, error)
	AppendEntries(ctx context.Context, addr string, req *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error)
}

// ErrNotLeader is returned by Propose when this node cannot accept writes.
var ErrNotLeader = errors.New("raft: not the leader")

// HandleRequestVote implements the RequestVote RPC receiver logic (Raft
// Figure 2). It is called by the gRPC server when a peer asks for our vote.
func (r *Raft) HandleRequestVote(req *pb.RequestVoteRequest) *pb.RequestVoteResponse {
	r.mu.Lock()
	defer r.mu.Unlock()

	if req.Term > r.currentTerm {
		r.becomeFollowerLocked(req.Term)
	}

	resp := &pb.RequestVoteResponse{Term: r.currentTerm, VoteGranted: false}

	if req.Term < r.currentTerm {
		return resp // reject stale candidates
	}

	// Election restriction (§5.4.1): only grant a vote if the candidate's
	// log is at least as up-to-date as ours, which guarantees leader
	// completeness (a new leader always holds every committed entry).
	lastIdx, lastTerm := r.logStore.LastIndexAndTerm()
	candidateUpToDate := req.LastLogTerm > lastTerm ||
		(req.LastLogTerm == lastTerm && req.LastLogIndex >= lastIdx)

	canVote := r.votedFor == "" || r.votedFor == req.CandidateId
	if canVote && candidateUpToDate {
		r.votedFor = req.CandidateId
		r.persister.SaveMust(PersistentState{CurrentTerm: r.currentTerm, VotedFor: r.votedFor, Log: r.logStore.Entries()})
		r.electionResetEvent = time.Now() // granting a vote also resets our timer
		resp.VoteGranted = true
	}
	return resp
}

// HandleAppendEntries implements the AppendEntries RPC receiver logic,
// including the log-matching consistency check and fast conflict-index
// backtracking (Raft Figure 2 + the optimization from §5.3).
func (r *Raft) HandleAppendEntries(req *pb.AppendEntriesRequest) *pb.AppendEntriesResponse {
	r.mu.Lock()
	defer r.mu.Unlock()

	if req.Term > r.currentTerm {
		r.becomeFollowerLocked(req.Term)
	}

	resp := &pb.AppendEntriesResponse{Term: r.currentTerm}

	if req.Term < r.currentTerm {
		resp.Success = false
		return resp // stale leader
	}

	// A valid leader for our term: reset the election timer and (if we were
	// a candidate for this term, or a stray leader) revert to follower.
	r.role = Follower
	r.leaderID = req.LeaderId
	r.electionResetEvent = time.Now()

	// Log matching property check.
	if req.PrevLogIndex > 0 {
		if r.logStore.LastIndex() < req.PrevLogIndex {
			resp.Success = false
			resp.ConflictIndex = r.logStore.LastIndex() + 1
			resp.ConflictTerm = 0
			return resp
		}
		termAtPrev := r.logStore.TermAt(req.PrevLogIndex)
		if termAtPrev != req.PrevLogTerm {
			resp.Success = false
			resp.ConflictTerm = termAtPrev
			resp.ConflictIndex = r.logStore.FirstIndexOfTerm(termAtPrev)
			return resp
		}
	}

	// Append new entries, truncating any conflicting suffix first (§5.3).
	if len(req.Entries) > 0 {
		r.logStore.AppendAfter(req.PrevLogIndex, req.Entries)
		r.persister.SaveMust(PersistentState{CurrentTerm: r.currentTerm, VotedFor: r.votedFor, Log: r.logStore.Entries()})
	}

	if req.LeaderCommit > r.commitIndex {
		lastNew := req.PrevLogIndex + uint64(len(req.Entries))
		if req.LeaderCommit < lastNew {
			r.commitIndex = req.LeaderCommit
		} else {
			r.commitIndex = lastNew
		}
		r.applyCommittedLocked()
	}

	resp.Success = true
	return resp
}

// Propose appends a new command to the leader's log and blocks until the
// entry has been committed (replicated to a majority) and applied to the
// local state machine, or until the context is cancelled / leadership is
// lost. It returns ErrNotLeader immediately if this node isn't the leader.
func (r *Raft) Propose(ctx context.Context, cmd *pb.Command) error {
	r.mu.Lock()
	if r.role != Leader {
		r.mu.Unlock()
		return ErrNotLeader
	}
	entry := r.logStore.Append(r.currentTerm, cmd)
	r.persister.SaveMust(PersistentState{CurrentTerm: r.currentTerm, VotedFor: r.votedFor, Log: r.logStore.Entries()})

	done := make(chan struct{})
	r.notifyCommit[entry.Index] = done
	term := r.currentTerm
	r.mu.Unlock()

	// Nudge replication immediately rather than waiting for the next
	// heartbeat tick, so writes commit quickly under low load.
	r.mu.Lock()
	for peerID, addr := range r.peers {
		go r.replicateOnce(peerID, addr, term)
	}
	r.mu.Unlock()

	select {
	case <-done:
		r.mu.Lock()
		stillLeaderSameTerm := r.role == Leader && r.currentTerm == term
		r.mu.Unlock()
		if !stillLeaderSameTerm {
			return ErrNotLeader
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// LeaderHint returns the ID of the node this node currently believes to be
// leader, for redirecting misdirected client requests.
func (r *Raft) LeaderHint() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.leaderID
}
