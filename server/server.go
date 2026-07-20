// Package server exposes a Raft node and its backing KV store as gRPC
// services: the internal Raft service used for node-to-node consensus
// traffic, and the client-facing KV service used for Get/Put/Delete.
package server

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/example/kvstore/proto"
	"github.com/example/kvstore/raft"
	"github.com/example/kvstore/store"
)

const proposeTimeout = 2 * time.Second

// Server implements both pb.RaftServer (internal) and pb.KVServer (external
// client API) on top of a single Raft node + Store pair.
type Server struct {
	pb.UnimplementedRaftServer
	pb.UnimplementedKVServer

	id    string
	peers map[string]string
	rf    *raft.Raft
	store *store.Store
}

func New(id string, peers map[string]string, rf *raft.Raft, st *store.Store) *Server {
	return &Server{id: id, peers: peers, rf: rf, store: st}
}

// ---- Raft service (node <-> node) ----

func (s *Server) RequestVote(ctx context.Context, req *pb.RequestVoteRequest) (*pb.RequestVoteResponse, error) {
	return s.rf.HandleRequestVote(req), nil
}

func (s *Server) AppendEntries(ctx context.Context, req *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	return s.rf.HandleAppendEntries(req), nil
}

func (s *Server) InstallSnapshot(ctx context.Context, req *pb.InstallSnapshotRequest) (*pb.InstallSnapshotResponse, error) {
	return nil, status.Error(codes.Unimplemented, "snapshotting is not implemented in this build")
}

// ---- KV service (client <-> cluster) ----

func (s *Server) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	// Served locally; for strict linearizability a real deployment would
	// route reads through the leader (or use a lease/read-index scheme).
	// Kept simple here since the assignment's safety focus is on writes.
	val, ok := s.store.Get(req.Key)
	return &pb.GetResponse{Found: ok, Value: val}, nil
}

func (s *Server) Put(ctx context.Context, req *pb.PutRequest) (*pb.PutResponse, error) {
	if !s.rf.IsLeader() {
		return &pb.PutResponse{Success: false, LeaderHint: s.leaderAddr()}, nil
	}
	ctx, cancel := context.WithTimeout(ctx, proposeTimeout)
	defer cancel()
	err := s.rf.Propose(ctx, &pb.Command{Op: pb.Command_PUT, Key: req.Key, Value: req.Value})
	if err != nil {
		return &pb.PutResponse{Success: false, LeaderHint: s.leaderAddr()}, nil
	}
	return &pb.PutResponse{Success: true}, nil
}

func (s *Server) Delete(ctx context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	if !s.rf.IsLeader() {
		return &pb.DeleteResponse{Success: false, LeaderHint: s.leaderAddr()}, nil
	}
	ctx, cancel := context.WithTimeout(ctx, proposeTimeout)
	defer cancel()
	err := s.rf.Propose(ctx, &pb.Command{Op: pb.Command_DELETE, Key: req.Key})
	if err != nil {
		return &pb.DeleteResponse{Success: false, LeaderHint: s.leaderAddr()}, nil
	}
	return &pb.DeleteResponse{Success: true}, nil
}

func (s *Server) Status(ctx context.Context, req *pb.StatusRequest) (*pb.StatusResponse, error) {
	role, term, leaderID, commitIdx, lastApplied := s.rf.State()
	peers := make([]string, 0, len(s.peers))
	for id := range s.peers {
		peers = append(peers, id)
	}
	return &pb.StatusResponse{
		NodeId:      s.id,
		State:       role.String(),
		Term:        term,
		LeaderId:    leaderID,
		CommitIndex: commitIdx,
		LastApplied: lastApplied,
		Peers:       peers,
	}, nil
}

// leaderAddr resolves the current leader's client-facing address so a
// misdirected write can be redirected without the caller needing to know
// the whole cluster topology up front.
func (s *Server) leaderAddr() string {
	hint := s.rf.LeaderHint()
	if hint == "" {
		return ""
	}
	if hint == s.id {
		return "" // shouldn't happen (would imply IsLeader() lied), but be safe
	}
	return s.peers[hint]
}
