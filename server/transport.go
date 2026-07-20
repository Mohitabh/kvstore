package server

import (
	"context"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/example/kvstore/proto"
)

// GRPCTransport implements raft.Transport over real gRPC connections,
// lazily dialing and caching a client per peer address.
type GRPCTransport struct {
	mu      sync.Mutex
	clients map[string]pb.RaftClient
}

func NewGRPCTransport() *GRPCTransport {
	return &GRPCTransport{clients: make(map[string]pb.RaftClient)}
}

func (t *GRPCTransport) client(addr string) (pb.RaftClient, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if c, ok := t.clients[addr]; ok {
		return c, nil
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	c := pb.NewRaftClient(conn)
	t.clients[addr] = c
	return c, nil
}

func (t *GRPCTransport) RequestVote(ctx context.Context, addr string, req *pb.RequestVoteRequest) (*pb.RequestVoteResponse, error) {
	c, err := t.client(addr)
	if err != nil {
		return nil, err
	}
	return c.RequestVote(ctx, req)
}

func (t *GRPCTransport) AppendEntries(ctx context.Context, addr string, req *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	c, err := t.client(addr)
	if err != nil {
		return nil, err
	}
	return c.AppendEntries(ctx, req)
}
