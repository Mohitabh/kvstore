// Command kvserver runs a single node of the distributed key-value store.
// Each node serves both the internal Raft consensus RPCs and the
// client-facing KV RPCs on the same gRPC listener.
//
// Example, running a 3-node local cluster:
//
//	kvserver -id node1 -address 127.0.0.1:9001 \
//	         -peers node2=127.0.0.1:9002,node3=127.0.0.1:9003 -data-dir /tmp/kv1
//	kvserver -id node2 -address 127.0.0.1:9002 \
//	         -peers node1=127.0.0.1:9001,node3=127.0.0.1:9003 -data-dir /tmp/kv2
//	kvserver -id node3 -address 127.0.0.1:9003 \
//	         -peers node1=127.0.0.1:9001,node2=127.0.0.1:9002 -data-dir /tmp/kv3
package main

import (
	"flag"
	"log"
	"net"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	pb "github.com/example/kvstore/proto"
	"github.com/example/kvstore/raft"
	"github.com/example/kvstore/server"
	"github.com/example/kvstore/store"
)

func parsePeers(spec string) map[string]string {
	peers := make(map[string]string)
	if spec == "" {
		return peers
	}
	for _, pair := range strings.Split(spec, ",") {
		kv := strings.SplitN(pair, "=", 2)
		if len(kv) != 2 {
			log.Fatalf("invalid -peers entry %q, expected id=host:port", pair)
		}
		peers[kv[0]] = kv[1]
	}
	return peers
}

func main() {
	id := flag.String("id", "", "unique node ID (required)")
	address := flag.String("address", "127.0.0.1:9001", "address this node listens on")
	peersFlag := flag.String("peers", "", "comma-separated peer list, id=host:port,id=host:port,...")
	dataDir := flag.String("data-dir", "./data", "directory for durable Raft state")
	flag.Parse()

	if *id == "" {
		log.Fatal("-id is required")
	}
	peers := parsePeers(*peersFlag)

	st := store.New()
	transport := server.NewGRPCTransport()

	rf, err := raft.New(*id, peers, transport, *dataDir, st.Apply)
	if err != nil {
		log.Fatalf("failed to initialize raft node: %v", err)
	}

	srv := server.New(*id, peers, rf, st)

	lis, err := net.Listen("tcp", *address)
	if err != nil {
		log.Fatalf("failed to listen on %s: %v", *address, err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterRaftServer(grpcServer, srv)
	pb.RegisterKVServer(grpcServer, srv)
	reflection.Register(grpcServer)

	rf.Start()

	log.Printf("kvserver %s listening on %s (peers: %v)", *id, *address, peers)
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("grpc server stopped: %v", err)
	}
}
