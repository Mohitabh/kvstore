// Command kvctl is a small CLI client for the distributed key-value store.
// It can be pointed at any node in the cluster; write requests that land on
// a non-leader are automatically retried against the leader hint returned
// by the server.
//
// Usage:
//
//	kvctl -address 127.0.0.1:9001 put foo bar
//	kvctl -address 127.0.0.1:9001 get foo
//	kvctl -address 127.0.0.1:9001 delete foo
//	kvctl -address 127.0.0.1:9001 status
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/example/kvstore/proto"
)

func dial(addr string) pb.KVClient {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("failed to dial %s: %v", addr, err)
	}
	return pb.NewKVClient(conn)
}

func main() {
	address := flag.String("address", "127.0.0.1:9001", "address of any node in the cluster")
	flag.Parse()

	args := flag.Args()
	if len(args) < 1 {
		fmt.Println("usage: kvctl -address host:port <get|put|delete|status> [args...]")
		os.Exit(1)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	addr := *address
	client := dial(addr)

	switch args[0] {
	case "get":
		if len(args) != 2 {
			log.Fatal("usage: kvctl get <key>")
		}
		resp, err := client.Get(ctx, &pb.GetRequest{Key: args[1]})
		must(err)
		if !resp.Found {
			fmt.Println("(not found)")
			return
		}
		fmt.Println(string(resp.Value))

	case "put":
		if len(args) != 3 {
			log.Fatal("usage: kvctl put <key> <value>")
		}
		for attempt := 0; attempt < 5; attempt++ {
			resp, err := client.Put(ctx, &pb.PutRequest{Key: args[1], Value: []byte(args[2])})
			must(err)
			if resp.Success {
				fmt.Println("OK")
				return
			}
			if resp.LeaderHint == "" {
				log.Fatal("write failed: no leader currently known, try again shortly")
			}
			fmt.Printf("redirecting to leader at %s\n", resp.LeaderHint)
			addr = resp.LeaderHint
			client = dial(addr)
		}
		log.Fatal("write failed after following redirects; cluster may be electing a leader")

	case "delete":
		if len(args) != 2 {
			log.Fatal("usage: kvctl delete <key>")
		}
		for attempt := 0; attempt < 5; attempt++ {
			resp, err := client.Delete(ctx, &pb.DeleteRequest{Key: args[1]})
			must(err)
			if resp.Success {
				fmt.Println("OK")
				return
			}
			if resp.LeaderHint == "" {
				log.Fatal("delete failed: no leader currently known, try again shortly")
			}
			fmt.Printf("redirecting to leader at %s\n", resp.LeaderHint)
			addr = resp.LeaderHint
			client = dial(addr)
		}
		log.Fatal("delete failed after following redirects; cluster may be electing a leader")

	case "status":
		resp, err := client.Status(ctx, &pb.StatusRequest{})
		must(err)
		fmt.Printf("node:         %s\n", resp.NodeId)
		fmt.Printf("state:        %s\n", resp.State)
		fmt.Printf("term:         %d\n", resp.Term)
		fmt.Printf("leader:       %s\n", resp.LeaderId)
		fmt.Printf("commit index: %d\n", resp.CommitIndex)
		fmt.Printf("last applied: %d\n", resp.LastApplied)
		fmt.Printf("peers:        %v\n", resp.Peers)

	default:
		fmt.Printf("unknown command %q\n", args[0])
		os.Exit(1)
	}
}

func must(err error) {
	if err != nil {
		log.Fatalf("rpc error: %v", err)
	}
}
