# Distributed Key-Value Store (Raft · gRPC · Protobuf)

A fault-tolerant, replicated key-value store. A cluster of nodes agrees on a
single, ordered sequence of writes using a from-scratch implementation of
the **Raft** consensus algorithm, replicates that log over **gRPC**, and
serializes every message with **Protocol Buffers**.

## What's implemented

- **Leader election** with randomized election timeouts (300–600ms) to
  avoid split votes, and a fixed 75ms leader heartbeat.
- **Log replication** via `AppendEntries`, enforcing the log-matching
  property, with fast conflict backtracking (`ConflictIndex`/`ConflictTerm`)
  so a lagging or restarted follower catches up in O(1) round trips per
  differing term rather than one entry at a time.
- **Safety**: at most one leader per term, the election-restriction check
  (a candidate can't win without an up-to-date log), and the "commit only
  entries from the current term" rule from Raft §5.4.2 (so an old,
  uncommitted entry can never be silently overwritten).
- **Durability**: `currentTerm`, `votedFor`, and the log are fsync'd to disk
  (atomic write via temp-file + rename) before a node grants a vote or acks
  a replicated entry, so a crashed node recovers correctly on restart.
- **gRPC + Protobuf** end-to-end: `proto/kvstore.proto` defines both the
  internal `Raft` service (`RequestVote`, `AppendEntries`, `InstallSnapshot`
  stub) and the client-facing `KV` service (`Get`, `Put`, `Delete`,
  `Status`). All node-to-node and client-to-node traffic is real gRPC.
- **Client redirection**: writes sent to a follower are rejected with a
  `leader_hint`; `kvctl` follows the hint automatically.

Not implemented (noted honestly, since a resume bullet should describe what
actually exists): snapshotting/log compaction, cluster membership changes,
and read-index/lease-based linearizable reads (`Get` is served from local
state, so a stale follower can return a slightly outdated value — a
production system would route reads through the leader or use a lease).

## Project layout

```
proto/        kvstore.proto + generated *.pb.go / *_grpc.pb.go
raft/         core consensus algorithm (raft.go, rpc.go, log.go, persist.go)
store/        the replicated state machine (a plain map, mutated only by
              applying committed log entries)
server/       gRPC server wiring Raft + Store together, gRPC-based Transport
cmd/kvserver/ node binary
cmd/kvctl/    CLI client
```

## Building

Requires Go 1.22+ and `protoc` with the Go plugins (only needed if you
change the `.proto` file — the generated `*.pb.go` files are already
checked in).

```bash
go mod tidy      # fetches google.golang.org/grpc, google.golang.org/protobuf, etc.
go build ./...
```

To regenerate the protobuf/gRPC code after editing `proto/kvstore.proto`:

```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
protoc --go_out=. --go_opt=paths=source_relative \
       --go-grpc_out=. --go-grpc_opt=paths=source_relative \
       proto/kvstore.proto
```

## Running a local 3-node cluster

```bash
go build -o kvserver ./cmd/kvserver
go build -o kvctl    ./cmd/kvctl

./kvserver -id node1 -address 127.0.0.1:9001 \
    -peers node2=127.0.0.1:9002,node3=127.0.0.1:9003 -data-dir /tmp/kv1 &
./kvserver -id node2 -address 127.0.0.1:9002 \
    -peers node1=127.0.0.1:9001,node3=127.0.0.1:9003 -data-dir /tmp/kv2 &
./kvserver -id node3 -address 127.0.0.1:9003 \
    -peers node1=127.0.0.1:9001,node2=127.0.0.1:9002 -data-dir /tmp/kv3 &
```

Then, from another shell:

```bash
./kvctl -address 127.0.0.1:9001 status        # see who's leader
./kvctl -address 127.0.0.1:9001 put foo bar   # auto-redirects to the leader
./kvctl -address 127.0.0.1:9002 get foo       # -> bar
./kvctl -address 127.0.0.1:9001 delete foo
```

Kill whichever node is currently leader and the survivors will elect a new
one within roughly one election timeout (~300–600ms); `kvctl put` will keep
following redirects until it finds the new leader.

## Testing notes

This was manually verified end-to-end during development: 3-node cluster
election, write replication to all replicas, killing the leader mid-run and
confirming automatic re-election plus continued availability for reads and
writes, and killing + restarting a follower to confirm it recovers its
persisted log from disk without disrupting the healthy leader.
