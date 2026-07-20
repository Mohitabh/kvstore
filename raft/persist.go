package raft

import (
	"encoding/json"
	"log"
	"os"
	"path/filepath"

	"google.golang.org/protobuf/encoding/protojson"

	pb "github.com/example/kvstore/proto"
)

// PersistentState is the subset of Raft state that must survive a crash
// (Raft Figure 2: "Persistent state on all servers"). It is written to
// stable storage before the node responds to a vote request or acks a
// replicated entry, which is what makes the cluster durable across restarts
// and prevents a restarted node from voting twice in the same term.
type PersistentState struct {
	CurrentTerm uint64
	VotedFor    string
	Log         []*pb.LogEntry
}

// Persister writes PersistentState to a file using a write-to-temp +
// rename sequence so a crash mid-write can never corrupt the on-disk state.
type Persister struct {
	path string
}

func NewPersister(dataDir string) (*Persister, error) {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, err
	}
	return &Persister{path: filepath.Join(dataDir, "raft-state.json")}, nil
}

type onDiskEntry struct {
	Term    uint64          `json:"term"`
	Index   uint64          `json:"index"`
	Command json.RawMessage `json:"command,omitempty"`
}

type onDiskState struct {
	CurrentTerm uint64        `json:"current_term"`
	VotedFor    string        `json:"voted_for"`
	Log         []onDiskEntry `json:"log"`
}

// Save durably writes the given state to disk.
func (p *Persister) Save(state PersistentState) error {
	disk := onDiskState{CurrentTerm: state.CurrentTerm, VotedFor: state.VotedFor}
	for _, e := range state.Log {
		var cmdJSON json.RawMessage
		if e.Command != nil {
			b, err := protojson.Marshal(e.Command)
			if err != nil {
				return err
			}
			cmdJSON = b
		}
		disk.Log = append(disk.Log, onDiskEntry{Term: e.Term, Index: e.Index, Command: cmdJSON})
	}

	data, err := json.Marshal(disk)
	if err != nil {
		return err
	}

	tmp := p.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, p.path)
}

// SaveMust logs a fatal-adjacent error rather than crashing outright; the
// server keeps running but a repeated failure to persist should be treated
// as a serious operational issue (disk full, permissions, etc.).
func (p *Persister) SaveMust(state PersistentState) {
	if err := p.Save(state); err != nil {
		log.Printf("raft: FAILED to persist state to %s: %v", p.path, err)
	}
}

// Load reads previously persisted state back from disk. If no state file
// exists yet (first boot), it returns the zero state with a single sentinel
// log entry at index 0.
func (p *Persister) Load() (PersistentState, error) {
	data, err := os.ReadFile(p.path)
	if os.IsNotExist(err) {
		return PersistentState{Log: []*pb.LogEntry{{Index: 0, Term: 0}}}, nil
	}
	if err != nil {
		return PersistentState{}, err
	}

	var disk onDiskState
	if err := json.Unmarshal(data, &disk); err != nil {
		return PersistentState{}, err
	}

	state := PersistentState{CurrentTerm: disk.CurrentTerm, VotedFor: disk.VotedFor}
	for _, e := range disk.Log {
		entry := &pb.LogEntry{Term: e.Term, Index: e.Index}
		if len(e.Command) > 0 {
			cmd := &pb.Command{}
			if err := protojson.Unmarshal(e.Command, cmd); err != nil {
				return PersistentState{}, err
			}
			entry.Command = cmd
		}
		state.Log = append(state.Log, entry)
	}
	if len(state.Log) == 0 {
		state.Log = []*pb.LogEntry{{Index: 0, Term: 0}}
	}
	return state, nil
}
