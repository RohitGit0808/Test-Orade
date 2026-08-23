package orchestrator

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"github.com/testorade/testorade/pkg/models"
)

// Command types for Raft log entries
const (
	CmdEnqueueSuite = "enqueue_suite"
	CmdCancelSuite  = "cancel_suite"
	CmdUpdateStatus = "update_status"
)

// RaftCommand is the serializable log entry.
type RaftCommand struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

// RaftFSM implements the Raft finite state machine.
// For Phase 1 MVP we keep the FSM simple and delegate persistence to the scheduler.
type RaftFSM struct {
	mu        sync.RWMutex
	scheduler *Scheduler
}

func (f *RaftFSM) Apply(l *raft.Log) interface{} {
	var cmd RaftCommand
	if err := json.Unmarshal(l.Data, &cmd); err != nil {
		log.Printf("[raft-fsm] bad command: %v", err)
		return nil
	}

	switch cmd.Type {
	case CmdEnqueueSuite:
		var suite models.TestSuite
		if err := json.Unmarshal(cmd.Payload, &suite); err != nil {
			log.Printf("[raft-fsm] unmarshal suite: %v", err)
			return err
		}
		// Enqueue is handled by the leader directly; FSM just acknowledges
		log.Printf("[raft-fsm] applied enqueue_suite %s", suite.ID)
		return nil

	case CmdCancelSuite:
		var payload struct{ SuiteID string }
		if err := json.Unmarshal(cmd.Payload, &payload); err != nil {
			return err
		}
		log.Printf("[raft-fsm] applied cancel_suite %s", payload.SuiteID)
		return nil

	case CmdUpdateStatus:
		log.Printf("[raft-fsm] applied update_status")
		return nil
	}
	return nil
}

func (f *RaftFSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return &fsmSnapshot{data: []byte("{}")}, nil
}

func (f *RaftFSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	return nil
}

type fsmSnapshot struct{ data []byte }

func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	_, err := sink.Write(s.data)
	if err != nil {
		sink.Cancel()
	}
	return err
}
func (s *fsmSnapshot) Release() {}

// RaftNode wraps the hashicorp/raft instance.
type RaftNode struct {
	raft      *raft.Raft
	fsm       *RaftFSM
	transport *raft.NetworkTransport
}

// NewRaftNode creates and bootstraps a Raft node.
func NewRaftNode(nodeID, bindAddr, dataDir string, singleNode bool, scheduler *Scheduler) (*RaftNode, error) {
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, fmt.Errorf("mkdir raft data: %w", err)
	}

	config := raft.DefaultConfig()
	config.LocalID = raft.ServerID(nodeID)
	config.HeartbeatTimeout = 500 * time.Millisecond
	config.ElectionTimeout = 500 * time.Millisecond
	config.CommitTimeout = 50 * time.Millisecond
	config.SnapshotInterval = 30 * time.Second
	config.SnapshotThreshold = 8192

	// BoltDB for logs and stable store
	boltPath := filepath.Join(dataDir, "raft.db")
	boltStore, err := raftboltdb.NewBoltStore(boltPath)
	if err != nil {
		return nil, fmt.Errorf("bolt store: %w", err)
	}

	snapStore, err := raft.NewFileSnapshotStore(dataDir, 3, os.Stderr)
	if err != nil {
		return nil, fmt.Errorf("snapshot store: %w", err)
	}

	transport, err := raft.NewTCPTransport(bindAddr, nil, 3, 5*time.Second, os.Stderr)
	if err != nil {
		return nil, fmt.Errorf("raft transport: %w", err)
	}

	fsm := &RaftFSM{scheduler: scheduler}
	r, err := raft.NewRaft(config, fsm, boltStore, boltStore, snapStore, transport)
	if err != nil {
		return nil, fmt.Errorf("create raft: %w", err)
	}

	if singleNode {
		cfg := raft.Configuration{
			Servers: []raft.Server{
				{ID: raft.ServerID(nodeID), Address: transport.LocalAddr()},
			},
		}
		f := r.BootstrapCluster(cfg)
		if err := f.Error(); err != nil && err != raft.ErrCantBootstrap {
			return nil, fmt.Errorf("bootstrap raft: %w", err)
		}
	}

	return &RaftNode{raft: r, fsm: fsm, transport: transport}, nil
}

// IsLeader returns true if this node is the current Raft leader.
func (n *RaftNode) IsLeader() bool {
	return n.raft.State() == raft.Leader
}

// Apply serializes and applies a command via Raft consensus.
func (n *RaftNode) Apply(cmdType string, payload any) error {
	if !n.IsLeader() {
		return fmt.Errorf("not the leader; redirect to %s", n.raft.Leader())
	}
	payloadJSON, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal payload: %w", err)
	}
	cmd := RaftCommand{Type: cmdType, Payload: payloadJSON}
	data, err := json.Marshal(cmd)
	if err != nil {
		return fmt.Errorf("marshal cmd: %w", err)
	}
	f := n.raft.Apply(data, 5*time.Second)
	return f.Error()
}

// LeaderAddr returns the current leader's address.
func (n *RaftNode) LeaderAddr() string {
	addr, _ := n.raft.LeaderWithID()
	return string(addr)
}

func (n *RaftNode) Shutdown() error {
	f := n.raft.Shutdown()
	return f.Error()
}
