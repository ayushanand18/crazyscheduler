package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/ayushanand18/crazyscheduler/pkg/scheduler/types"
	"github.com/google/uuid"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"github.com/rs/zerolog/log"
)

type RaftSchedulerOptions struct {
	NodeID    string
	RaftAddr  string
	RaftDir   string
	Bootstrap bool
}

type raftScheduler struct {
	inner        *distributedScheduler
	raft         *raft.Raft
	options      RaftSchedulerOptions
	leaderCtx    context.Context
	leaderCancel context.CancelFunc
	mu           sync.Mutex
}

type raftCommand struct {
	ID      string                  `json:"id"`
	Request types.ScheduleAtRequest `json:"request"`
}

func NewRaftScheduler(opts RaftSchedulerOptions, inner Scheduler) (Scheduler, error) {
	ds, ok := inner.(*distributedScheduler)
	if !ok {
		return nil, fmt.Errorf("inner scheduler must be a *distributedScheduler")
	}

	config := raft.DefaultConfig()
	config.LocalID = raft.ServerID(opts.NodeID)

	addr, err := net.ResolveTCPAddr("tcp", opts.RaftAddr)
	if err != nil {
		return nil, err
	}

	transport, err := raft.NewTCPTransport(opts.RaftAddr, addr, 3, 10*time.Second, os.Stderr)
	if err != nil {
		return nil, err
	}

	snapshots, err := raft.NewFileSnapshotStore(opts.RaftDir, 2, os.Stderr)
	if err != nil {
		return nil, err
	}

	boltDB, err := raftboltdb.NewBoltStore(filepath.Join(opts.RaftDir, "raft.db"))
	if err != nil {
		return nil, err
	}

	fsm := &schedulerFSM{backend: ds.backend}

	r, err := raft.NewRaft(config, fsm, boltDB, boltDB, snapshots, transport)
	if err != nil {
		return nil, err
	}

	if opts.Bootstrap {
		configuration := raft.Configuration{
			Servers: []raft.Server{
				{
					ID:      config.LocalID,
					Address: transport.LocalAddr(),
				},
			},
		}
		r.BootstrapCluster(configuration)
	}

	rs := &raftScheduler{
		inner:   ds,
		raft:    r,
		options: opts,
	}

	return rs, nil
}

func (s *raftScheduler) ScheduleAt(ctx context.Context, req types.ScheduleAtRequest) (types.ScheduledAtResponse, error) {
	if s.raft.State() != raft.Leader {
		leaderAddr, leaderID := s.raft.LeaderWithID()
		return types.ScheduledAtResponse{}, fmt.Errorf("not leader, leader is %s at %s", leaderID, leaderAddr)
	}

	cmd := raftCommand{
		ID:      uuid.New().String(),
		Request: req,
	}

	data, err := json.Marshal(cmd)
	if err != nil {
		return types.ScheduledAtResponse{}, err
	}

	future := s.raft.Apply(data, 10*time.Second)
	if err := future.Error(); err != nil {
		return types.ScheduledAtResponse{}, err
	}

	resp := future.Response().(types.ScheduledAtResponse)
	return resp, nil
}

func (s *raftScheduler) Start(ctx context.Context) {
	go s.monitorLeadership(ctx)
}

func (s *raftScheduler) monitorLeadership(ctx context.Context) {
	leaderCh := s.raft.LeaderCh()
	for {
		select {
		case isLeader := <-leaderCh:
			s.mu.Lock()
			if isLeader {
				log.Info().Str("node_id", s.options.NodeID).Msg("[raft-scheduler] Gained leadership, starting dispatch loop")
				s.leaderCtx, s.leaderCancel = context.WithCancel(ctx)
				s.inner.Start(s.leaderCtx)
			} else {
				log.Info().Str("node_id", s.options.NodeID).Msg("[raft-scheduler] Lost leadership, stopping dispatch loop")
				if s.leaderCancel != nil {
					s.leaderCancel()
				}
			}
			s.mu.Unlock()
		case <-ctx.Done():
			return
		}
	}
}

func (s *raftScheduler) Close() {
	s.mu.Lock()
	if s.leaderCancel != nil {
		s.leaderCancel()
	}
	s.mu.Unlock()
	s.raft.Shutdown().Error()
	s.inner.Close()
}

type schedulerFSM struct {
	backend types.SchedulerBackend
}

func (f *schedulerFSM) Apply(l *raft.Log) interface{} {
	var cmd raftCommand
	if err := json.Unmarshal(l.Data, &cmd); err != nil {
		return err
	}

	item := types.ScheduledItem{
		ID:          cmd.ID,
		ScheduledAt: cmd.Request.ScheduledAt.UTC(),
		Message:     cmd.Request.Message,
		EnqueueOpts: cmd.Request.EnqueueOpts,
	}

	err := f.backend.Add(context.Background(), item)
	if err != nil {
		return err
	}

	return types.ScheduledAtResponse{
		ScheduleID:  item.ID,
		ScheduledAt: item.ScheduledAt,
	}
}

func (f *schedulerFSM) Snapshot() (raft.FSMSnapshot, error) {
	return &emptySnapshot{}, nil
}

func (f *schedulerFSM) Restore(rc io.ReadCloser) error {
	return nil
}

type emptySnapshot struct{}

func (s *emptySnapshot) Persist(sink raft.SnapshotSink) error {
	sink.Close()
	return nil
}

func (s *emptySnapshot) Release() {}
