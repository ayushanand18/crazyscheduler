package scheduler

import (
	"context"
	"time"

	"github.com/ayushanand18/crazyqueue/pkg/queue"
	"github.com/ayushanand18/crazyscheduler/pkg/scheduler/backends"
	"github.com/ayushanand18/crazyscheduler/pkg/scheduler/types"

	"github.com/google/uuid"
	"github.com/rs/zerolog/log"
)

const defaultPollInterval = 100 * time.Millisecond
const defaultPopLimit = 100

type DistributedSchedulerOptions struct {
	BackendType  types.SchedulerBackendType
	Queue        queue.Queue
	RedisAddr    string
	StorageDir   string
	PollInterval time.Duration
}

type distributedScheduler struct {
	backend      types.SchedulerBackend
	q            queue.Queue
	pollInterval time.Duration
	stopChan     chan struct{}
}

func NewDistributedScheduler(opts DistributedSchedulerOptions) (Scheduler, error) {
	if opts.PollInterval == 0 {
		opts.PollInterval = defaultPollInterval
	}

	var bknd types.SchedulerBackend
	var err error

	switch opts.BackendType {
	case types.SchedulerBackendTypeRedis:
		bknd, err = backends.NewRedisSchedulerBackend(opts.RedisAddr)
		if err != nil {
			return nil, err
		}
	case types.SchedulerBackendTypeDisk:
		bknd, err = backends.NewDiskSchedulerBackend(opts.StorageDir)
		if err != nil {
			return nil, err
		}
	}

	return &distributedScheduler{
		backend:      bknd,
		q:            opts.Queue,
		pollInterval: opts.PollInterval,
		stopChan:     make(chan struct{}),
	}, nil
}

func (s *distributedScheduler) ScheduleAt(ctx context.Context, req types.ScheduleAtRequest) (types.ScheduledAtResponse, error) {
	item := types.ScheduledItem{
		ID:          uuid.New().String(),
		ScheduledAt: req.ScheduledAt.UTC(),
		Message:     req.Message,
		EnqueueOpts: req.EnqueueOpts,
	}

	if err := s.backend.Add(ctx, item); err != nil {
		return types.ScheduledAtResponse{}, err
	}

	return types.ScheduledAtResponse{
		ScheduleID:  item.ID,
		ScheduledAt: item.ScheduledAt,
	}, nil
}

func (s *distributedScheduler) Start(ctx context.Context) {
	go s.dispatchLoop(ctx)
}

func (s *distributedScheduler) dispatchLoop(ctx context.Context) {
	ticker := time.NewTicker(s.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopChan:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.dispatchDue(ctx)
		}
	}
}

func (s *distributedScheduler) dispatchDue(ctx context.Context) {
	items, err := s.backend.PopDue(ctx, time.Now().UTC(), defaultPopLimit)
	if err != nil {
		log.Error().Err(err).Msg("[scheduler] PopDue failed")
		return
	}

	for _, item := range items {
		if err := s.q.Enqueue(ctx, item.EnqueueOpts, item.Message); err != nil {
			log.Error().Err(err).Str("schedule_id", item.ID).Msg("[scheduler] Enqueue failed")
		}
	}
}

func (s *distributedScheduler) Close() {
	close(s.stopChan)
	s.backend.Close()
}
