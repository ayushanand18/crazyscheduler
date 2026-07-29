package scheduler

import (
	"time"

	"github.com/ayushanand18/realtime-news-service/common/pkg/queue"
)

type ScheduleAtRequest struct {
	Message     queue.Message
	EnqueueOpts queue.EnqueueOptions
	ScheduledAt time.Time
}

type ScheduledAtResponse struct {
	ScheduleID  string
	ScheduledAt time.Time
}

type ScheduledItem struct {
	ID          string               `json:"id"`
	ScheduledAt time.Time            `json:"scheduled_at"`
	Message     queue.Message        `json:"message"`
	EnqueueOpts queue.EnqueueOptions `json:"enqueue_opts"`
}

type SchedulerBackendType int8

const (
	SchedulerBackendTypeRedis SchedulerBackendType = iota
	SchedulerBackendTypeDisk
)
