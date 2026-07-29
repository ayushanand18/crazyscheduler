package scheduler

import (
	"context"
	"time"
)

type SchedulerBackend interface {
	Add(ctx context.Context, item ScheduledItem) error
	PopDue(ctx context.Context, now time.Time, limit int) ([]ScheduledItem, error)
	Close()
}
