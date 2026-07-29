package scheduler

import "context"

type Scheduler interface {
	ScheduleAt(context.Context, ScheduleAtRequest) (ScheduledAtResponse, error)
	Start(context.Context)
	Close()
}
