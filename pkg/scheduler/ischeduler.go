package scheduler

import (
	"context"

	"github.com/ayushanand18/crazyscheduler/pkg/scheduler/types"
)

type Scheduler interface {
	ScheduleAt(context.Context, types.ScheduleAtRequest) (types.ScheduledAtResponse, error)
	Start(context.Context)
	Close()
}
