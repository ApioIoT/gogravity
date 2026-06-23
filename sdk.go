package gogravity

import (
	"context"
	"errors"
	"time"
)

var (
	ErrPing           = errors.New("gravity: ping error")
	ErrCompleteJob    = errors.New("gravity: complete job error")
	ErrFailJob        = errors.New("gravity: fail job error")
	ErrReturnJob      = errors.New("gravity: return job error")
	ErrEnqueueJob     = errors.New("gravity: enqueue job error")
	ErrTryDequeueJob  = errors.New("gravity: try dequeue job error")
	ErrNoJob          = errors.New("gravity: no job")
	ErrAddSchedule    = errors.New("gravity: add schedule error")
	ErrRemoveSchedule = errors.New("gravity: remove schedule error")
)

type JobStatus int

const (
	QUEUED JobStatus = iota
	IN_PROGRESS
	COMPLETED
	FAILED
	SKIPPED
	UNKNOWN
)

type Job struct {
	Uuid         string
	Data         []byte
	Retries      int
	Priority     int
	BackoffUntil string
	Topic        string
	Status       JobStatus
	WorkflowId   string
	Output       []byte
	Error        []byte
	CompletedAt  time.Time
	StartedAt    time.Time
}

type Schedule struct {
	Cron     string
	Timezone string
	Active   bool
	Once     bool
	Delay    int32
}

type Gravity interface {
	Topic(name string) Topic
	Ping(ctx context.Context) error
	Complete(ctx context.Context, job Job, out ...[]byte) error
	Fail(ctx context.Context, job Job, reason ...[]byte) error
	Return(ctx context.Context, job Job) error
}

type Topic interface {
	Enqueue(ctx context.Context, data []byte) (Job, error)
	TryDequeue(ctx context.Context) (Job, error)
	AddSchedule(ctx context.Context, schedule Schedule) (string, error)
	RemoveSchedule(ctx context.Context, uuid string) error
}
