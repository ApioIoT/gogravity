package gogravity

import (
	"context"
	"errors"
	"time"
)

var (
	ErrPing        = errors.New("gravity: ping error")
	ErrCompleteJob = errors.New("gravity: complete job error")
	ErrFailJob     = errors.New("gravity: fail job error")
	ErrReturnJob   = errors.New("gravity: return job error")

	ErrAddJob  = errors.New("gravity: add job error")
	ErrFindJob = errors.New("gravity: find job error")
	ErrNoJob   = errors.New("gravity: no job")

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
	Completable
	Failable
	Returnable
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

type Completable interface {
	Complete(ctx context.Context, out ...[]byte) error
}

type Failable interface {
	Fail(ctx context.Context, reason ...[]byte) error
}

type Returnable interface {
	Return(ctx context.Context) error
}

type Schedule struct {
	Cron     string
	Timezone string
	Active   bool
	Once     bool
	Delay    time.Duration
}

type Gravity interface {
	Topic(name string) Topic
	Ping(ctx context.Context) error
}

type Topic interface {
	AddJob(ctx context.Context, data []byte) (Job, error)
	FindJob(ctx context.Context) (Job, error)
	AddSchedule(ctx context.Context, schedule Schedule) (string, error)
	RemoveSchedule(ctx context.Context, uuid string) error
}
