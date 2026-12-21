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
	// Complete marks the job as completed. The optional out must be valid JSON,
	// otherwise the call fails with ErrCompleteJob and nothing is sent; to save a
	// plain string, encode it with json.Marshal first. A nil or empty out means no
	// output. Only the first value is used.
	//
	// Gravity saves the JSON values false, 0 and "" as null.
	Complete(ctx context.Context, out ...[]byte) error
}

type Failable interface {
	// Fail marks the job as failed. The optional reason must be valid JSON,
	// otherwise the call fails with ErrFailJob and nothing is sent; to save a plain
	// string, encode it with json.Marshal first. A nil or empty reason means no
	// reason. Only the first value is used.
	//
	// Gravity saves the JSON values false, 0 and "" as null.
	Fail(ctx context.Context, reason ...[]byte) error
}

// ReturnOptions are the optional settings of Return.
type ReturnOptions struct {
	// BackoffUntil is the time before which the job cannot be dequeued again. It is
	// sent with millisecond precision. The zero value means no backoff.
	BackoffUntil time.Time
}

type Returnable interface {
	// Return puts the job back in the queue. Only the first options value is used.
	Return(ctx context.Context, options ...ReturnOptions) error
}

type Schedule struct {
	Cron     string
	Timezone string
	Active   bool
	Once     bool
	// Delay postpones the moment when each scheduled job can be dequeued. It is sent
	// in milliseconds; smaller fractions are dropped.
	Delay time.Duration
	// Uuid identifies the schedule. If empty, Gravity generates one. Gravity does not
	// check that it is unique: adding the same Uuid twice creates two schedules.
	Uuid string
	// Description is an optional free text.
	Description string
	// Input is an optional JSON object whose fields are copied into the data of each
	// scheduled job. Invalid JSON makes AddSchedule fail with ErrAddSchedule.
	Input []byte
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
