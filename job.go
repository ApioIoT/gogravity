package gogravity

import "time"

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
	Output       any
	Error        any
	CompletedAt  time.Time
	StartedAt    time.Time
}
