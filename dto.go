package gogravity

import (
	"time"
)

type apioResponse[T any] struct {
	Status bool `json:"status"`
	Data   *T   `json:"data"`
	Error  *struct {
		Name    *string `json:"name"`
		Message *string `json:"message"`
	} `json:"error"`
}

type topicRequest struct {
	Uuid string `json:"uuid"`
}

type job_DTO struct {
	Uuid         string    `json:"uuid,omitempty"`
	Data         any       `json:"data,omitempty"`
	Retries      int       `json:"retries,omitempty"`
	Priority     int       `json:"priority,omitempty"`
	BackoffUntil string    `json:"backoffUntil,omitempty"`
	Topic        string    `json:"topic,omitempty"`
	Status       string    `json:"status,omitempty"`
	WorkflowId   string    `json:"workflowId,omitempty"`
	Output       any       `json:"output,omitempty"`
	Error        any       `json:"error,omitempty"`
	CompletedAt  time.Time `json:"completedAt,omitempty"`
	StartedAt    time.Time `json:"startedAt,omitempty"`
}

func (j job_DTO) ToDomain() Job {
	var status JobStatus
	switch j.Status {
	case "queued":
		status = QUEUED
	case "in_progress":
		status = IN_PROGRESS
	case "completed":
		status = COMPLETED
	case "failed":
		status = FAILED
	case "skipped":
		status = SKIPPED
	default:
		status = UNKNOWN
	}

	return Job{
		Uuid:         j.Uuid,
		Data:         j.Data,
		Retries:      j.Retries,
		Priority:     j.Priority,
		BackoffUntil: j.BackoffUntil,
		Topic:        j.Topic,
		WorkflowId:   j.WorkflowId,
		Output:       j.Output,
		Error:        j.Error,
		CompletedAt:  j.CompletedAt,
		StartedAt:    j.StartedAt,
		Status:       status,
	}
}

type jobRequest struct {
	Output any `json:"out,omitempty"`
	Error  any `json:"error,omitempty"`
}

type schedule_DTO struct {
	Topic        string `json:"topic"`
	Cron         string `json:"cron"`
	CronTimezone string `json:"cronTimezone"`
	Active       bool   `json:"active"`
	ScheduleOnce bool   `json:"scheduleOnce"`
	Delay        int32  `json:"delay"`
}
