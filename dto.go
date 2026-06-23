package gogravity

import (
	"encoding/json"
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

type jobCompleteRequest struct {
	Output []byte `json:"out"`
}

type jobFailRequest struct {
	Error []byte `json:"error"`
}

type jobResponse struct {
	Uuid         string          `json:"uuid"`
	Data         json.RawMessage `json:"data"`
	Retries      int             `json:"retries"`
	Priority     int             `json:"priority"`
	BackoffUntil string          `json:"backoffUntil"`
	Topic        string          `json:"topic"`
	Status       string          `json:"status"`
	WorkflowId   string          `json:"workflowId"`
	Output       json.RawMessage `json:"output"`
	Error        json.RawMessage `json:"error"`
	CompletedAt  time.Time       `json:"completedAt"`
	StartedAt    time.Time       `json:"startedAt"`
}

func (j jobResponse) ToDomain() Job {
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

type scheduleRequest struct {
	Topic        string `json:"topic"`
	Cron         string `json:"cron"`
	CronTimezone string `json:"cronTimezone"`
	Active       bool   `json:"active"`
	ScheduleOnce bool   `json:"scheduleOnce"`
	Delay        int32  `json:"delay"`
}

func newScheduleRequest(topic string, schedule Schedule) scheduleRequest {
	return scheduleRequest{
		Topic:        topic,
		Cron:         schedule.Cron,
		CronTimezone: schedule.Timezone,
		Active:       schedule.Active,
		ScheduleOnce: schedule.Once,
		Delay:        schedule.Delay,
	}
}

type scheduleResponse struct {
	Uuid         string `json:"uuid"`
	Topic        string `json:"topic"`
	Cron         string `json:"cron"`
	CronTimezone string `json:"cronTimezone"`
	Active       bool   `json:"active"`
	ScheduleOnce bool   `json:"scheduleOnce"`
	Delay        int32  `json:"delay"`
}
