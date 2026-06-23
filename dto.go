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

type topicRequest struct {
	Uuid string `json:"uuid"`
}

type job_DTO struct {
	Uuid         string          `json:"uuid"`
	Data         json.RawMessage `json:"data"`
	Retries      int             `json:"retries"`
	Priority     int             `json:"priority"`
	BackoffUntil string          `json:"backoffUntil"`
	Topic        string          `json:"topic"`
	Status       string          `json:"status"`
	WorkflowId   string          `json:"workflowId"`
	Output       any             `json:"output"`
	Error        any             `json:"error"`
	CompletedAt  time.Time       `json:"completedAt"`
	StartedAt    time.Time       `json:"startedAt"`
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
	Uuid         *string `json:"uuid,omitempty"`
	Topic        string  `json:"topic"`
	Cron         string  `json:"cron"`
	CronTimezone string  `json:"cronTimezone"`
	Active       bool    `json:"active"`
	ScheduleOnce bool    `json:"scheduleOnce"`
	Delay        int32   `json:"delay"`
}

func newScheduleDto(topic string, schedule Schedule) schedule_DTO {
	return schedule_DTO{
		Topic:        topic,
		Cron:         schedule.Cron,
		CronTimezone: schedule.Timezone,
		Active:       schedule.Active,
		ScheduleOnce: schedule.Once,
		Delay:        schedule.Delay,
	}
}
