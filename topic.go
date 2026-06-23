package gogravity

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"time"
)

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

type topic struct {
	name       string
	gravityUrl string
	client     *http.Client
}

func (t *topic) Enqueue(ctx context.Context, data []byte) (Job, error) {
	u, err := url.JoinPath(t.gravityUrl, "topics", t.name, "enqueue")
	if err != nil {
		var zero Job
		return zero, errors.Join(ErrEnqueueJob, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(data))
	if err != nil {
		var zero Job
		return zero, errors.Join(ErrEnqueueJob, err)
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := t.client.Do(req)
	if err != nil {
		var zero Job
		return zero, errors.Join(ErrEnqueueJob, err)
	}
	//nolint:errcheck
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		var zero Job
		return zero, buildError(resp.Body, ErrEnqueueJob)
	}

	var body apioResponse[jobResponse]
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		var zero Job
		return zero, errors.Join(ErrEnqueueJob, err)
	}

	return body.Data.ToDomain(), nil
}

func (t *topic) TryDequeue(ctx context.Context) (Job, error) {
	u, err := url.JoinPath(t.gravityUrl, "topics", t.name, "dequeue")
	if err != nil {
		var zero Job
		return zero, errors.Join(ErrTryDequeueJob, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, nil)
	if err != nil {
		var zero Job
		return zero, errors.Join(ErrTryDequeueJob, err)
	}

	resp, err := t.client.Do(req)
	if err != nil {
		var zero Job
		return zero, errors.Join(ErrTryDequeueJob, err)
	}
	//nolint:errcheck
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		var zero Job
		if resp.StatusCode == 404 {
			return zero, ErrNoJob
		}
		return zero, buildError(resp.Body, ErrTryDequeueJob)
	}

	var body apioResponse[jobResponse]
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		var zero Job
		return zero, errors.Join(ErrTryDequeueJob, err)
	}

	return body.Data.ToDomain(), nil
}

func (t *topic) AddSchedule(ctx context.Context, schedule Schedule) (string, error) {
	u, err := url.JoinPath(t.gravityUrl, "schedules")
	if err != nil {
		return "", errors.Join(ErrAddSchedule, err)
	}

	b, err := json.Marshal(newScheduleRequest(t.name, schedule))
	if err != nil {
		return "", errors.Join(ErrAddSchedule, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(b))
	if err != nil {
		return "", errors.Join(ErrAddSchedule, err)
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := t.client.Do(req)
	if err != nil {
		return "", errors.Join(ErrAddSchedule, err)
	}
	//nolint:errcheck
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return "", buildError(resp.Body, ErrAddSchedule)
	}

	var body apioResponse[scheduleResponse]
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return "", errors.Join(ErrAddSchedule, err)
	}

	return body.Data.Uuid, nil
}

func (t *topic) RemoveSchedule(ctx context.Context, uuid string) error {
	u, err := url.JoinPath(t.gravityUrl, "schedules", uuid)
	if err != nil {
		return errors.Join(ErrRemoveSchedule, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, u, nil)
	if err != nil {
		return errors.Join(ErrRemoveSchedule, err)
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := t.client.Do(req)
	if err != nil {
		return errors.Join(ErrRemoveSchedule, err)
	}
	//nolint:errcheck
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return buildError(resp.Body, ErrRemoveSchedule)
	}

	return nil
}
