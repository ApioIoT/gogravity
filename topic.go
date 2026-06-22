package gogravity

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"

	"github.com/go-co-op/gocron/v2"
)

type Topic interface {
	Enqueue(ctx context.Context, payload any) (Job, error)
	TryDequeue(ctx context.Context) (Job, error)
	Listen(crontab string) (<-chan JobMessage, UnsubFn, error)
	AddSchedule(ctx context.Context, schedule Schedule) (string, error)
	RemoveSchedule(ctx context.Context, uuid string) error
}

type JobMessage struct {
	Job *Job
	Err error
}

type topic struct {
	name       string
	gravityUrl string
	client     *http.Client
	scheduler  gocron.Scheduler
}

func (t *topic) Enqueue(ctx context.Context, payload any) (Job, error) {
	u, err := url.JoinPath(t.gravityUrl, "topics", t.name, "enqueue")
	if err != nil {
		var zero Job
		return zero, errors.Join(ErrEnqueueJob, err)
	}

	b, err := json.Marshal(payload)
	if err != nil {
		var zero Job
		return zero, errors.Join(ErrEnqueueJob, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(b))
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

	var body apioResponse[job_DTO]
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

	var body apioResponse[job_DTO]
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		var zero Job
		return zero, errors.Join(ErrTryDequeueJob, err)
	}

	return body.Data.ToDomain(), nil
}

func (t *topic) Listen(crontab string) (<-chan JobMessage, UnsubFn, error) {
	ctx, cancel := context.WithCancel(context.Background())

	jobsChan := make(chan JobMessage)

	task := func() {
		job, err := t.TryDequeue(ctx)
		if errors.Is(err, ErrNoJob) {
			return
		}
		if errors.Is(err, context.Canceled) {
			return
		}

		jobsChan <- JobMessage{
			Job: &job,
			Err: err,
		}
	}

	j, err := t.scheduler.NewJob(gocron.CronJob(crontab, true), gocron.NewTask(task))
	if err != nil {
		cancel()
		return nil, nil, errors.Join(ErrListenJobs, err)
	}

	if err := j.RunNow(); err != nil {
		cancel()
		return nil, nil, errors.Join(ErrListenJobs, err)
	}

	return jobsChan, func() error {
		cancel()
		if err := t.scheduler.RemoveJob(j.ID()); err != nil {
			return errors.Join(ErrUnsbscribe, err)
		}
		close(jobsChan)
		return nil
	}, nil
}

func (t *topic) AddSchedule(ctx context.Context, schedule Schedule) (string, error) {
	u, err := url.JoinPath(t.gravityUrl, "schedules")
	if err != nil {
		return "", errors.Join(ErrAddSchedule, err)
	}

	payload := schedule_DTO{
		Topic:        t.name,
		Cron:         schedule.Cron,
		CronTimezone: schedule.Timezone,
		Active:       schedule.Active,
		ScheduleOnce: schedule.Once,
		Delay:        schedule.Delay,
	}

	b, err := json.Marshal(payload)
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

	var body apioResponse[schedule_DTO]
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return "", errors.Join(ErrAddSchedule, err)
	}

	return *body.Data.Uuid, nil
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
