package gogravity

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"time"

	"github.com/go-co-op/gocron/v2"
)

type Gravity interface {
	Ping(ctx context.Context) error
	Topic(ctx context.Context, name string, createIfNotExist ...bool) (Topic, error)
	Complete(ctx context.Context, job Job, out ...any) error
	Fail(ctx context.Context, job Job, reason ...any) error
	Return(ctx context.Context, job Job) error

	Close() error
}

type gravity struct {
	url       string
	client    *http.Client
	scheduler gocron.Scheduler
}

func (g *gravity) Ping(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, g.url, nil)
	if err != nil {
		return errors.Join(ErrPing, err)
	}

	resp, err := g.client.Do(req)
	if err != nil {
		return errors.Join(ErrPing, err)
	}
	//nolint:errcheck
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return buildError(resp.Body, ErrPing)
	}

	return nil
}

func (g *gravity) createTopic(ctx context.Context, name string) error {
	u, err := url.JoinPath(g.url, "topics")
	if err != nil {
		return errors.Join(ErrCreateTopic, err)
	}

	body, err := json.Marshal(topicRequest{Uuid: name})
	if err != nil {
		return errors.Join(ErrCreateTopic, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(body))
	if err != nil {
		return errors.Join(ErrCreateTopic, err)
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := g.client.Do(req)
	if err != nil {
		return errors.Join(ErrCreateTopic, err)
	}
	//nolint:errcheck
	defer resp.Body.Close()

	if resp.StatusCode >= 400 && resp.StatusCode != 409 {
		return buildError(resp.Body, ErrCreateTopic)
	}

	return nil
}

func (g *gravity) Topic(ctx context.Context, name string, createIfNotExist ...bool) (Topic, error) {
	if len(createIfNotExist) == 0 || createIfNotExist[0] {
		if err := g.createTopic(ctx, name); err != nil {
			return nil, err
		}
	}

	return &topic{
		name:       name,
		gravityUrl: g.url,
		client:     g.client,
		scheduler:  g.scheduler,
	}, nil
}

func (g *gravity) Complete(ctx context.Context, job Job, out ...any) error {
	u, err := url.JoinPath(g.url, "jobs", job.Uuid, "complete")
	if err != nil {
		return errors.Join(ErrCompleteJob, err)
	}

	var body jobRequest
	if len(out) > 0 {
		body.Output = out[0]
	}

	jBody, err := json.Marshal(body)
	if err != nil {
		return errors.Join(ErrCompleteJob, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, u, bytes.NewReader(jBody))
	if err != nil {
		return errors.Join(ErrCompleteJob, err)
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := g.client.Do(req)
	if err != nil {
		return errors.Join(ErrCompleteJob, err)
	}
	//nolint:errcheck
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return buildError(resp.Body, ErrCompleteJob)
	}

	return nil
}

func (g *gravity) Fail(ctx context.Context, job Job, reason ...any) error {
	u, err := url.JoinPath(g.url, "jobs", job.Uuid, "fail")
	if err != nil {
		return errors.Join(ErrFailJob, err)
	}

	var body jobRequest
	if len(reason) > 0 {
		body.Error = reason[0]
	}

	jBody, err := json.Marshal(body)
	if err != nil {
		return errors.Join(ErrFailJob, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, u, bytes.NewReader(jBody))
	if err != nil {
		return errors.Join(ErrFailJob, err)
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := g.client.Do(req)
	if err != nil {
		return errors.Join(ErrFailJob, err)
	}
	//nolint:errcheck
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return buildError(resp.Body, ErrFailJob)
	}

	return nil
}

func (g *gravity) Return(ctx context.Context, job Job) error {
	u, err := url.JoinPath(g.url, "jobs", job.Uuid, "return")
	if err != nil {
		return errors.Join(ErrReturnJob, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, u, nil)
	if err != nil {
		return errors.Join(ErrReturnJob, err)
	}

	resp, err := g.client.Do(req)
	if err != nil {
		return errors.Join(ErrReturnJob, err)
	}
	//nolint:errcheck
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return buildError(req.Body, ErrReturnJob)
	}

	return nil
}

func (g *gravity) Close() error {
	return g.scheduler.Shutdown()
}

type Config struct {
	GravityUri string
	Timezone   string
}

func New(config Config) (Gravity, error) {
	timezone := "Europe/Rome"
	if config.Timezone != "" {
		timezone = config.Timezone
	}

	location, err := time.LoadLocation(timezone)
	if err != nil {
		return nil, err
	}

	scheduler, err := gocron.NewScheduler(gocron.WithLocation(location))
	if err != nil {
		return nil, err
	}

	scheduler.Start()

	return &gravity{
		url:       config.GravityUri,
		client:    &http.Client{},
		scheduler: scheduler,
	}, nil
}
