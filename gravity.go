package gogravity

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
)

type Gravity interface {
	Ping(ctx context.Context) error
	Topic(name string) Topic
	Complete(ctx context.Context, job Job, out ...[]byte) error
	Fail(ctx context.Context, job Job, reason ...[]byte) error
	Return(ctx context.Context, job Job) error
}

type gravity struct {
	url    string
	client *http.Client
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

func (g *gravity) Topic(name string) Topic {
	return &topic{
		name:       name,
		gravityUrl: g.url,
		client:     g.client,
	}
}

func (g *gravity) Complete(ctx context.Context, job Job, out ...[]byte) error {
	u, err := url.JoinPath(g.url, "jobs", job.Uuid, "complete")
	if err != nil {
		return errors.Join(ErrCompleteJob, err)
	}

	var bodyReader io.Reader
	if len(out) > 0 {
		body := jobCompleteRequest{
			Output: out[0],
		}

		b, err := json.Marshal(body)
		if err != nil {
			return errors.Join(ErrCompleteJob, err)
		}

		bodyReader = bytes.NewReader(b)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, u, bodyReader)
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

func (g *gravity) Fail(ctx context.Context, job Job, reason ...[]byte) error {
	u, err := url.JoinPath(g.url, "jobs", job.Uuid, "fail")
	if err != nil {
		return errors.Join(ErrFailJob, err)
	}

	var bodyReader io.Reader
	if len(reason) > 0 {
		body := jobFailRequest{
			Error: reason[0],
		}

		b, err := json.Marshal(body)
		if err != nil {
			return errors.Join(ErrCompleteJob, err)
		}

		bodyReader = bytes.NewReader(b)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, u, bodyReader)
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

type Config struct {
	Uri string
}

func New(config Config) Gravity {
	return &gravity{
		url:    config.Uri,
		client: &http.Client{},
	}
}
