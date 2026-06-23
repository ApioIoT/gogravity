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

type baseJob struct {
	jobUuid    string
	client     *http.Client
	gravityUrl string
}

func (b *baseJob) Complete(ctx context.Context, out ...[]byte) error {
	u, err := url.JoinPath(b.gravityUrl, "jobs", b.jobUuid, "complete")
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

	resp, err := b.client.Do(req)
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

func (b *baseJob) Fail(ctx context.Context, reason ...[]byte) error {
	u, err := url.JoinPath(b.gravityUrl, "jobs", b.jobUuid, "fail")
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

	resp, err := b.client.Do(req)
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

func (b *baseJob) Return(ctx context.Context) error {
	u, err := url.JoinPath(b.gravityUrl, "jobs", b.jobUuid, "return")
	if err != nil {
		return errors.Join(ErrReturnJob, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, u, nil)
	if err != nil {
		return errors.Join(ErrReturnJob, err)
	}

	resp, err := b.client.Do(req)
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

func newBaseJob(url string, client *http.Client, uuid string) *baseJob {
	return &baseJob{
		gravityUrl: url,
		client:     client,
		jobUuid:    uuid,
	}
}
