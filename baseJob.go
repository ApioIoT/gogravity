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

// backoffLayout is the format of JavaScript's Date.toISOString(). Gravity stores
// backoffUntil as a string and compares it alphabetically with the current date in
// that format, so the value must be in UTC and always have three decimal digits.
const backoffLayout = "2006-01-02T15:04:05.000Z"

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
	if len(out) > 0 && len(out[0]) > 0 {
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
	if len(reason) > 0 && len(reason[0]) > 0 {
		body := jobFailRequest{
			Error: reason[0],
		}

		b, err := json.Marshal(body)
		if err != nil {
			return errors.Join(ErrFailJob, err)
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

func (b *baseJob) Return(ctx context.Context, options ...ReturnOptions) error {
	u, err := url.JoinPath(b.gravityUrl, "jobs", b.jobUuid, "return")
	if err != nil {
		return errors.Join(ErrReturnJob, err)
	}

	var bodyReader io.Reader
	if len(options) > 0 && !options[0].BackoffUntil.IsZero() {
		body := jobReturnRequest{
			BackoffUntil: options[0].BackoffUntil.UTC().Format(backoffLayout),
		}

		b, err := json.Marshal(body)
		if err != nil {
			return errors.Join(ErrReturnJob, err)
		}

		bodyReader = bytes.NewReader(b)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, u, bodyReader)
	if err != nil {
		return errors.Join(ErrReturnJob, err)
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := b.client.Do(req)
	if err != nil {
		return errors.Join(ErrReturnJob, err)
	}
	//nolint:errcheck
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return buildError(resp.Body, ErrReturnJob)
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
