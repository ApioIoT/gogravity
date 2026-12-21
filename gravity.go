package gogravity

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"
)

// DefaultTimeout is the HTTP timeout used when Config.Timeout is zero.
const DefaultTimeout = 30 * time.Second

type jobCompleteRequest struct {
	Output json.RawMessage `json:"output"`
}

type jobFailRequest struct {
	Error json.RawMessage `json:"error"`
}

type jobReturnRequest struct {
	BackoffUntil string `json:"backoffUntil"`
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

type Config struct {
	Uri string
	// Timeout limits the whole duration of each HTTP call, including reading the
	// response. Zero means DefaultTimeout, a negative value disables the timeout.
	// A shorter deadline on the context passed to a method still applies.
	Timeout time.Duration
}

func New(config Config) Gravity {
	timeout := config.Timeout
	if timeout == 0 {
		timeout = DefaultTimeout
	}

	return &gravity{
		url:    config.Uri,
		client: &http.Client{Timeout: max(timeout, 0)},
	}
}
