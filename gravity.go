package gogravity

import (
	"context"
	"errors"
	"net/http"
)

type jobCompleteRequest struct {
	Output []byte `json:"out"`
}

type jobFailRequest struct {
	Error []byte `json:"error"`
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
}

func New(config Config) Gravity {
	return &gravity{
		url:    config.Uri,
		client: &http.Client{},
	}
}
