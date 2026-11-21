// Package client is the Go client for the shipyard API, used by the CLI.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/nvimq/shipyard/internal/api"
	"github.com/nvimq/shipyard/internal/retry"
	"github.com/nvimq/shipyard/internal/store"
)

// Client talks to a shipyard server.
type Client struct {
	BaseURL string
	Token   string
	HTTP    *http.Client
	// Retry applies to idempotent requests: GETs and creates that carry an
	// idempotency key.
	Retry retry.Policy
}

// New returns a client with sensible timeouts and retries.
func New(baseURL, token string) *Client {
	return &Client{
		BaseURL: strings.TrimRight(baseURL, "/"),
		Token:   token,
		HTTP:    &http.Client{Timeout: 30 * time.Second},
		Retry:   retry.Policy{Attempts: 5, Initial: 500 * time.Millisecond, Max: 8 * time.Second},
	}
}

// APIError is a non-2xx response.
type APIError struct {
	Status   int
	Message  string
	ActiveID string
}

// Error includes the active deployment's ID for lock conflicts (HTTP 409).
func (e *APIError) Error() string {
	msg := fmt.Sprintf("shipyard API: HTTP %d: %s", e.Status, e.Message)
	if e.ActiveID != "" && !strings.Contains(e.Message, e.ActiveID) {
		msg += " (active deployment " + e.ActiveID + ")"
	}
	return msg
}

// retryableError marks network errors and 5xx/429 responses.
type retryableError struct{ err error }

func (e *retryableError) Error() string { return e.err.Error() }
func (e *retryableError) Unwrap() error { return e.err }

func isRetryable(err error) bool {
	var r *retryableError
	return errors.As(err, &r)
}

func (c *Client) do(ctx context.Context, method, path string, body any, idempotent bool, out any) (int, error) {
	var payload []byte
	if body != nil {
		var err error
		if payload, err = json.Marshal(body); err != nil {
			return 0, err
		}
	}
	policy := c.Retry
	if !idempotent {
		policy.Attempts = 1
	}
	var status int
	err := retry.Do(ctx, policy, isRetryable, nil, func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, bytes.NewReader(payload))
		if err != nil {
			return err
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if c.Token != "" {
			req.Header.Set("Authorization", "Bearer "+c.Token)
		}
		resp, err := c.HTTP.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return err
			}
			return &retryableError{err}
		}
		defer func() { _ = resp.Body.Close() }()
		status = resp.StatusCode
		data, err := io.ReadAll(io.LimitReader(resp.Body, 10<<20))
		if err != nil {
			return &retryableError{err}
		}
		if status >= 300 {
			var e struct {
				Error    string `json:"error"`
				ActiveID string `json:"activeId"`
			}
			_ = json.Unmarshal(data, &e)
			if e.Error == "" {
				e.Error = strings.TrimSpace(string(data))
			}
			apiErr := &APIError{Status: status, Message: e.Error, ActiveID: e.ActiveID}
			if status >= 500 || status == http.StatusTooManyRequests {
				return &retryableError{apiErr}
			}
			return apiErr
		}
		if out != nil {
			if err := json.Unmarshal(data, out); err != nil {
				return fmt.Errorf("decode response: %w", err)
			}
		}
		return nil
	})
	return status, err
}

// Create starts a deployment (kind deploy) and reports whether it was newly
// created (false: the idempotency key matched an existing deployment).
func (c *Client) Create(ctx context.Context, req api.CreateRequest) (store.Deployment, bool, error) {
	var d store.Deployment
	status, err := c.do(ctx, http.MethodPost, "/api/v1/deployments", req, req.IdempotencyKey != "", &d)
	return d, status == http.StatusCreated, err
}

// Rollback starts a rollback deployment to req.Version or, if empty, the
// previous successful version.
func (c *Client) Rollback(ctx context.Context, req api.CreateRequest) (store.Deployment, bool, error) {
	var d store.Deployment
	status, err := c.do(ctx, http.MethodPost, "/api/v1/rollbacks", req, req.IdempotencyKey != "", &d)
	return d, status == http.StatusCreated, err
}

// Get returns one deployment.
func (c *Client) Get(ctx context.Context, id string) (store.Deployment, error) {
	var d store.Deployment
	_, err := c.do(ctx, http.MethodGet, "/api/v1/deployments/"+url.PathEscape(id), nil, true, &d)
	return d, err
}

// List returns recent deployments.
func (c *Client) List(ctx context.Context, service, env string, limit int) ([]store.Deployment, error) {
	q := url.Values{}
	if service != "" {
		q.Set("service", service)
	}
	if env != "" {
		q.Set("environment", env)
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	var ds []store.Deployment
	_, err := c.do(ctx, http.MethodGet, "/api/v1/deployments?"+q.Encode(), nil, true, &ds)
	return ds, err
}

// Services returns the service/environment matrix with current versions.
func (c *Client) Services(ctx context.Context) ([]api.ServiceView, error) {
	var out []api.ServiceView
	_, err := c.do(ctx, http.MethodGet, "/api/v1/services", nil, true, &out)
	return out, err
}

// Events returns audit events after the given event ID.
func (c *Client) Events(ctx context.Context, id string, after int64) ([]store.Event, error) {
	var evs []store.Event
	_, err := c.do(ctx, http.MethodGet, fmt.Sprintf("/api/v1/deployments/%s/events?after=%d", url.PathEscape(id), after), nil, true, &evs)
	return evs, err
}

// Approve approves a deployment waiting for approval.
func (c *Client) Approve(ctx context.Context, id string) (store.Deployment, error) {
	var d store.Deployment
	_, err := c.do(ctx, http.MethodPost, "/api/v1/deployments/"+url.PathEscape(id)+"/approve", nil, false, &d)
	return d, err
}

// Cancel cancels a pending deployment.
func (c *Client) Cancel(ctx context.Context, id string) (store.Deployment, error) {
	var d store.Deployment
	_, err := c.do(ctx, http.MethodPost, "/api/v1/deployments/"+url.PathEscape(id)+"/cancel", nil, false, &d)
	return d, err
}

// Wait polls until the deployment reaches a terminal state or ctx is done,
// calling onEvent for every new audit event in order.
func (c *Client) Wait(ctx context.Context, id string, interval time.Duration, onEvent func(store.Event)) (store.Deployment, error) {
	var after int64
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		evs, err := c.Events(ctx, id, after)
		if err != nil {
			return store.Deployment{}, err
		}
		for _, e := range evs {
			onEvent(e)
			after = e.ID
		}
		d, err := c.Get(ctx, id)
		if err != nil {
			return d, err
		}
		if d.Status.Terminal() {
			// Flush events written together with the final transition.
			if evs, err := c.Events(ctx, id, after); err == nil {
				for _, e := range evs {
					onEvent(e)
				}
			}
			return d, nil
		}
		select {
		case <-ctx.Done():
			return d, ctx.Err()
		case <-t.C:
		}
	}
}
