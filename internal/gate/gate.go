// Package gate evaluates Prometheus health gates after a rollout.
//
// A gate is a PromQL expression and a threshold that must hold for a period
// of time, e.g. "error ratio of the new version < 1% for 5 minutes". Gates
// catch what readiness probes cannot: a release whose pods are Ready but which
// answers half of its requests with HTTP 500.
package gate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"text/template"
	"time"

	"github.com/nvimq/shipyard/internal/config"
)

// Vars are available to gate queries as {{ .Service }} etc.
type Vars struct {
	Service      string
	Environment  string
	Version      string
	DeploymentID string
}

// BreachError means a gate condition did not hold: the release is unhealthy.
type BreachError struct {
	Gate   string
	Detail string
}

func (e *BreachError) Error() string { return fmt.Sprintf("gate %s failed: %s", e.Gate, e.Detail) }

// maxConsecutiveQueryErrors bounds how long a gate tolerates an unreachable
// Prometheus before failing closed.
const maxConsecutiveQueryErrors = 3

// Evaluator runs gates against one Prometheus server.
type Evaluator struct {
	baseURL string
	client  *http.Client
}

// New returns an Evaluator for the Prometheus at baseURL.
func New(baseURL string, timeout time.Duration) *Evaluator {
	return &Evaluator{baseURL: strings.TrimRight(baseURL, "/"), client: &http.Client{Timeout: timeout}}
}

// EvaluateAll runs all gates concurrently over the same window. It returns
// nil if every gate held, a *BreachError for the first breached gate (the
// others are cancelled), or another error if evaluation itself failed.
func (e *Evaluator) EvaluateAll(ctx context.Context, gates []config.Gate, vars Vars, log func(string)) error {
	if len(gates) == 0 {
		return nil
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		wg    sync.WaitGroup
		once  sync.Once
		first error
	)
	for _, g := range gates {
		wg.Go(func() {
			if err := e.Evaluate(ctx, g, vars, log); err != nil {
				once.Do(func() { first = err; cancel() })
			}
		})
	}
	wg.Wait()
	return first
}

// Evaluate runs one gate: wait InitialDelay, then sample every Interval until
// For has elapsed. Any breached sample fails the gate immediately.
func (e *Evaluator) Evaluate(ctx context.Context, g config.Gate, vars Vars, log func(string)) error {
	logf := func(format string, args ...any) {
		if log != nil {
			log(fmt.Sprintf("gate %s: ", g.Name) + fmt.Sprintf(format, args...))
		}
	}
	query, err := render(g.Query, vars)
	if err != nil {
		return fmt.Errorf("gate %s: %w", g.Name, err)
	}
	logf("watching %s %s %g for %s (initial delay %s)", query, g.Op, g.Threshold, g.For, g.InitialDelay)
	if err := sleep(ctx, g.InitialDelay); err != nil {
		return err
	}

	deadline := time.Now().Add(g.For)
	queryErrors := 0
	for {
		samples, err := e.Query(ctx, query)
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case err != nil:
			queryErrors++
			logf("query error (%d/%d): %v", queryErrors, maxConsecutiveQueryErrors, err)
			if queryErrors >= maxConsecutiveQueryErrors {
				return &BreachError{Gate: g.Name, Detail: "prometheus unavailable: " + err.Error()}
			}
		default:
			queryErrors = 0
			if err := check(g, samples); err != nil {
				logf("%v", err)
				return &BreachError{Gate: g.Name, Detail: err.Error()}
			}
			logf("ok %s", describe(samples))
		}
		if !time.Now().Before(deadline) {
			logf("passed")
			return nil
		}
		if err := sleep(ctx, min(g.Interval, time.Until(deadline))); err != nil {
			return err
		}
	}
}

// Sample is one value returned by a query.
type Sample struct {
	Labels map[string]string
	Value  float64
}

func check(g config.Gate, samples []Sample) error {
	var values []Sample
	for _, s := range samples {
		// NaN is what a ratio returns without traffic (0/0); treat it as no data.
		if !math.IsNaN(s.Value) {
			values = append(values, s)
		}
	}
	if len(values) == 0 {
		if g.OnNoData == "pass" {
			return nil
		}
		return errors.New("query returned no data")
	}
	for _, s := range values {
		if !compare(s.Value, g.Op, g.Threshold) {
			return fmt.Errorf("value %g %s %g does not hold%s", s.Value, g.Op, g.Threshold, labelString(s.Labels))
		}
	}
	return nil
}

func compare(v float64, op string, t float64) bool {
	switch op {
	case "<":
		return v < t
	case "<=":
		return v <= t
	case ">":
		return v > t
	case ">=":
		return v >= t
	case "==":
		return v == t
	case "!=":
		return v != t
	}
	return false
}

func describe(samples []Sample) string {
	parts := make([]string, 0, len(samples))
	for _, s := range samples {
		parts = append(parts, strconv.FormatFloat(s.Value, 'g', 4, 64))
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

func labelString(l map[string]string) string {
	if len(l) == 0 {
		return ""
	}
	b, _ := json.Marshal(l)
	return " for " + string(b)
}

func render(query string, vars Vars) (string, error) {
	tmpl, err := template.New("query").Option("missingkey=error").Parse(query)
	if err != nil {
		return "", fmt.Errorf("parse query template: %w", err)
	}
	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, vars); err != nil {
		return "", fmt.Errorf("render query template: %w", err)
	}
	return buf.String(), nil
}

func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

type apiResponse struct {
	Status    string `json:"status"`
	ErrorType string `json:"errorType"`
	Error     string `json:"error"`
	Data      struct {
		ResultType string          `json:"resultType"`
		Result     json.RawMessage `json:"result"`
	} `json:"data"`
}

// Query runs an instant query and returns vector or scalar results.
func (e *Evaluator) Query(ctx context.Context, query string) ([]Sample, error) {
	u := e.baseURL + "/api/v1/query?" + url.Values{"query": {query}}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := e.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("query prometheus: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	var body apiResponse
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, fmt.Errorf("decode prometheus response (HTTP %d): %w", resp.StatusCode, err)
	}
	if body.Status != "success" {
		return nil, fmt.Errorf("prometheus %s: %s", body.ErrorType, body.Error)
	}

	switch body.Data.ResultType {
	case "vector":
		var vec []struct {
			Metric map[string]string `json:"metric"`
			Value  [2]any            `json:"value"`
		}
		if err := json.Unmarshal(body.Data.Result, &vec); err != nil {
			return nil, fmt.Errorf("decode vector: %w", err)
		}
		out := make([]Sample, 0, len(vec))
		for _, s := range vec {
			v, err := parseValue(s.Value)
			if err != nil {
				return nil, err
			}
			out = append(out, Sample{Labels: s.Metric, Value: v})
		}
		return out, nil
	case "scalar":
		var pair [2]any
		if err := json.Unmarshal(body.Data.Result, &pair); err != nil {
			return nil, fmt.Errorf("decode scalar: %w", err)
		}
		v, err := parseValue(pair)
		if err != nil {
			return nil, err
		}
		return []Sample{{Value: v}}, nil
	default:
		return nil, fmt.Errorf("unsupported result type %q (use an instant vector or scalar)", body.Data.ResultType)
	}
}

func parseValue(pair [2]any) (float64, error) {
	s, ok := pair[1].(string)
	if !ok {
		return 0, fmt.Errorf("unexpected sample value %v", pair[1])
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, fmt.Errorf("parse sample value %q: %w", s, err)
	}
	return v, nil
}
