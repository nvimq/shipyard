// Package api is the HTTP interface of shipyard: a small JSON REST API used
// by the CLI and CI jobs, a server-rendered status page, health probes and
// Prometheus metrics.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"github.com/nvimq/shipyard/internal/auth"
	"github.com/nvimq/shipyard/internal/config"
	"github.com/nvimq/shipyard/internal/metrics"
	"github.com/nvimq/shipyard/internal/state"
	"github.com/nvimq/shipyard/internal/store"
)

// Server serves the API.
type Server struct {
	cfg     *config.Config
	store   *store.Store
	auth    *auth.Authenticator
	metrics *metrics.Metrics
	log     *slog.Logger
}

// New creates the API server.
func New(cfg *config.Config, st *store.Store, a *auth.Authenticator, m *metrics.Metrics, log *slog.Logger) *Server {
	return &Server{cfg: cfg, store: st, auth: a, metrics: m, log: log}
}

// Handler returns the routed handler with logging and metrics middleware.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", s.readyz)
	mux.Handle("GET /metrics", s.metrics.Handler())

	mux.Handle("GET /{$}", s.authed("", s.uiIndex))
	mux.Handle("GET /ui/deployments/{id}", s.authed("", s.uiDeployment))

	mux.Handle("GET /api/v1/services", s.authed("", s.listServices))
	mux.Handle("GET /api/v1/deployments", s.authed("", s.listDeployments))
	mux.Handle("POST /api/v1/deployments", s.authed(config.RoleDeploy, s.createDeployment))
	mux.Handle("GET /api/v1/deployments/{id}", s.authed("", s.getDeployment))
	mux.Handle("GET /api/v1/deployments/{id}/events", s.authed("", s.listEvents))
	mux.Handle("POST /api/v1/deployments/{id}/approve", s.authed(config.RoleApprove, s.approve))
	mux.Handle("POST /api/v1/deployments/{id}/cancel", s.authed(config.RoleDeploy, s.cancel))
	mux.Handle("POST /api/v1/rollbacks", s.authed(config.RoleDeploy, s.createRollback))
	return s.observe(mux)
}

type principalKey struct{}

func principal(r *http.Request) *auth.Principal {
	p, _ := r.Context().Value(principalKey{}).(*auth.Principal)
	return p
}

// authed enforces authentication; role "" means read access, which is
// anonymous when auth.anonymousRead is set.
func (s *Server) authed(role config.Role, h http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, err := s.auth.Authenticate(r)
		switch {
		case errors.Is(err, auth.ErrNoCredentials) && role == "" && s.cfg.Auth.AnonymousRead:
			p = &auth.Principal{Name: "anonymous"}
		case err != nil:
			s.log.Info("authentication failed", "error", err, "path", r.URL.Path, "remote", r.RemoteAddr)
			w.Header().Set("WWW-Authenticate", `Bearer realm="shipyard"`)
			writeError(w, http.StatusUnauthorized, "unauthorized")
			return
		case role != "" && !p.Can(role):
			writeError(w, http.StatusForbidden, fmt.Sprintf("%s lacks role %q", p.Name, role))
			return
		}
		h(w, r.WithContext(context.WithValue(r.Context(), principalKey{}, p)))
	})
}

type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.code = code
	r.ResponseWriter.WriteHeader(code)
}

// observe logs every request and records metrics by route pattern (not raw
// path, which would explode label cardinality with deployment IDs).
func (s *Server) observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, code: http.StatusOK}
		next.ServeHTTP(rec, r)
		route := r.Pattern
		if route == "" {
			route = "unmatched"
		}
		s.metrics.HTTPRequests.WithLabelValues(route, strconv.Itoa(rec.code)).Inc()
		s.metrics.HTTPDuration.WithLabelValues(route).Observe(time.Since(start).Seconds())
		if route != "GET /healthz" && route != "GET /readyz" && route != "GET /metrics" {
			s.log.Info("http request", "method", r.Method, "path", r.URL.Path, "status", rec.code, "duration_ms", time.Since(start).Milliseconds())
		}
	})
}

func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.store.Ping(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "database unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

// ServiceView is a (service, environment) pair with its current version.
type ServiceView struct {
	Service        string     `json:"service"`
	Environment    string     `json:"environment"`
	Target         string     `json:"target"`
	Protected      bool       `json:"protected"`
	CurrentVersion string     `json:"currentVersion,omitempty"`
	DeployedAt     *time.Time `json:"deployedAt,omitempty"`
}

func (s *Server) services(ctx context.Context) ([]ServiceView, error) {
	current, err := s.store.CurrentVersions(ctx)
	if err != nil {
		return nil, err
	}
	var out []ServiceView
	for _, svc := range s.cfg.ServiceNames() {
		for _, env := range s.cfg.EnvironmentNames() {
			b, ok := s.cfg.Binding(svc, env)
			if !ok {
				continue
			}
			v := ServiceView{Service: svc, Environment: env, Target: b.Target, Protected: s.cfg.Environments[env].Protected}
			if d, ok := current[[2]string{svc, env}]; ok {
				v.CurrentVersion, v.DeployedAt = d.Version, d.FinishedAt
			}
			out = append(out, v)
		}
	}
	return out, nil
}

func (s *Server) listServices(w http.ResponseWriter, r *http.Request) {
	views, err := s.services(r.Context())
	if err != nil {
		s.internal(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, views)
}

func (s *Server) listDeployments(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	ds, err := s.store.ListDeployments(r.Context(), store.Filter{Service: q.Get("service"), Environment: q.Get("environment"), Limit: limit})
	if err != nil {
		s.internal(w, r, err)
		return
	}
	if ds == nil {
		ds = []store.Deployment{}
	}
	writeJSON(w, http.StatusOK, ds)
}

func (s *Server) getDeployment(w http.ResponseWriter, r *http.Request) {
	d, err := s.store.GetDeployment(r.Context(), r.PathValue("id"))
	if s.notFoundOrInternal(w, r, err) {
		return
	}
	writeJSON(w, http.StatusOK, d)
}

func (s *Server) listEvents(w http.ResponseWriter, r *http.Request) {
	after, _ := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64)
	id := r.PathValue("id")
	if _, err := s.store.GetDeployment(r.Context(), id); s.notFoundOrInternal(w, r, err) {
		return
	}
	evs, err := s.store.Events(r.Context(), id, after, 0)
	if err != nil {
		s.internal(w, r, err)
		return
	}
	if evs == nil {
		evs = []store.Event{}
	}
	writeJSON(w, http.StatusOK, evs)
}

// CreateRequest is the body of POST /api/v1/deployments and /rollbacks.
type CreateRequest struct {
	Service        string `json:"service"`
	Environment    string `json:"environment"`
	Version        string `json:"version"`
	IdempotencyKey string `json:"idempotencyKey,omitempty"`
}

var versionRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._+-]{0,127}$`)

func (s *Server) decodeCreate(w http.ResponseWriter, r *http.Request) (CreateRequest, bool) {
	var req CreateRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return req, false
	}
	if req.IdempotencyKey == "" {
		req.IdempotencyKey = r.Header.Get("Idempotency-Key")
	}
	if len(req.IdempotencyKey) > 200 {
		writeError(w, http.StatusBadRequest, "idempotency key longer than 200 characters")
		return req, false
	}
	if _, ok := s.cfg.Binding(req.Service, req.Environment); !ok {
		writeError(w, http.StatusNotFound, fmt.Sprintf("service %q is not configured for environment %q", req.Service, req.Environment))
		return req, false
	}
	return req, true
}

func (s *Server) createDeployment(w http.ResponseWriter, r *http.Request) {
	req, ok := s.decodeCreate(w, r)
	if !ok {
		return
	}
	if !versionRE.MatchString(req.Version) {
		writeError(w, http.StatusBadRequest, "version must match "+versionRE.String())
		return
	}
	s.create(w, r, req, store.KindDeploy)
}

func (s *Server) createRollback(w http.ResponseWriter, r *http.Request) {
	req, ok := s.decodeCreate(w, r)
	if !ok {
		return
	}
	if req.Version == "" {
		v, err := s.store.RollbackVersion(r.Context(), req.Service, req.Environment)
		if err != nil {
			s.internal(w, r, err)
			return
		}
		if v == "" {
			writeError(w, http.StatusConflict, "no previous successful version to roll back to")
			return
		}
		req.Version = v
	}
	if !versionRE.MatchString(req.Version) {
		writeError(w, http.StatusBadRequest, "version must match "+versionRE.String())
		return
	}
	s.create(w, r, req, store.KindRollback)
}

func (s *Server) create(w http.ResponseWriter, r *http.Request, req CreateRequest, kind string) {
	p := principal(r)
	d, created, err := s.store.CreateDeployment(r.Context(), store.NewDeployment{
		Service: req.Service, Environment: req.Environment, Version: req.Version, Kind: kind,
		IdempotencyKey: req.IdempotencyKey, RequestedBy: p.Name,
		ApprovalRequired: s.cfg.Environments[req.Environment].Protected,
	})
	var conflict *store.ActiveConflictError
	switch {
	case errors.As(err, &conflict):
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error(), "activeId": conflict.ActiveID})
		return
	case errors.Is(err, store.ErrIdempotencyMismatch):
		writeError(w, http.StatusUnprocessableEntity, err.Error())
		return
	case err != nil:
		s.internal(w, r, err)
		return
	}
	code := http.StatusOK
	if created {
		code = http.StatusCreated
		s.log.Info("deployment created", "deployment_id", d.ID, "service", d.Service, "env", d.Environment,
			"version", d.Version, "kind", d.Kind, "requested_by", p.Name)
	}
	writeJSON(w, code, d)
}

func (s *Server) approve(w http.ResponseWriter, r *http.Request) {
	d, err := s.store.Approve(r.Context(), r.PathValue("id"), principal(r).Name)
	switch {
	case errors.Is(err, store.ErrApproval):
		writeError(w, http.StatusConflict, err.Error())
		return
	case s.notFoundOrInternal(w, r, err):
		return
	}
	s.log.Info("deployment approved", "deployment_id", d.ID, "approved_by", d.ApprovedBy)
	writeJSON(w, http.StatusOK, d)
}

func (s *Server) cancel(w http.ResponseWriter, r *http.Request) {
	d, err := s.store.Transition(r.Context(), r.PathValue("id"), store.Change{Event: state.EventCancel, Actor: principal(r).Name, Reason: "cancelled by " + principal(r).Name})
	if errors.Is(err, state.ErrInvalidTransition) {
		writeError(w, http.StatusConflict, "only pending deployments can be cancelled: "+err.Error())
		return
	}
	if s.notFoundOrInternal(w, r, err) {
		return
	}
	writeJSON(w, http.StatusOK, d)
}

func (s *Server) notFoundOrInternal(w http.ResponseWriter, r *http.Request, err error) bool {
	switch {
	case err == nil:
		return false
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, "deployment not found")
	default:
		s.internal(w, r, err)
	}
	return true
}

func (s *Server) internal(w http.ResponseWriter, r *http.Request, err error) {
	s.log.Error("request failed", "path", r.URL.Path, "error", err)
	writeError(w, http.StatusInternalServerError, "internal error")
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
