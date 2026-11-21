package api

import (
	"embed"
	"html/template"
	"net/http"
	"time"

	"github.com/nvimq/shipyard/internal/store"
)

//go:embed templates/*.html
var templateFS embed.FS

var templates = template.Must(template.New("").Funcs(template.FuncMap{
	"ago": func(t *time.Time) string {
		if t == nil {
			return "—"
		}
		return time.Since(*t).Round(time.Second).String() + " ago"
	},
	"ts": func(t time.Time) string { return t.UTC().Format("2006-01-02 15:04:05Z") },
	"short": func(id string) string {
		if len(id) > 8 {
			return id[:8]
		}
		return id
	},
	"duration": func(d store.Deployment) string {
		if d.StartedAt == nil {
			return "—"
		}
		end := time.Now()
		if d.FinishedAt != nil {
			end = *d.FinishedAt
		}
		return end.Sub(*d.StartedAt).Round(time.Second).String()
	},
}).ParseFS(templateFS, "templates/*.html"))

func (s *Server) render(w http.ResponseWriter, r *http.Request, name string, data any) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := templates.ExecuteTemplate(w, name, data); err != nil {
		s.log.Error("render template", "template", name, "path", r.URL.Path, "error", err)
	}
}

func (s *Server) uiIndex(w http.ResponseWriter, r *http.Request) {
	services, err := s.services(r.Context())
	if err != nil {
		s.internal(w, r, err)
		return
	}
	recent, err := s.store.ListDeployments(r.Context(), store.Filter{Limit: 30})
	if err != nil {
		s.internal(w, r, err)
		return
	}
	s.render(w, r, "index.html", map[string]any{"Services": services, "Deployments": recent})
}

func (s *Server) uiDeployment(w http.ResponseWriter, r *http.Request) {
	d, err := s.store.GetDeployment(r.Context(), r.PathValue("id"))
	if s.notFoundOrInternal(w, r, err) {
		return
	}
	events, err := s.store.Events(r.Context(), d.ID, 0, 0)
	if err != nil {
		s.internal(w, r, err)
		return
	}
	s.render(w, r, "deployment.html", map[string]any{"D": d, "Events": events})
}
