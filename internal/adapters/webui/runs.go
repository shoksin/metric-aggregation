// Package webui serves the browser interface for comparing load test runs.
package webui

import (
	"bytes"
	"context"
	"embed"
	"errors"
	"html/template"
	"log/slog"
	"net/http"
	"time"

	"github.com/shoksin/metric-aggregation/internal/app"
)

//go:embed runs.html runs.css chart.js
var files embed.FS

var runsPage = template.Must(template.New("runs.html").Funcs(template.FuncMap{
	"date":       func(t time.Time) string { return t.UTC().Format("02.01.2006 15:04:05") },
	"isoDate":    func(t time.Time) string { return t.UTC().Format(time.RFC3339) },
	"status":     statusLabel,
	"scenario":   scenarioLabel,
	"p95":        p95Label,
	"errorRate":  errorRateLabel,
	"windowP95":  windowP95Label,
	"windowRate": windowErrorRateLabel,
	"runOption":  runOption,
}).ParseFS(files, "runs.html"))

type Runs interface {
	List(context.Context) ([]app.Run, error)
	Compare(context.Context, string, string) (app.RunComparison, error)
}

type handler struct {
	runs Runs
	log  *slog.Logger
}

func Register(mux *http.ServeMux, runs Runs, logger *slog.Logger) {
	h := &handler{runs: runs, log: logger}
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/runs", http.StatusSeeOther)
	})
	mux.HandleFunc("GET /runs", h.list)
	for _, name := range []string{"runs.css", "chart.js"} {
		mux.HandleFunc("GET /runs-assets/"+name, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Content-Type-Options", "nosniff")
			http.ServeFileFS(w, r, files, name)
		})
	}
}

type page struct {
	History     []app.Run
	Options     []app.Run
	BaselineID  string
	CandidateID string
	Message     string
	Comparison  *comparisonPage
}

func (h *handler) list(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	query := r.URL.Query()
	view := page{BaselineID: query.Get("baseline"), CandidateID: query.Get("candidate")}
	code := http.StatusOK
	history, err := h.runs.List(ctx)
	if err != nil {
		h.unavailable(w, r, view, err)
		return
	}
	view.History, view.Options = history, history

	if query.Has("baseline") || query.Has("candidate") {
		if len(query["baseline"]) != 1 || len(query["candidate"]) != 1 ||
			view.BaselineID == "" || view.CandidateID == "" || view.BaselineID == view.CandidateID {
			view.Message = "Выберите два разных прогона."
			h.render(w, view, http.StatusBadRequest)
			return
		}
		comparison, err := h.runs.Compare(ctx, view.BaselineID, view.CandidateID)
		switch {
		case errors.Is(err, app.ErrInvalidRequest):
			view.Message, code = "Неверный идентификатор прогона. Выберите пару из истории.", http.StatusBadRequest
		case errors.Is(err, app.ErrRunNotFound):
			view.Message, code = "Один из прогонов больше недоступен. Выберите пару из истории.", http.StatusNotFound
		case err != nil:
			h.unavailable(w, r, view, err)
			return
		default:
			view.Options = includeSelection(history, comparison)
			view.Comparison = buildComparison(comparison)
		}
	}
	h.render(w, view, code)
}

func (h *handler) unavailable(w http.ResponseWriter, r *http.Request, view page, err error) {
	if r.Context().Err() == nil {
		h.log.ErrorContext(r.Context(), "read runs page", "error", err)
	}
	view.Message = "История временно недоступна. Обновите страницу позже."
	h.render(w, view, http.StatusServiceUnavailable)
}

func (h *handler) render(w http.ResponseWriter, view page, status int) {
	var body bytes.Buffer
	if err := runsPage.Execute(&body, view); err != nil {
		h.log.Error("render runs page", "error", err)
		http.Error(w, "Не удалось открыть страницу.", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'self'; script-src 'self'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'")
	w.WriteHeader(status)
	_, _ = body.WriteTo(w)
}
