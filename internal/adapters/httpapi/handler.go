// Package httpapi exposes the metrics service over HTTP.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"github.com/shoksin/metric-aggregation/internal/app"
	"github.com/shoksin/metric-aggregation/internal/domain"
)

const (
	maxBatchBytes  = 1 << 20
	requestTimeout = 15 * time.Second
)

type WindowLister interface {
	ListWindows(context.Context, domain.SeriesKey, time.Time, time.Time) ([]app.Window, error)
}

type Config struct {
	MaxRequests    int
	CheckReady     func(context.Context) error
	ObserveRequest func(route string, status int, duration time.Duration)
	MetricsHandler http.Handler
}

type handler struct {
	ingest     app.Ingester
	windows    WindowLister
	log        *slog.Logger
	writes     chan struct{}
	checkReady func(context.Context) error
}

func New(ingest app.Ingester, windows WindowLister, logger *slog.Logger, cfg Config) http.Handler {
	h := &handler{
		ingest: ingest, windows: windows, log: logger,
		writes: make(chan struct{}, cfg.MaxRequests), checkReady: cfg.CheckReady,
	}
	router := chi.NewRouter()
	for _, route := range []struct {
		method, pattern string
		handler         http.HandlerFunc
	}{
		{http.MethodGet, "/livez", h.live},
		{http.MethodGet, "/readyz", h.ready},
		{http.MethodPost, "/v1/batches", h.postBatch},
		{http.MethodGet, "/v1/series/windows", h.getWindows},
	} {
		router.MethodFunc(route.method, route.pattern, observeHTTP(route.pattern, route.handler, cfg.ObserveRequest))
	}
	if cfg.MetricsHandler != nil {
		router.Method(http.MethodGet, "/metrics", cfg.MetricsHandler)
	}
	return router
}

func observeHTTP(route string, next http.HandlerFunc, observe func(string, int, time.Duration)) http.HandlerFunc {
	if observe == nil {
		return next
	}
	return func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		recorder := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
		next(recorder, r)
		status := recorder.Status()
		if status == 0 {
			status = http.StatusOK
		}
		observe(route, status, time.Since(started))
	}
}

func (h *handler) postBatch(w http.ResponseWriter, r *http.Request) {
	select {
	case h.writes <- struct{}{}:
		defer func() { <-h.writes }()
	default:
		h.overloaded(w)
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxBatchBytes)
	if r.ContentLength > maxBatchBytes {
		h.bodyTooLarge(w)
		return
	}
	contentType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || contentType != "application/json" {
		h.invalidRequest(w)
		return
	}

	now := time.Now()
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var limit *http.MaxBytesError
		if errors.As(err, &limit) {
			h.bodyTooLarge(w)
		} else {
			h.invalidRequest(w)
		}
		return
	}
	id, samples, err := decodeBatch(body)
	if err != nil {
		h.invalidRequest(w)
		return
	}

	result, err := h.ingest.Ingest(ctx, id, body, samples, now)
	if err != nil {
		h.appError(w, r, err, slog.String("batch_id", id))
		return
	}
	if result == app.BatchConflict {
		h.writeError(w, http.StatusConflict, "batch_conflict", "Batch ID already exists with a different body.")
		return
	}
	h.writeJSON(w, http.StatusOK, batchResponse{ID: id, Result: result})
}

func (h *handler) getWindows(w http.ResponseWriter, r *http.Request) {
	query, err := parseWindowsQuery(r.URL.RawQuery)
	if err != nil {
		h.invalidRequest(w)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	windows, err := h.windows.ListWindows(ctx, query.series, query.from, query.to)
	if err != nil {
		h.appError(w, r, err)
		return
	}

	result := make([]windowResponse, 0, len(windows))
	for _, window := range windows {
		avg, _ := window.Stats.AverageMillis()
		result = append(result, windowResponse{
			Start: window.Start.UTC().Format(minuteLayout),
			Count: window.Stats.Count.String(),
			Sum:   window.Stats.Sum.String(),
			Min:   window.Stats.Min,
			Max:   window.Stats.Max,
			Avg:   avg,
		})
	}
	h.writeJSON(w, http.StatusOK, result)
}

type batchResponse struct {
	ID     string          `json:"batch_id"`
	Result app.BatchResult `json:"result"`
}

type windowResponse struct {
	Start string `json:"start"`
	Count string `json:"count"`
	Sum   string `json:"sum"`
	Min   int64  `json:"min"`
	Max   int64  `json:"max"`
	Avg   string `json:"avg"`
}

type errorResponse struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (h *handler) invalidRequest(w http.ResponseWriter) {
	h.writeError(w, http.StatusBadRequest, "invalid_request", "Invalid request parameters.")
}

func (h *handler) bodyTooLarge(w http.ResponseWriter) {
	h.writeError(w, http.StatusRequestEntityTooLarge, "body_too_large", "Request exceeds 1048576 bytes.")
}

func (h *handler) overloaded(w http.ResponseWriter) {
	w.Header().Set("Retry-After", "1")
	h.writeError(w, http.StatusTooManyRequests, "overloaded", "Ingestion capacity exhausted.")
}

func (h *handler) appError(w http.ResponseWriter, r *http.Request, err error, attrs ...slog.Attr) {
	switch {
	case errors.Is(err, app.ErrOverloaded):
		h.overloaded(w)
	case errors.Is(err, app.ErrInvalidRequest):
		h.invalidRequest(w)
	case errors.Is(err, app.ErrEventTimeOutOfRange):
		h.writeError(w, http.StatusUnprocessableEntity, "event_time_out_of_range", "Event time is outside the ingestion interval.")
	default:
		if r.Context().Err() == nil {
			attrs = append(attrs, slog.String("method", r.Method), slog.String("path", r.URL.Path), slog.Any("error", err))
			h.log.LogAttrs(r.Context(), slog.LevelError, "metrics request failed", attrs...)
		}
		h.writeError(w, http.StatusServiceUnavailable, "storage_unavailable", "Storage temporarily unavailable.")
	}
}

func (h *handler) writeError(w http.ResponseWriter, status int, code, message string) {
	h.writeJSON(w, status, errorResponse{Code: code, Message: message})
}

func (h *handler) writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		h.log.Debug("write HTTP response", "error", err)
	}
}
