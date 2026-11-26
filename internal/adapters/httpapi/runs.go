package httpapi

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"time"
	"unicode/utf8"

	"github.com/go-chi/chi/v5"

	"github.com/shoksin/metric-aggregation/internal/app"
)

func (h *handler) registerRunRoutes(router *chi.Mux, observe func(string, int, time.Duration)) {
	for _, route := range []struct {
		method, pattern string
		handler         http.HandlerFunc
	}{
		{http.MethodGet, "/v1/runs", h.listRuns},
		{http.MethodGet, "/v1/runs/{run_id}", h.getRun},
		{http.MethodPut, "/v1/runs/{run_id}", h.putRun},
		{http.MethodPut, "/v1/runs/{run_id}/result", h.putRunResult},
		{http.MethodGet, "/v1/runs/{run_id}/windows", h.getRunWindows},
		{http.MethodGet, "/v1/runs/{run_id}/statistics", h.getRunProfile},
		{http.MethodPost, "/v1/runs/{run_id}/batches", h.postBatch},
	} {
		router.MethodFunc(route.method, route.pattern, observeHTTP(route.pattern, route.handler, observe))
	}
}

func (h *handler) listRuns(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := requestContext(r)
	defer cancel()
	runs, err := h.runs.List(ctx)
	if err != nil {
		h.appError(w, r, err)
		return
	}
	if runs == nil {
		runs = []app.Run{}
	}
	h.writeJSON(w, http.StatusOK, runs)
}

func (h *handler) getRun(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := requestContext(r)
	defer cancel()
	run, err := h.runs.Get(ctx, chi.URLParam(r, "run_id"))
	h.writeRun(w, r, run, err)
}

func (h *handler) putRun(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := requestContext(r)
	defer cancel()
	var spec app.RunSpec
	if !h.decodeRunBody(w, r, map[string]any{
		"revision": &spec.Revision, "scenario": &spec.Scenario, "route": &spec.Route, "environment": &spec.Environment,
	}, map[string]*int64{
		"rate": &spec.Rate, "duration_seconds": &spec.DurationSeconds, "warmup_seconds": &spec.WarmupSeconds,
	}) {
		return
	}
	run, err := h.runs.Register(ctx, chi.URLParam(r, "run_id"), spec)
	h.writeRun(w, r, run, err)
}

func (h *handler) putRunResult(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := requestContext(r)
	defer cancel()
	var result app.RunResult
	if !h.decodeRunBody(w, r, make(map[string]any), map[string]*int64{
		"expected_samples": &result.ExpectedSamples, "expected_sum_ms": &result.ExpectedSumMS,
		"dropped_iterations": &result.DroppedIterations,
	}) {
		return
	}
	run, err := h.runs.Finish(ctx, chi.URLParam(r, "run_id"), result)
	h.writeRun(w, r, run, err)
}

func (h *handler) writeRun(w http.ResponseWriter, r *http.Request, run app.Run, err error) {
	if err != nil {
		h.appError(w, r, err)
		return
	}
	h.writeJSON(w, http.StatusOK, run)
}

func (h *handler) getRunWindows(w http.ResponseWriter, r *http.Request) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(query) != 2 || len(query["from"]) != 1 || len(query["to"]) != 1 {
		h.invalidRequest(w)
		return
	}
	from, fromErr := parseMinute(query.Get("from"))
	to, toErr := parseMinute(query.Get("to"))
	if fromErr != nil || toErr != nil {
		h.invalidRequest(w)
		return
	}
	ctx, cancel := requestContext(r)
	defer cancel()
	windows, err := h.runs.Windows(ctx, chi.URLParam(r, "run_id"), from, to)
	if err != nil {
		h.appError(w, r, err)
		return
	}
	h.writeWindows(w, windows)
}

func (h *handler) getRunProfile(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := requestContext(r)
	defer cancel()
	profile, err := h.runs.Profile(ctx, chi.URLParam(r, "run_id"))
	if err != nil {
		h.appError(w, r, err)
		return
	}
	h.writeJSON(w, http.StatusOK, profile)
}

func (h *handler) decodeRunBody(w http.ResponseWriter, r *http.Request, fields map[string]any, integers map[string]*int64) bool {
	contentType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || contentType != "application/json" {
		h.invalidRequest(w)
		return false
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
	var limit *http.MaxBytesError
	if errors.As(err, &limit) {
		h.writeError(w, http.StatusRequestEntityTooLarge, "body_too_large", "Request exceeds 4096 bytes.")
		return false
	}
	if err != nil || !utf8.Valid(body) {
		h.invalidRequest(w)
		return false
	}
	raw := make(map[string]*json.RawMessage, len(integers))
	for key := range integers {
		raw[key] = new(json.RawMessage)
		fields[key] = raw[key]
	}
	if err := decodeObject(body, fields); err != nil {
		h.invalidRequest(w)
		return false
	}
	for key, target := range integers {
		if *target, err = decodeInteger(*raw[key]); err != nil {
			h.invalidRequest(w)
			return false
		}
	}
	return true
}
