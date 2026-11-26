//go:build integration

package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/stdlib"

	"github.com/shoksin/metric-aggregation/internal/adapters/postgres"
	"github.com/shoksin/metric-aggregation/internal/app"
	"github.com/shoksin/metric-aggregation/internal/domain"
	"github.com/shoksin/metric-aggregation/internal/testpostgres"
	"github.com/shoksin/metric-aggregation/migrations"
)

func TestHTTPPostgresRoundTrip(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	pool := testpostgres.Open(t, ctx)
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	if _, err := migrations.Up(ctx, db); err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.DiscardHandler)
	store := postgres.NewStore(pool)
	server := httptest.NewServer(New(app.NewService(store, store), logger))
	defer server.Close()

	start := time.Now().UTC().Truncate(time.Minute).Add(-2 * time.Minute)
	const id = "706c16a4-a6bc-4936-8544-d360b1df5a6a"
	batch := func(id string, times []time.Time, values []int) []byte {
		t.Helper()
		type sample struct {
			Name      string            `json:"name"`
			Labels    map[string]string `json:"labels"`
			Timestamp time.Time         `json:"timestamp"`
			Value     int               `json:"value"`
		}
		points := make([]sample, 0, len(times))
		for i, ts := range times {
			points = append(points, sample{
				domain.RequestDurationMS,
				map[string]string{"service": "checkout", "route": "/orders/{id}"},
				ts, values[i],
			})
		}
		raw, err := json.Marshal(map[string]any{"batch_id": id, "samples": points})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}

	times := []time.Time{start.Add(time.Minute - 1), start.Add(59 * time.Second), start.Add(time.Minute)}
	original := batch(id, times, []int{20, 40, 90})
	post := func(raw []byte, status int) []byte {
		t.Helper()
		return request(t, ctx, server, http.MethodPost, "/v1/batches", raw, status)
	}
	for _, result := range []app.BatchResult{app.BatchApplied, app.BatchDuplicate} {
		requireJSON(t, post(original, http.StatusOK), batchResponse{ID: id, Result: result})
	}
	for _, tt := range []struct {
		body   []byte
		status int
		code   string
	}{
		{batch(id, times, []int{20, 41, 90}), http.StatusConflict, "batch_conflict"},
		{[]byte(`{"batch_id":""}`), http.StatusBadRequest, "invalid_request"},
		{batch("bad-id", times, []int{20, 40, 90}), http.StatusBadRequest, "invalid_request"},
		{batch("a06c16a4-a6bc-4936-8544-d360b1df5a6a", times, []int{20, -1, 90}), http.StatusBadRequest, "invalid_request"},
		{bytes.Repeat([]byte{' '}, maxBatchBytes+1), http.StatusRequestEntityTooLarge, "body_too_large"},
		{batch("b06c16a4-a6bc-4936-8544-d360b1df5a6a", []time.Time{start.Add(-25 * time.Hour)}, []int{20}), http.StatusUnprocessableEntity, "event_time_out_of_range"},
	} {
		var got errorResponse
		if err := json.Unmarshal(post(tt.body, tt.status), &got); err != nil || got.Code != tt.code {
			t.Fatalf("got error code %q, want %q (%v)", got.Code, tt.code, err)
		}
	}

	path := func(route string) string {
		params := url.Values{
			"name": {domain.RequestDurationMS}, "service": {"checkout"}, "route": {route},
			"from": {start.Format(minuteLayout)}, "to": {start.Add(2 * time.Minute).Format(minuteLayout)},
		}
		return "/v1/series/windows?" + params.Encode()
	}
	want := []windowResponse{
		{start.Format(minuteLayout), "2", "60", 20, 40, "30.000"},
		{start.Add(time.Minute).Format(minuteLayout), "1", "90", 90, 90, "90.000"},
	}
	requireJSON(t, request(t, ctx, server, http.MethodGet, path("/orders/{id}"), nil, http.StatusOK), want)
	requireJSON(t, request(t, ctx, server, http.MethodGet, path("/empty"), nil, http.StatusOK), []windowResponse{})

	got := request(t, ctx, server, http.MethodGet, path("/orders/{id}")+"&service=other", nil, http.StatusBadRequest)
	var failure errorResponse
	if err := json.Unmarshal(got, &failure); err != nil || failure.Code != "invalid_request" {
		t.Fatalf("duplicate query parameter response: %s", got)
	}

	server.Close()
	store = postgres.NewStore(pool)
	restarted := httptest.NewServer(New(app.NewService(store, store), logger))
	defer restarted.Close()
	requireJSON(t, request(t, ctx, restarted, http.MethodGet, path("/orders/{id}"), nil, http.StatusOK), want)
}

func request(t *testing.T, ctx context.Context, server *httptest.Server, method, path string, body []byte, status int) []byte {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, method, server.URL+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != status || resp.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("%s %s got HTTP %d, expected %d with JSON body: %s", method, path, resp.StatusCode, status, raw)
	}
	return raw
}

func requireJSON(t *testing.T, raw []byte, want any) {
	t.Helper()
	expected, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(raw)) != string(expected) {
		t.Fatalf("got %s, want %s", raw, expected)
	}
}
