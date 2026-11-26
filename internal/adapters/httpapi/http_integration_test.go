//go:build integration

package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/stdlib"

	"github.com/shoksin/metric-aggregation/internal/adapters/postgres"
	"github.com/shoksin/metric-aggregation/internal/app"
	"github.com/shoksin/metric-aggregation/internal/domain"
	"github.com/shoksin/metric-aggregation/internal/observability"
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
	service := app.NewService(store, store)
	server := newQueuedTestServer(t, service, logger, 1, 1, 4)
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
	checkIngestionMetrics(t, ctx, server, id)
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
	service = app.NewService(store, store)
	restarted := newQueuedTestServer(t, service, logger, 1, 1, 4)
	defer restarted.Close()
	requireJSON(t, request(t, ctx, restarted, http.MethodGet, path("/orders/{id}"), nil, http.StatusOK), want)
}

func request(t *testing.T, ctx context.Context, server *httptest.Server, method, path string, body []byte, status int) []byte {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, method, server.URL+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if method == http.MethodPost || method == http.MethodPut {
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

func checkIngestionMetrics(t *testing.T, ctx context.Context, server *httptest.Server, batchID string) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("scrape returned status %d, error %v", resp.StatusCode, err)
	}
	for _, want := range []string{
		`metricsd_http_requests_total{code="200",route="/v1/batches"} 2`,
		`metricsd_ingestion_batches_total{result="applied"} 1`,
		`metricsd_ingestion_batches_total{result="duplicate"} 1`,
		`metricsd_ingestion_committed_samples_total 3`,
	} {
		if !strings.Contains("\n"+string(body), "\n"+want+"\n") {
			t.Errorf("missing metric %s", want)
		}
	}
	if strings.Contains(string(body), batchID) || strings.Contains(string(body), "/orders/{id}") {
		t.Fatal("metrics expose per-batch or per-series data as labels")
	}
}

func newQueuedTestServer(t *testing.T, service *app.Service, logger *slog.Logger, workers, queueSize, maxRequests int) *httptest.Server {
	t.Helper()
	telemetry := observability.New()
	ingestion, err := app.NewIngestionPool(telemetry.InstrumentIngester(service, logger), workers, queueSize)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(New(ingestion, service, logger, Config{
		MaxRequests: maxRequests, ObserveRequest: telemetry.ObserveHTTP, MetricsHandler: telemetry.Handler(),
	}))
	t.Cleanup(func() {
		server.Close()
		ingestion.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := ingestion.Wait(ctx); err != nil {
			t.Error(err)
		}
	})
	return server
}

func TestConcurrentHTTPPostgresRoundTrip(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	pool := testpostgres.Open(t, ctx)
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	if _, err := migrations.Up(ctx, db); err != nil {
		t.Fatal(err)
	}
	store := postgres.NewStore(pool)
	service := app.NewService(store, store)
	logger := slog.New(slog.DiscardHandler)
	start := time.Now().UTC().Truncate(time.Minute).Add(-2 * time.Minute)

	for _, workers := range []int{1, 4} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			server := newQueuedTestServer(t, service, logger, workers, 64, 64)
			route := fmt.Sprintf("/workers-%d", workers)
			event := start.Add(15 * time.Second).Format(time.RFC3339)
			const unique = 40
			const repeats = 16
			type submitResult struct {
				status int
				data   batchResponse
				err    error
			}
			startSubmissions := make(chan struct{})
			results := make(chan submitResult, unique+repeats)
			var senders sync.WaitGroup
			for i := range unique + repeats {
				value := i % unique
				id := fmt.Sprintf("706c16a4-a6bc-4936-8544-%012d", workers*1000+value)
				raw := fmt.Sprintf(`{"batch_id":"%s","samples":[{"name":"request_duration_ms","labels":{"service":"checkout","route":"%s"},"timestamp":"%s","value":%d}]}`,
					id, route, event, value+1)
				senders.Go(func() {
					<-startSubmissions
					req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/v1/batches", strings.NewReader(raw))
					if err != nil {
						results <- submitResult{err: err}
						return
					}
					req.Header.Set("Content-Type", "application/json")
					resp, err := server.Client().Do(req)
					if err != nil {
						results <- submitResult{err: err}
						return
					}
					defer resp.Body.Close()
					var body batchResponse
					err = json.NewDecoder(resp.Body).Decode(&body)
					results <- submitResult{status: resp.StatusCode, data: body, err: err}
				})
			}
			close(startSubmissions)
			senders.Wait()
			close(results)
			applied := make(map[string]bool, unique)
			duplicates := 0
			for result := range results {
				if result.err != nil || result.status != http.StatusOK {
					t.Fatalf("POST failed: %+v", result)
				}
				switch result.data.Result {
				case app.BatchApplied:
					if applied[result.data.ID] {
						t.Fatalf("applied twice: %s", result.data.ID)
					}
					applied[result.data.ID] = true
				case app.BatchDuplicate:
					duplicates++
				default:
					t.Fatalf("unexpected result: %+v", result)
				}
			}
			if len(applied) != unique || duplicates != repeats {
				t.Fatalf("got %d applied and %d duplicate responses", len(applied), duplicates)
			}
			params := url.Values{
				"name": {domain.RequestDurationMS}, "service": {"checkout"}, "route": {route},
				"from": {start.Format(minuteLayout)}, "to": {start.Add(time.Minute).Format(minuteLayout)},
			}
			// Independent reference for the values 1 through 40, each counted once.
			want := []windowResponse{{start.Format(minuteLayout), "40", "820", 1, 40, "20.500"}}
			raw := request(t, ctx, server, http.MethodGet, "/v1/series/windows?"+params.Encode(), nil, http.StatusOK)
			requireJSON(t, raw, want)
		})
	}
}
