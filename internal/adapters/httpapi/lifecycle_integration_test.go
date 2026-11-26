//go:build integration

package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/shoksin/metric-aggregation/internal/adapters/postgres"
	"github.com/shoksin/metric-aggregation/internal/app"
	"github.com/shoksin/metric-aggregation/internal/testpostgres"
	"github.com/shoksin/metric-aggregation/migrations"
)

func TestHTTPDatabaseLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	pool := testpostgres.Open(t, ctx)
	store := postgres.NewStore(pool)
	service := app.NewService(store, store)
	ingestion, err := app.NewIngestionPool(service, 2, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ingestion.Close()
		if err := ingestion.Wait(ctx); err != nil {
			t.Error(err)
		}
	}()
	router := New(ingestion, service, slog.New(slog.DiscardHandler),
		Config{MaxRequests: 8, CheckReady: store.CheckReady})

	var dropNextPost atomic.Bool
	discarded := make(chan batchResponse, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || !dropNextPost.Swap(false) {
			router.ServeHTTP(w, r)
			return
		}
		response := httptest.NewRecorder()
		router.ServeHTTP(response, r)
		var result batchResponse
		if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &result) != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_ = conn.Close()
		discarded <- result
	}))
	defer server.Close()

	checkHealth := func(t *testing.T, route string, status int, expected string) {
		t.Helper()
		requireJSON(t, request(t, ctx, server, http.MethodGet, route, nil, status), healthResponse{expected})
	}
	checkHealth(t, "/livez", http.StatusOK, "ok")
	checkHealth(t, "/readyz", http.StatusServiceUnavailable, "unavailable")
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	if _, err := migrations.Up(ctx, db); err != nil {
		t.Fatal(err)
	}
	checkHealth(t, "/readyz", http.StatusOK, "ok")

	start := time.Now().UTC().Truncate(time.Minute).Add(-3 * time.Minute)
	post := func(t *testing.T, body []byte, status int) []byte {
		t.Helper()
		return request(t, ctx, server, http.MethodPost, "/v1/batches", body, status)
	}
	checkWindows := func(t *testing.T, route string, want []windowResponse) {
		t.Helper()
		path := lifecycleWindowsQuery(route, start)
		requireJSON(t, request(t, ctx, server, http.MethodGet, path, nil, http.StatusOK), want)
	}
	checkAbsent := func(t *testing.T, id string) {
		t.Helper()
		var count int
		err := pool.QueryRow(ctx, "SELECT count(*) FROM processed_batches WHERE batch_id = $1", id).Scan(&count)
		if err != nil || count != 0 {
			t.Fatalf("expected no batch marker for %s, got %d, %v", id, count, err)
		}
	}
	wantUnavailable := errorResponse{"storage_unavailable", "Storage temporarily unavailable."}

	t.Run("database outage and recovery", func(t *testing.T) {
		const id = "706c16a4-a6bc-4936-8544-000000000011"
		body := lifecycleBatch(t, id, "/outage", start, 20)
		// Keep the endpoint stable while rejecting new connections and
		// terminating existing ones. Docker can remap ports after a restart.
		adminConfig := pool.Config().ConnConfig.Copy()
		database := adminConfig.Database
		adminConfig.Database = "template1"
		admin, err := pgx.ConnectConfig(ctx, adminConfig)
		if err != nil {
			t.Fatal(err)
		}
		databaseSQL := "ALTER DATABASE " + pgx.Identifier{database}.Sanitize()
		restored := false
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			defer admin.Close(cleanup)
			if !restored {
				if _, err := admin.Exec(cleanup, databaseSQL+" ALLOW_CONNECTIONS true"); err != nil {
					t.Errorf("restore database connections: %v", err)
				}
			}
		})
		if _, err := admin.Exec(ctx, databaseSQL+" ALLOW_CONNECTIONS false"); err != nil {
			t.Fatal(err)
		}
		var terminated bool
		err = admin.QueryRow(ctx, `
			SELECT coalesce(bool_and(pg_terminate_backend(pid, 5000)), true)
			FROM pg_stat_activity
			WHERE datname = $1 AND backend_type = 'client backend'`, database).Scan(&terminated)
		if err != nil || !terminated {
			t.Fatalf("disconnect database clients: terminated=%v, err=%v", terminated, err)
		}
		checkHealth(t, "/livez", http.StatusOK, "ok")
		checkHealth(t, "/readyz", http.StatusServiceUnavailable, "unavailable")
		requireJSON(t, post(t, body, http.StatusServiceUnavailable), wantUnavailable)
		path := lifecycleWindowsQuery("/outage", start)
		requireJSON(t, request(t, ctx, server, http.MethodGet, path, nil, http.StatusServiceUnavailable), wantUnavailable)
		if _, err := admin.Exec(ctx, databaseSQL+" ALLOW_CONNECTIONS true"); err != nil {
			t.Fatal(err)
		}
		restored = true
		awaitReadiness(t, ctx, server)
		checkAbsent(t, id)
		requireJSON(t, post(t, body, http.StatusOK), batchResponse{ID: id, Result: app.BatchApplied})
		checkWindows(t, "/outage", []windowResponse{{start.Format(minuteLayout), "1", "20", 20, 20, "20.000"}})
	})

	t.Run("failed second window and exact retry", func(t *testing.T) {
		const id = "706c16a4-a6bc-4936-8544-000000000012"
		body := lifecycleBatch(t, id, "/rollback", start, 20, 999)
		if _, err := pool.Exec(ctx, "ALTER TABLE metric_windows ADD CONSTRAINT test_disallow_999 CHECK (max_ms <> 999)"); err != nil {
			t.Fatal(err)
		}
		requireJSON(t, post(t, body, http.StatusServiceUnavailable), wantUnavailable)
		checkAbsent(t, id)
		checkWindows(t, "/rollback", []windowResponse{})
		if _, err := pool.Exec(ctx, "ALTER TABLE metric_windows DROP CONSTRAINT test_disallow_999"); err != nil {
			t.Fatal(err)
		}
		requireJSON(t, post(t, body, http.StatusOK), batchResponse{ID: id, Result: app.BatchApplied})
		checkWindows(t, "/rollback", []windowResponse{
			{start.Format(minuteLayout), "1", "20", 20, 20, "20.000"},
			{start.Add(time.Minute).Format(minuteLayout), "1", "999", 999, 999, "999.000"},
		})
	})

	t.Run("lost response after commit", func(t *testing.T) {
		const id = "706c16a4-a6bc-4936-8544-000000000013"
		body := lifecycleBatch(t, id, "/lost-response", start, 30)
		dropNextPost.Store(true)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/v1/batches", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := server.Client().Do(req)
		if resp != nil {
			resp.Body.Close()
		}
		if !errors.Is(err, io.EOF) {
			t.Fatalf("expected connection close before a response, got %v", err)
		}
		select {
		case result := <-discarded:
			if result.ID != id || result.Result != app.BatchApplied {
				t.Fatalf("unexpected discarded result %+v", result)
			}
		case <-ctx.Done():
			t.Fatal("initial commit was not observed")
		}
		want := []windowResponse{{start.Format(minuteLayout), "1", "30", 30, 30, "30.000"}}
		checkWindows(t, "/lost-response", want)
		requireJSON(t, post(t, body, http.StatusOK), batchResponse{ID: id, Result: app.BatchDuplicate})
		checkWindows(t, "/lost-response", want)
	})
}

func lifecycleBatch(t *testing.T, id, route string, start time.Time, values ...int) []byte {
	t.Helper()
	points := make([]map[string]any, 0, len(values))
	for i, value := range values {
		points = append(points, map[string]any{
			"name":      "request_duration_ms",
			"labels":    map[string]string{"service": "checkout", "route": route},
			"timestamp": start.Add(time.Duration(i) * time.Minute).Format(time.RFC3339),
			"value":     value,
		})
	}
	body, err := json.Marshal(map[string]any{"batch_id": id, "samples": points})
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func lifecycleWindowsQuery(route string, start time.Time) string {
	params := url.Values{
		"name": {"request_duration_ms"}, "service": {"checkout"}, "route": {route},
		"from": {start.Format(minuteLayout)}, "to": {start.Add(2 * time.Minute).Format(minuteLayout)},
	}
	return "/v1/series/windows?" + params.Encode()
}

func awaitReadiness(t *testing.T, ctx context.Context, server *httptest.Server) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/readyz", nil)
		if err != nil {
			t.Fatal(err)
		}
		last := ""
		if reply, err := server.Client().Do(req); err == nil {
			reply.Body.Close()
			if reply.StatusCode == http.StatusOK {
				return
			}
			last = fmt.Sprintf("HTTP %d", reply.StatusCode)
		} else {
			last = err.Error()
		}
		select {
		case <-ctx.Done():
			t.Fatalf("database readiness did not recover: %s (%v)", last, ctx.Err())
		case <-ticker.C:
		}
	}
}
