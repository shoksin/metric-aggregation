//go:build integration

package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/stdlib"

	"github.com/shoksin/metric-aggregation/internal/adapters/postgres"
	"github.com/shoksin/metric-aggregation/internal/app"
	"github.com/shoksin/metric-aggregation/internal/domain"
	"github.com/shoksin/metric-aggregation/internal/testpostgres"
	"github.com/shoksin/metric-aggregation/migrations"
)

func TestRunRegistryRoundTrip(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	pool := testpostgres.Open(t, ctx)
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	if _, err := migrations.Up(ctx, db); err != nil {
		t.Fatal(err)
	}
	store := postgres.NewStore(pool)
	newServer := func() *httptest.Server {
		service := app.NewService(store, store)
		ingestion, err := app.NewIngestionPool(service, 4, 8)
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(New(ingestion, service, slog.New(slog.DiscardHandler), Config{
			MaxRequests: 16, Runs: app.NewRunRegistry(store),
		}))
		t.Cleanup(func() {
			srv.Close()
			ingestion.Close()
			stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := ingestion.Wait(stop); err != nil {
				t.Error(err)
			}
		})
		return srv
	}
	server := newServer()
	call := func(method, path string, body []byte, status int) []byte {
		t.Helper()
		return request(t, ctx, server, method, path, body, status)
	}
	start := time.Now().UTC().Truncate(time.Minute).Add(-time.Minute)
	spec := []byte(`{"revision":"stable","scenario":"single-get","route":"/checkout","environment":"test","rate":10,"duration_seconds":15,"warmup_seconds":0}`)
	result := func(count, sum, dropped int) []byte {
		return fmt.Appendf(nil, `{"expected_samples":%d,"expected_sum_ms":%d,"dropped_iterations":%d}`, count, sum, dropped)
	}
	payload := func(batchID, runID, route string, at time.Time, value int) []byte {
		return fmt.Appendf(nil, `{"batch_id":%q,"samples":[{"name":"request_duration_ms","labels":{"service":%q,"route":%q},"timestamp":%q,"value":%d}]}`,
			batchID, app.RunServiceLabel(runID), route, at.Format(time.RFC3339Nano), value)
	}
	readRun := func(raw []byte) app.Run {
		t.Helper()
		var run app.Run
		if err := json.Unmarshal(raw, &run); err != nil {
			t.Fatal(err)
		}
		return run
	}
	requireState := func(raw []byte, status app.RunStatus, samples, sum int64) app.Run {
		t.Helper()
		run := readRun(raw)
		if run.Status != status || run.AcceptedSamples != samples || run.AcceptedSumMS != sum {
			t.Fatalf("wrong run state: %s", raw)
		}
		return run
	}
	const runID = "706c16a4-a6bc-4936-8544-d360b1df5a6a"
	const missingID = "106c16a4-a6bc-4936-8544-d360b1df5a6a"
	const batchID = "206c16a4-a6bc-4936-8544-d360b1df5a6a"
	const secondID = "306c16a4-a6bc-4936-8544-d360b1df5a6a"
	const lateID = "406c16a4-a6bc-4936-8544-d360b1df5a6a"
	path := "/v1/runs/" + runID
	query := url.Values{"from": {start.Format(minuteLayout)}, "to": {start.Add(2 * time.Minute).Format(minuteLayout)}}
	windowsPath := path + "/windows?" + query.Encode()

	requireJSON(t, call("GET", "/v1/runs", nil, 200), []app.Run{})
	call("GET", path, nil, 404)
	call("GET", windowsPath, nil, 404)
	call("GET", path+"/statistics", nil, 404)
	call("POST", path+"/batches", payload(batchID, runID, "/checkout", start, 20), 404)
	registration := requireState(call("PUT", path, spec, 200), app.RunRunning, 0, 0)
	if registration.ID != runID || registration.Spec.Route != "/checkout" || registration.Result != nil {
		t.Fatalf("unexpected registration: %+v", registration)
	}
	requireJSON(t, call("PUT", path, spec, 200), registration)
	requireJSON(t, call("GET", path+"/statistics", nil, 200), app.RunProfile{
		RunID: runID, Windows: []app.WindowProfile{},
	})
	different := bytes.Replace(spec, []byte("stable"), []byte("candidate"), 1)
	call("PUT", path, different, 409)
	call("PUT", "/v1/runs/"+missingID, bytes.Replace(spec, []byte(`"warmup_seconds":0`), []byte(`"warmup_seconds":null`), 1), 400)
	call("POST", path+"/batches", payload(batchID, runID, "/catalog", start, 20), 400)
	first := payload(batchID, runID, "/checkout", start, 20)
	second := payload(secondID, runID, "/checkout", start.Add(time.Minute), 40)
	requireJSON(t, call("POST", path+"/batches", first, 200), batchResponse{batchID, app.BatchApplied})
	requireJSON(t, call("POST", path+"/batches", first, 200), batchResponse{batchID, app.BatchDuplicate})
	call("POST", "/v1/batches", first, 409)
	call("POST", path+"/batches", second, 200)
	requireState(call("GET", path, nil, 200), app.RunRunning, 2, 60)

	manifest := result(2, 60, 0)
	sealed := requireState(call("PUT", path+"/result", manifest, 200), app.RunComplete, 2, 60)
	if sealed.FinishedAt == nil || sealed.Result == nil || sealed.Result.ExpectedSamples != 2 {
		t.Fatalf("missing result in finalized run: %+v", sealed)
	}
	requireJSON(t, call("PUT", path+"/result", manifest, 200), sealed)
	call("PUT", path+"/result", result(2, 61, 0), 409)
	requireJSON(t, call("POST", path+"/batches", first, 200), batchResponse{batchID, app.BatchDuplicate})
	late := payload(lateID, runID, "/checkout", start, 100)
	call("POST", path+"/batches", late, 409)
	// A rejected late batch and a legacy batch do not change the scoped aggregate.
	requireJSON(t, call("POST", "/v1/batches", late, 200), batchResponse{lateID, app.BatchApplied})
	server.Close()
	server = newServer()
	requireJSON(t, call("GET", path, nil, 200), sealed)
	requireJSON(t, call("GET", windowsPath, nil, 200), []windowResponse{
		{start.Format(minuteLayout), "1", "20", 20, 20, "20.000"},
		{start.Add(time.Minute).Format(minuteLayout), "1", "40", 40, 40, "40.000"},
	})
	var withoutStatuses app.RunProfile
	if err := json.Unmarshal(call("GET", path+"/statistics", nil, 200), &withoutStatuses); err != nil ||
		withoutStatuses.Summary.Count != 2 || withoutStatuses.Summary.HistogramCount != 2 ||
		withoutStatuses.Summary.ErrorRate != nil || withoutStatuses.Summary.P95 == nil {
		t.Fatalf("old requests with missing statuses: %+v, %v", withoutStatuses, err)
	}

	droppedPath := "/v1/runs/" + missingID
	call("PUT", droppedPath, spec, 200)
	call("POST", droppedPath+"/batches", payload("506c16a4-a6bc-4936-8544-d360b1df5a6a", missingID, "/checkout", start, 20), 200)
	dropped := requireState(call("PUT", droppedPath+"/result", result(1, 20, 1), 200), app.RunIncomplete, 1, 20)
	requireJSON(t, call("GET", "/v1/runs", nil, 200), []app.Run{dropped, sealed})

	t.Run("manifest must match delivered count and sum", func(t *testing.T) {
		for _, tc := range []struct {
			runID, batchID string
			count, sum     int
		}{
			{"906c16a4-a6bc-4936-8544-d360b1df5a6a", "a06c16a4-a6bc-4936-8544-d360b1df5a6a", 2, 20},
			{"b06c16a4-a6bc-4936-8544-d360b1df5a6a", "c06c16a4-a6bc-4936-8544-d360b1df5a6a", 1, 21},
		} {
			path := "/v1/runs/" + tc.runID
			call("PUT", path, spec, 200)
			call("POST", path+"/batches", payload(tc.batchID, tc.runID, "/checkout", start, 20), 200)
			requireState(call("PUT", path+"/result", result(tc.count, tc.sum, 0), 200), app.RunIncomplete, 1, 20)
		}
	})

	t.Run("finish overlaps worker", func(t *testing.T) {
		const id = "606c16a4-a6bc-4936-8544-d360b1df5a6a"
		path := "/v1/runs/" + id
		call("PUT", path, spec, 200)
		startRace := make(chan struct{})
		post, finish := make(chan *httptest.ResponseRecorder, 1), make(chan *httptest.ResponseRecorder, 1)
		invoke := func(method, path string, data []byte, reply chan<- *httptest.ResponseRecorder) {
			<-startRace
			req := httptest.NewRequestWithContext(ctx, method, path, bytes.NewReader(data))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			server.Config.Handler.ServeHTTP(rec, req)
			reply <- rec
		}
		go invoke("POST", path+"/batches", payload("806c16a4-a6bc-4936-8544-d360b1df5a6a", id, "/checkout", start, 20), post)
		go invoke("PUT", path+"/result", result(1, 20, 0), finish)
		close(startRace)
		batch, completed := <-post, <-finish
		if completed.Code != 200 {
			t.Fatalf("finish HTTP %d: %s", completed.Code, completed.Body)
		}
		if batch.Code == 200 {
			requireState(completed.Body.Bytes(), app.RunComplete, 1, 20)
			requireJSON(t, call("GET", path+"/windows?"+query.Encode(), nil, 200),
				[]windowResponse{{start.Format(minuteLayout), "1", "20", 20, 20, "20.000"}})
		} else if batch.Code == 409 {
			requireState(completed.Body.Bytes(), app.RunIncomplete, 0, 0)
			requireJSON(t, call("GET", path+"/windows?"+query.Encode(), nil, 200), []windowResponse{})
		} else {
			t.Fatalf("batch HTTP %d: %s", batch.Code, batch.Body)
		}
	})

	t.Run("histograms merge and retries do not change results", func(t *testing.T) {
		const id = "d06c16a4-a6bc-4936-8544-d360b1df5a6a"
		path := "/v1/runs/" + id
		call("PUT", path, spec, 200)
		sample := func(at time.Time, value, status int) json.RawMessage {
			return json.RawMessage(fmt.Appendf(nil, `{"name":"request_duration_ms","labels":{"service":%q,"route":"/checkout"},"timestamp":%q,"value":%d,"http_status":%d}`,
				app.RunServiceLabel(id), at.Format(time.RFC3339Nano), value, status))
		}
		batch := func(id string, samples []json.RawMessage) []byte {
			t.Helper()
			body, err := json.Marshal(map[string]any{"batch_id": id, "samples": samples})
			if err != nil {
				t.Fatal(err)
			}
			return body
		}
		short := sample(start, 18, 200)
		long := sample(start, 94, 503)
		timeout := sample(start.Add(time.Minute), 97, 0)
		const firstID = "e06c16a4-a6bc-4936-8544-d360b1df5a6a"
		first := batch(firstID, bytesToSamples(short, 10))
		call("POST", "/v1/batches", first, 400)
		call("POST", path+"/batches", batch(firstID, []json.RawMessage{sample(start, 18, 99)}), 400)
		requireJSON(t, call("POST", path+"/batches", first, 200), batchResponse{firstID, app.BatchApplied})
		second := append(bytesToSamples(short, 9), long, timeout)
		call("POST", path+"/batches", batch("f06c16a4-a6bc-4936-8544-d360b1df5a6a", second), 200)
		call("PUT", path+"/result", result(21, 19*18+94+97, 0), 200)
		before := call("GET", path+"/statistics", nil, 200)
		requireJSON(t, call("POST", path+"/batches", first, 200), batchResponse{firstID, app.BatchDuplicate})
		if after := call("GET", path+"/statistics", nil, 200); !bytes.Equal(before, after) {
			t.Fatalf("retry changed statistics: %s -> %s", before, after)
		}
		totalRate, firstRate, secondRate := 2.0/21, 1.0/20, 1.0
		requireJSON(t, before, app.RunProfile{
			RunID: id,
			Summary: app.ProfileStats{
				Count: 21, HistogramCount: 21, StatusSamples: 21, FailedSamples: 2,
				P95: &domain.LatencyRange{LowerMS: 91, UpperMS: 97}, ErrorRate: &totalRate,
			},
			Windows: []app.WindowProfile{
				{Start: start, ProfileStats: app.ProfileStats{
					Count: 20, HistogramCount: 20, StatusSamples: 20, FailedSamples: 1,
					P95: &domain.LatencyRange{LowerMS: 18, UpperMS: 18}, ErrorRate: &firstRate,
				}},
				{Start: start.Add(time.Minute), ProfileStats: app.ProfileStats{
					Count: 1, HistogramCount: 1, StatusSamples: 1, FailedSamples: 1,
					P95: &domain.LatencyRange{LowerMS: 97, UpperMS: 97}, ErrorRate: &secondRate,
				}},
			},
		})

		// A window from the earlier schema has no buckets or known HTTP statuses.
		if _, err := pool.Exec(ctx, "DELETE FROM run_latency_buckets WHERE run_id = $1 AND window_start = $2", id, start); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, "UPDATE run_windows SET status_samples = 0, failed_samples = 0 WHERE run_id = $1 AND window_start = $2", id, start); err != nil {
			t.Fatal(err)
		}
		var partial app.RunProfile
		if err := json.Unmarshal(call("GET", path+"/statistics", nil, 200), &partial); err != nil ||
			partial.Summary.Count != 21 || partial.Summary.HistogramCount != 1 ||
			partial.Summary.StatusSamples != 1 || partial.Summary.P95 != nil || partial.Summary.ErrorRate != nil {
			t.Fatalf("mixed historical coverage: %+v, %v", partial, err)
		}
	})

	t.Run("expiry removes history and windows together", func(t *testing.T) {
		cutoff := time.Now().UTC().Truncate(time.Microsecond).Add(-7 * 24 * time.Hour)
		if _, err := pool.Exec(ctx, "UPDATE test_runs SET finished_at = $1 WHERE run_id = $2", cutoff, runID); err != nil {
			t.Fatal(err)
		}
		if n, err := store.PurgeRuns(ctx, cutoff.Add(-time.Nanosecond), 16); err != nil || n != 0 {
			t.Fatalf("before expiry: removed %d, err %v", n, err)
		}
		if n, err := store.PurgeRuns(ctx, cutoff, 16); err != nil || n != 1 {
			t.Fatalf("at expiry: removed %d, err %v", n, err)
		}
		call("GET", windowsPath, nil, 404)
		var windows int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM run_windows WHERE run_id = $1", runID).Scan(&windows); err != nil || windows != 0 {
			t.Fatalf("remaining windows %d, err %v", windows, err)
		}
	})
}

func bytesToSamples(sample json.RawMessage, count int) []json.RawMessage {
	samples := make([]json.RawMessage, count)
	for i := range samples {
		samples[i] = sample
	}
	return samples
}
