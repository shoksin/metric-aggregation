//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/shoksin/metric-aggregation/internal/adapters/postgres"
	"github.com/shoksin/metric-aggregation/internal/app"
	"github.com/shoksin/metric-aggregation/internal/domain"
	"github.com/shoksin/metric-aggregation/internal/testpostgres"
	"github.com/shoksin/metric-aggregation/migrations"
)

func TestStore(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	pool := testpostgres.Open(t, ctx)
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	if _, err := migrations.Up(ctx, db); err != nil {
		t.Fatal(err)
	}
	store := postgres.NewStore(pool)
	service := app.NewService(store, store)
	start := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
	now := start.Add(time.Minute)

	t.Run("apply, read and retry original bytes", func(t *testing.T) {
		series := testSeries(t, "/orders/{id}")
		otherSeries := testSeries(t, "/orders")
		samples := []domain.Sample{
			{Series: series, Timestamp: now, Value: 90},
			{Series: series, Timestamp: now.Add(-time.Nanosecond), Value: 20},
			{Series: series, Timestamp: now.Add(-time.Second), Value: 40},
			{Series: otherSeries, Timestamp: start, Value: 7},
			{Series: series, Timestamp: start.Add(-time.Minute), Value: 8},
			{Series: series, Timestamp: now.Add(time.Minute), Value: 9},
		}
		first := operation{1, "original body", samples}
		requireOutcome(t, submit(ctx, service, first, now), app.BatchApplied)
		requireOutcome(t, submit(ctx, service, first, now.Add(25*time.Hour)), app.BatchDuplicate)
		first.body = "same samples with changed bytes"
		requireOutcome(t, submit(ctx, service, first, now.Add(25*time.Hour)), app.BatchConflict)
		checkWindows(t, ctx, service, series, start, now.Add(time.Minute),
			window{start, "2", "60", 20, 40, "30.000"}, window{now, "1", "90", 90, 90, "90.000"})
		checkWindows(t, ctx, service, series, now.Add(2*time.Minute), now.Add(3*time.Minute))
		if _, err := service.ListWindows(ctx, series, start.Add(time.Second), now); !errors.Is(err, app.ErrInvalidRequest) {
			t.Fatalf("non-aligned range: got %v", err)
		}
		checkMarkers(t, ctx, pool, 1, 1)
	})

	t.Run("time bounds and rollback for a new invalid batch", func(t *testing.T) {
		series := testSeries(t, "/time")
		oldest, newest := now.Add(-24*time.Hour), now.Add(time.Minute)
		accepted := operation{2, "inclusive bounds", []domain.Sample{
			{Series: series, Timestamp: oldest, Value: 10},
			{Series: series, Timestamp: newest, Value: 20},
		}}
		requireOutcome(t, submit(ctx, service, accepted, now), app.BatchApplied)
		for _, outside := range []time.Time{oldest.Add(-time.Nanosecond), newest.Add(time.Nanosecond)} {
			invalid := operation{3, outside.String(), []domain.Sample{
				{Series: series, Timestamp: now, Value: 30},
				{Series: series, Timestamp: outside, Value: 40},
			}}
			result := submit(ctx, service, invalid, now)
			if result.status != "" || !errors.Is(result.err, app.ErrEventTimeOutOfRange) {
				t.Fatalf("out-of-range batch: %+v", result)
			}
			checkMarkers(t, ctx, pool, 3, 0)
			checkWindows(t, ctx, service, series, now, newest)
		}
		checkWindows(t, ctx, service, series, oldest, oldest.Add(time.Minute),
			window{oldest, "1", "10", 10, 10, "10.000"})
		checkWindows(t, ctx, service, series, newest, newest.Add(time.Minute),
			window{newest, "1", "20", 20, 20, "20.000"})
	})

	t.Run("failed window write rolls back marker and earlier update", func(t *testing.T) {
		series := testSeries(t, "/rollback")
		initial := operation{4, "initial", []domain.Sample{{Series: series, Timestamp: start, Value: 20}}}
		requireOutcome(t, submit(ctx, service, initial, now), app.BatchApplied)
		const constraint = "ALTER TABLE metric_windows ADD CONSTRAINT test_reject_max CHECK (max_ms <> 999)"
		if _, err := pool.Exec(ctx, constraint); err != nil {
			t.Fatal(err)
		}
		mixed := operation{5, "retry after rollback", []domain.Sample{
			{Series: series, Timestamp: start, Value: 60},
			{Series: series, Timestamp: now, Value: 999},
		}}
		failed := submit(ctx, service, mixed, now)
		var writeError *pgconn.PgError
		if !errors.As(failed.err, &writeError) || writeError.ConstraintName != "test_reject_max" || failed.status != "" {
			t.Fatalf("expected failed write, got %+v", failed)
		}
		checkMarkers(t, ctx, pool, 5, 0)
		checkWindows(t, ctx, service, series, start, now.Add(time.Minute),
			window{start, "1", "20", 20, 20, "20.000"})
		if _, err := pool.Exec(ctx, "ALTER TABLE metric_windows DROP CONSTRAINT test_reject_max"); err != nil {
			t.Fatal(err)
		}
		requireOutcome(t, submit(ctx, service, mixed, now), app.BatchApplied)
		checkMarkers(t, ctx, pool, 5, 1)
		checkWindows(t, ctx, service, series, start, now.Add(time.Minute),
			window{start, "2", "80", 20, 60, "40.000"}, window{now, "1", "999", 999, 999, "999.000"})
	})

	t.Run("read and update exact totals exceeding 64 bits", func(t *testing.T) {
		series := testSeries(t, "/large")
		if _, err := pool.Exec(ctx, `INSERT INTO metric_windows
			(metric_name, service, route, window_start, sample_count, sum_ms, min_ms, max_ms)
			VALUES ($1, $2, $3, $4, 36893488147419103232.00, 110680464442257309696.00, 3, 3)`,
			series.Name(), series.Service(), series.Route(), start); err != nil {
			t.Fatal(err)
		}
		op := operation{6, "large", []domain.Sample{{Series: series, Timestamp: start, Value: 5}}}
		requireOutcome(t, submit(ctx, service, op, now), app.BatchApplied)
		checkWindows(t, ctx, service, series, start, now,
			window{start, "36893488147419103233", "110680464442257309701", 3, 5, "3.000"})
	})

	for _, scenario := range []struct {
		route      string
		firstID    int
		secondID   int
		secondBody string
		secondVal  int64
		wantStatus app.BatchResult
		count, sum string
		max        int64
		avg        string
	}{
		{"/concurrent", 7, 8, "other packet", 40, app.BatchApplied, "2", "60", 40, "30.000"},
		{"/duplicate", 9, 9, "first packet", 20, app.BatchDuplicate, "1", "20", 20, "20.000"},
		{"/conflict", 10, 10, "other packet", 40, app.BatchConflict, "1", "20", 20, "20.000"},
	} {
		t.Run(scenario.route[1:], func(t *testing.T) {
			key := testSeries(t, scenario.route)
			first := operation{scenario.firstID, "first packet", []domain.Sample{{Series: key, Timestamp: start, Value: 20}}}
			second := operation{scenario.secondID, scenario.secondBody, []domain.Sample{{Series: key, Timestamp: start, Value: scenario.secondVal}}}
			applyConcurrently(t, ctx, pool, service, now, first, second, scenario.wantStatus)
			checkMarkers(t, ctx, pool, scenario.firstID, 1)
			checkMarkers(t, ctx, pool, scenario.secondID, 1)
			checkWindows(t, ctx, service, key, start, now,
				window{start, scenario.count, scenario.sum, 20, scenario.max, scenario.avg})
		})
	}
}

type operation struct {
	number  int
	body    string
	samples []domain.Sample
}

func batchID(number int) string {
	return fmt.Sprintf("706c16a4-a6bc-4936-8544-%012d", number)
}

type outcome struct {
	status app.BatchResult
	err    error
}

func submit(ctx context.Context, service *app.Service, op operation, now time.Time) outcome {
	status, err := service.Ingest(ctx, app.IngestRequest{ID: batchID(op.number), Body: []byte(op.body), Samples: op.samples, Now: now})
	return outcome{status, err}
}

func requireOutcome(t *testing.T, got outcome, want app.BatchResult) {
	t.Helper()
	if got.err != nil || got.status != want {
		t.Fatalf("got (%q, %v), want %q with no error", got.status, got.err, want)
	}
}

func testSeries(t *testing.T, route string) domain.SeriesKey {
	t.Helper()
	series, err := domain.NewSeriesKey(domain.RequestDurationMS, map[string]string{"service": "checkout", "route": route})
	if err != nil {
		t.Fatal(err)
	}
	return series
}

type window struct {
	start      time.Time
	count, sum string
	min, max   int64
	avg        string
}

func checkWindows(t *testing.T, ctx context.Context, service *app.Service, series domain.SeriesKey, from, to time.Time, want ...window) {
	t.Helper()
	got, err := service.ListWindows(ctx, series, from, to)
	if err != nil || got == nil || len(got) != len(want) {
		t.Fatalf("got %v, err %v. Expected a non-nil slice of %d windows", got, err, len(want))
	}
	for i, item := range got {
		avg, _ := item.Stats.AverageMillis()
		actual := window{item.Start, item.Stats.Count.String(), item.Stats.Sum.String(), item.Stats.Min, item.Stats.Max, avg}
		if actual != want[i] {
			t.Fatalf("window %d: got %+v, want %+v", i, actual, want[i])
		}
	}
}

func checkMarkers(t *testing.T, ctx context.Context, pool *pgxpool.Pool, number, want int) {
	t.Helper()
	var got int
	err := pool.QueryRow(ctx, "SELECT count(*) FROM processed_batches WHERE batch_id = $1", batchID(number)).Scan(&got)
	if err != nil || got != want {
		t.Fatalf("batch %d: got %d markers, want %d, err %v", number, got, want, err)
	}
}

func applyConcurrently(t *testing.T, ctx context.Context, pool *pgxpool.Pool, service *app.Service, now time.Time, first, second operation, secondStatus app.BatchResult) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	gate, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer gate.Rollback(ctx)

	// Hold the first transaction after it claims its ID and before its window
	// write. Then wait for the second transaction to reach a PostgreSQL lock.
	if _, err := gate.Exec(ctx, "LOCK TABLE metric_windows IN SHARE MODE"); err != nil {
		t.Fatal(err)
	}
	firstDone, secondDone := make(chan outcome, 1), make(chan outcome, 1)
	go func() { firstDone <- submit(ctx, service, first, now) }()
	waitForWriters(t, ctx, pool, 1)
	go func() { secondDone <- submit(ctx, service, second, now) }()
	waitForWriters(t, ctx, pool, 2)
	if err := gate.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	requireOutcome(t, <-firstDone, app.BatchApplied)
	requireOutcome(t, <-secondDone, secondStatus)
}

func waitForWriters(t *testing.T, ctx context.Context, pool *pgxpool.Pool, want int) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var got int
		err := pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND pid <> pg_backend_pid()
			AND wait_event_type = 'Lock' AND query LIKE '%INSERT INTO %'`).Scan(&got)
		if err != nil {
			t.Fatalf("observe blocked writers: %v", err)
		}
		if got == want {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("observed %d waiting writers, want %d: %v", got, want, ctx.Err())
		case <-ticker.C:
		}
	}
}
