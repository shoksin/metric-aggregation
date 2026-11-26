//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/shoksin/metric-aggregation/internal/adapters/postgres"
	"github.com/shoksin/metric-aggregation/internal/app"
	"github.com/shoksin/metric-aggregation/internal/domain"
	"github.com/shoksin/metric-aggregation/internal/testpostgres"
	"github.com/shoksin/metric-aggregation/migrations"
)

func TestRetention(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	pool := testpostgres.Open(t, ctx)
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	if _, err := migrations.Up(ctx, db); err != nil {
		t.Fatal(err)
	}
	store := postgres.NewStore(pool)
	retention := app.NewRetention(store)
	service := app.NewService(store, store)

	now := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
	batchCutoff := now.Add(-48 * time.Hour)
	windowCutoff := now.Add(-7*24*time.Hour - time.Minute)

	t.Run("expiry thresholds and replay", func(t *testing.T) {
		body := sha256.Sum256([]byte("original packet"))
		if _, err := pool.Exec(ctx, `INSERT INTO processed_batches (batch_id, body_hash, processed_at)
			VALUES ($1,$4,$5), ($2,$4,$5 + interval '1 microsecond'), ($3,$4,$5 - interval '1 microsecond')`,
			batchID(1), batchID(2), batchID(3), body[:], batchCutoff); err != nil {
			t.Fatal(err)
		}
		series := testSeries(t, "/retention")
		for _, at := range []time.Time{windowCutoff.Add(-time.Minute), windowCutoff, windowCutoff.Add(time.Minute)} {
			insertWindow(t, ctx, pool, series.Route(), at)
		}
		retry := operation{1, "original packet", []domain.Sample{{Series: series, Timestamp: batchCutoff, Value: 3}}}
		before := now.Add(-time.Nanosecond)
		if err := retention.Sweep(ctx, before); err != nil {
			t.Fatal(err)
		}
		requireOutcome(t, submit(ctx, service, retry, before), app.BatchDuplicate)
		checkMarkers(t, ctx, pool, 3, 0)
		checkWindows(t, ctx, service, series, windowCutoff.Add(-time.Minute), windowCutoff.Add(2*time.Minute),
			window{windowCutoff, "1", "3", 3, 3, "3.000"}, window{windowCutoff.Add(time.Minute), "1", "3", 3, 3, "3.000"})

		if err := retention.Sweep(ctx, now); err != nil {
			t.Fatal(err)
		}
		checkMarkers(t, ctx, pool, 1, 0)
		checkMarkers(t, ctx, pool, 2, 1)
		replayed := submit(ctx, service, retry, now)
		if replayed.status != "" || !errors.Is(replayed.err, app.ErrEventTimeOutOfRange) {
			t.Fatalf("expired replay: %+v", replayed)
		}
		checkMarkers(t, ctx, pool, 1, 0)
		checkWindows(t, ctx, service, series, windowCutoff, windowCutoff.Add(2*time.Minute),
			window{windowCutoff.Add(time.Minute), "1", "3", 3, 3, "3.000"})
		checkWindows(t, ctx, service, series, batchCutoff, batchCutoff.Add(time.Minute))
	})

	t.Run("skip rows locked by a concurrent writer", func(t *testing.T) {
		body := sha256.Sum256([]byte("locked"))
		if _, err := pool.Exec(ctx, `INSERT INTO processed_batches (batch_id, body_hash, processed_at)
			VALUES ($1,$3,$4), ($2,$3,$4)`, batchID(4), batchID(5), body[:], batchCutoff); err != nil {
			t.Fatal(err)
		}
		for _, route := range []string{"/locked", "/free"} {
			insertWindow(t, ctx, pool, route, windowCutoff)
		}
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		if _, err := tx.Exec(ctx, "UPDATE processed_batches SET body_hash = body_hash WHERE batch_id = $1", batchID(4)); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, "UPDATE metric_windows SET sum_ms = sum_ms WHERE route = '/locked'"); err != nil {
			t.Fatal(err)
		}
		bounded, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if err := retention.Sweep(bounded, now); err != nil {
			t.Fatal(err)
		}
		checkMarkers(t, ctx, pool, 4, 1)
		checkMarkers(t, ctx, pool, 5, 0)
		locked := testSeries(t, "/locked")
		checkWindows(t, ctx, service, locked, windowCutoff, windowCutoff.Add(time.Minute),
			window{windowCutoff, "1", "3", 3, 3, "3.000"})
		checkWindows(t, ctx, service, testSeries(t, "/free"), windowCutoff, windowCutoff.Add(time.Minute))

		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if err := retention.Sweep(ctx, now); err != nil {
			t.Fatal(err)
		}
		checkMarkers(t, ctx, pool, 4, 0)
		checkWindows(t, ctx, service, locked, windowCutoff, windowCutoff.Add(time.Minute))
	})

	t.Run("bounded chunks and catch-up", func(t *testing.T) {
		if _, err := pool.Exec(ctx, `INSERT INTO processed_batches (batch_id, body_hash, processed_at)
			SELECT gen_random_uuid(), $1, $2 FROM generate_series(1, 2001)`, make([]byte, 32), batchCutoff); err != nil {
			t.Fatal(err)
		}
		removed, _, err := store.PurgeExpired(ctx, batchCutoff, windowCutoff, 5)
		if err != nil || removed != 5 {
			t.Fatalf("deleted %d rows, expected five: %v", removed, err)
		}
		if err := retention.Sweep(ctx, now); err != nil {
			t.Fatal(err)
		}
		var left int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM processed_batches WHERE processed_at <= $1", batchCutoff).Scan(&left); err != nil || left != 0 {
			t.Fatalf("expired ids after sweep: %d, %v", left, err)
		}
	})
}

func insertWindow(t *testing.T, ctx context.Context, pool *pgxpool.Pool, route string, at time.Time) {
	t.Helper()
	if _, err := pool.Exec(ctx, `INSERT INTO metric_windows
		(metric_name, service, route, window_start, sample_count, sum_ms, min_ms, max_ms)
		VALUES ('request_duration_ms', 'checkout', $1, $2, 1, 3, 3, 3)`, route, at); err != nil {
		t.Fatal(err)
	}
}
