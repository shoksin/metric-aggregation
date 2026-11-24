//go:build integration

package migrations_test

import (
	"context"
	"errors"
	"net/url"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/shoksin/metric-aggregation/internal/adapters/postgres"
	"github.com/shoksin/metric-aggregation/migrations"
)

func TestPostgresSchema(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	options := []testcontainers.ContainerCustomizer{tcpostgres.BasicWaitStrategies()}
	params := []string{"sslmode=disable", "pool_max_conns=2", "connect_timeout=5"}
	if os.Getenv("METRICSD_TEST_UNIX_SOCKET") == "1" {
		// A local Linux daemon can share the socket when TCP forwarding is unavailable.
		dir := t.TempDir()
		options = []testcontainers.ContainerCustomizer{
			testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").WithOccurrence(2)),
			testcontainers.WithMounts(testcontainers.BindMount(dir, "/var/run/postgresql")),
		}
		params = append(params, "host="+url.QueryEscape(dir), "port=5432")
	}
	ctr, err := tcpostgres.Run(ctx, "postgres:17.12-alpine", options...)
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatal(err)
	}
	dsn, err := ctr.ConnectionString(ctx, params...)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := postgres.OpenPool(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	n, err := migrations.Up(ctx, db)
	if err != nil || n < 1 {
		t.Fatalf("migrate empty database: applied %d, err %v", n, err)
	}

	id := "706c16a4-a6bc-4936-8544-d360b1df5a6a"
	const insertBatch = "INSERT INTO processed_batches (batch_id, body_hash) VALUES ($1, $2)"
	if _, err := pool.Exec(ctx, insertBatch, id, make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
	n, err = migrations.Up(ctx, db)
	if err != nil || n != 0 {
		t.Fatalf("repeat migration: applied %d, err %v", n, err)
	}
	_, err = pool.Exec(ctx, insertBatch, id, make([]byte, 32))
	requireSQLState(t, err, "23505")
	_, err = pool.Exec(ctx, insertBatch, "206c16a4-a6bc-4936-8544-d360b1df5a6a", []byte{1})
	requireSQLState(t, err, "23514")

	const insertWindow = `INSERT INTO metric_windows
		(metric_name, service, route, window_start, sample_count, sum_ms, min_ms, max_ms)
		VALUES ('request_duration_ms', 'checkout', $1, $2, 1, 20, 20, 20)`
	first := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	second := first.Add(time.Minute)
	end := second.Add(time.Minute)
	for _, at := range []time.Time{second, end, first, first.Add(-time.Minute)} {
		if _, err := pool.Exec(ctx, insertWindow, "/orders", at); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, insertWindow, "/orders/{id}", first); err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, insertWindow, "/orders", first)
	requireSQLState(t, err, "23505")
	_, err = pool.Exec(ctx, insertWindow, "/orders", first.Add(time.Second))
	requireSQLState(t, err, "23514")

	const readWindows = `SELECT window_start FROM metric_windows
		WHERE metric_name = 'request_duration_ms' AND service = 'checkout' AND route = '/orders'
		AND window_start >= $1 AND window_start < $2 ORDER BY window_start`
	rows, err := pool.Query(ctx, readWindows, first, end)
	if err != nil {
		t.Fatal(err)
	}
	starts, err := pgx.CollectRows(rows, pgx.RowTo[time.Time])
	if err != nil || !slices.EqualFunc(starts, []time.Time{first, second}, time.Time.Equal) {
		t.Fatalf("read ordered windows: got %v, err %v", starts, err)
	}

	// Both totals exceed uint64. The casts return the exact stored decimal text.
	const count = "36893488147419103232"
	const sum = "110680464442257309696"
	var gotCount, gotSum string
	err = pool.QueryRow(ctx, `INSERT INTO metric_windows
		(metric_name, service, route, window_start, sample_count, sum_ms, min_ms, max_ms)
		VALUES ('request_duration_ms', 'big', '/', $1, $2::text::numeric, $3::text::numeric, 3, 3)
		RETURNING sample_count::text, sum_ms::text`, first, count, sum).Scan(&gotCount, &gotSum)
	if err != nil || gotCount != count || gotSum != sum {
		t.Fatalf("large totals: got (%q, %q), err %v", gotCount, gotSum, err)
	}
}

func requireSQLState(t *testing.T, err error, code string) {
	t.Helper()
	var dbErr *pgconn.PgError
	if !errors.As(err, &dbErr) || dbErr.Code != code {
		t.Fatalf("want SQLSTATE %s, got %v", code, err)
	}
}
