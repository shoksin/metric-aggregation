//go:build integration

// Package testpostgres starts isolated PostgreSQL instances for integration tests.
package testpostgres

import (
	"context"
	"net/url"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/shoksin/metric-aggregation/internal/adapters/postgres"
)

// Open starts a database without applying migrations and registers cleanup.
func Open(t *testing.T, ctx context.Context) *pgxpool.Pool {
	t.Helper()
	pool, _ := OpenContainer(t, ctx)
	return pool
}

// OpenContainer also gives the test control over database availability.
func OpenContainer(t *testing.T, ctx context.Context) (*pgxpool.Pool, *tcpostgres.PostgresContainer) {
	t.Helper()
	options := []testcontainers.ContainerCustomizer{tcpostgres.BasicWaitStrategies()}
	params := []string{"sslmode=disable", "pool_max_conns=4", "connect_timeout=5"}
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
	t.Cleanup(pool.Close)
	return pool, ctr
}
