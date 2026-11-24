// Package postgres provides PostgreSQL connections and persistence for metricsd.
package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// OpenPool validates the connection settings and waits for a successful ping.
// Pool sizes and timeouts use pgx's connection-string parameters.
func OpenPool(ctx context.Context, databaseURL string) (*pgxpool.Pool, error) {
	if databaseURL == "" {
		return nil, errors.New("DATABASE_URL is required")
	}
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse database connection settings: %w", err)
	}
	if cfg.MinConns < 0 || cfg.MinConns > cfg.MaxConns ||
		cfg.MinIdleConns < 0 || cfg.MinIdleConns > cfg.MaxConns {
		return nil, errors.New("pool_min_conns and pool_min_idle_conns must be between zero and pool_max_conns")
	}
	if cfg.HealthCheckPeriod <= 0 {
		return nil, errors.New("pool_health_check_period must be positive")
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("open postgres pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return pool, nil
}
