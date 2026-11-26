package postgres

import (
	"context"
	"errors"
	"fmt"
)

// CheckReady checks connectivity and that the expected schema is available.
func (s *Store) CheckReady(ctx context.Context) error {
	var ready bool
	err := s.pool.QueryRow(ctx, `
		SELECT to_regclass('processed_batches') IS NOT NULL
		   AND to_regclass('metric_windows') IS NOT NULL
		   AND to_regclass('test_runs') IS NOT NULL
		   AND to_regclass('run_windows') IS NOT NULL
		   AND to_regclass('run_latency_buckets') IS NOT NULL
		   AND current_setting('transaction_read_only') = 'off'`).Scan(&ready)
	if err != nil {
		return fmt.Errorf("check postgres readiness: %w", err)
	}
	if !ready {
		return errors.New("postgres schema must be available on a writable database")
	}
	return nil
}
