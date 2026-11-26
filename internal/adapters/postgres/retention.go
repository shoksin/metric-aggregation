package postgres

import (
	"context"
	"fmt"
	"time"
)

const purgeExpiredSQL = `
	WITH expired_batches AS (
	    SELECT ctid FROM processed_batches
	    WHERE processed_at <= $1 ORDER BY processed_at
	    LIMIT $3 FOR UPDATE SKIP LOCKED
	), deleted_batches AS (
	    DELETE FROM processed_batches AS batch USING expired_batches AS expired
	    WHERE batch.ctid = expired.ctid RETURNING 1
	), expired_windows AS (
	    SELECT ctid FROM metric_windows
	    WHERE window_start <= $2 ORDER BY window_start
	    LIMIT $3 FOR UPDATE SKIP LOCKED
	), deleted_windows AS (
	    DELETE FROM metric_windows AS stored USING expired_windows AS expired
	    WHERE stored.ctid = expired.ctid RETURNING 1
	)
	SELECT (SELECT count(*) FROM deleted_batches),
	       (SELECT count(*) FROM deleted_windows)`

func (s *Store) PurgeExpired(ctx context.Context, batchCutoff, windowCutoff time.Time, limit int) (int, int, error) {
	// PostgreSQL stores these timestamps at microsecond resolution. Floor the
	// cutoffs so transport rounding cannot remove a row before its deadline.
	batchCutoff = batchCutoff.Truncate(time.Microsecond)
	windowCutoff = windowCutoff.Truncate(time.Microsecond)
	var batches, windows int
	err := s.pool.QueryRow(ctx, purgeExpiredSQL, batchCutoff, windowCutoff, limit).Scan(&batches, &windows)
	if err != nil {
		return 0, 0, fmt.Errorf("purge expired metric data: %w", err)
	}
	return batches, windows, nil
}

func (s *Store) PurgeRuns(ctx context.Context, cutoff time.Time, limit int) (int, error) {
	tag, err := s.pool.Exec(ctx, `
		WITH expired AS (
		    SELECT run_id FROM test_runs WHERE COALESCE(finished_at, created_at) <= $1
		    ORDER BY COALESCE(finished_at, created_at) LIMIT $2 FOR UPDATE SKIP LOCKED
		)
		DELETE FROM test_runs AS run USING expired WHERE run.run_id = expired.run_id`,
		cutoff.Truncate(time.Microsecond), limit)
	if err != nil {
		return 0, fmt.Errorf("purge expired runs: %w", err)
	}
	return int(tag.RowsAffected()), nil
}
