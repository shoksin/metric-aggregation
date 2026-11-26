package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/shoksin/metric-aggregation/internal/app"
)

const runColumns = `run_id, revision, scenario, route, environment, rate, duration_seconds, warmup_seconds,
	status, accepted_samples, accepted_sum_ms, created_at, finished_at,
	expected_samples, expected_sum_ms, dropped_iterations`

func scanRun(row interface{ Scan(...any) error }) (app.Run, error) {
	var run app.Run
	var samples, sum, dropped pgtype.Int8
	spec := &run.Spec
	err := row.Scan(&run.ID, &spec.Revision, &spec.Scenario, &spec.Route, &spec.Environment,
		&spec.Rate, &spec.DurationSeconds, &spec.WarmupSeconds,
		&run.Status, &run.AcceptedSamples, &run.AcceptedSumMS, &run.CreatedAt, &run.FinishedAt,
		&samples, &sum, &dropped)
	if errors.Is(err, pgx.ErrNoRows) {
		return app.Run{}, app.ErrRunNotFound
	}
	if err != nil {
		return app.Run{}, fmt.Errorf("read run: %w", err)
	}
	run.CreatedAt = run.CreatedAt.UTC()
	if run.FinishedAt != nil {
		at := run.FinishedAt.UTC()
		run.FinishedAt = &at
		run.Result = &app.RunResult{
			ExpectedSamples: samples.Int64, ExpectedSumMS: sum.Int64, DroppedIterations: dropped.Int64,
		}
	}
	return run, nil
}

func (s *Store) RegisterRun(ctx context.Context, id string, spec app.RunSpec) (app.Run, error) {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO test_runs (run_id, revision, scenario, route, environment, rate, duration_seconds, warmup_seconds)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT (run_id) DO NOTHING`,
		id, spec.Revision, spec.Scenario, spec.Route, spec.Environment, spec.Rate, spec.DurationSeconds, spec.WarmupSeconds)
	if err != nil {
		return app.Run{}, fmt.Errorf("register run: %w", err)
	}
	run, err := s.ReadRun(ctx, id)
	if err == nil && run.Spec != spec {
		return app.Run{}, app.ErrRunConflict
	}
	return run, err
}

func (s *Store) ReadRun(ctx context.Context, id string) (app.Run, error) {
	return scanRun(s.pool.QueryRow(ctx, "SELECT "+runColumns+" FROM test_runs WHERE run_id = $1", id))
}

func (s *Store) ReadRuns(ctx context.Context) ([]app.Run, error) {
	rows, err := s.pool.Query(ctx, "SELECT "+runColumns+" FROM test_runs ORDER BY created_at DESC, run_id DESC LIMIT 50")
	if err != nil {
		return nil, fmt.Errorf("query runs: %w", err)
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (app.Run, error) { return scanRun(row) })
}

func lockRun(ctx context.Context, tx pgx.Tx, id string) (app.Run, error) {
	return scanRun(tx.QueryRow(ctx, "SELECT "+runColumns+" FROM test_runs WHERE run_id = $1 FOR UPDATE", id))
}

func (s *Store) FinishRun(ctx context.Context, id string, result app.RunResult) (app.Run, error) {
	var finished app.Run
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		run, err := lockRun(ctx, tx, id)
		if err != nil {
			return err
		}
		if run.Result != nil {
			if *run.Result != result {
				return app.ErrRunConflict
			}
			finished = run
			return nil
		}
		finished, err = scanRun(tx.QueryRow(ctx, `
			UPDATE test_runs SET status = $2, expected_samples = $3, expected_sum_ms = $4,
			    dropped_iterations = $5, finished_at = clock_timestamp()
			WHERE run_id = $1 RETURNING `+runColumns,
			id, run.CompletionStatus(result), result.ExpectedSamples, result.ExpectedSumMS, result.DroppedIterations))
		return err
	})
	if err != nil {
		return app.Run{}, fmt.Errorf("finish run: %w", err)
	}
	return finished, nil
}

func applyRunWindows(ctx context.Context, tx pgx.Tx, batch app.Batch) error {
	run, err := lockRun(ctx, tx, batch.RunID)
	if err != nil {
		return err
	}
	if run.Status != app.RunRunning {
		return app.ErrRunConflict
	}
	service := app.RunServiceLabel(run.ID)
	starts := make([]time.Time, 0, len(batch.Windows))
	counts := make([]int32, 0, len(batch.Windows))
	sums := make([]int64, 0, len(batch.Windows))
	mins := make([]int32, 0, len(batch.Windows))
	maxes := make([]int32, 0, len(batch.Windows))
	statusCounts := make([]int32, 0, len(batch.Windows))
	failureCounts := make([]int32, 0, len(batch.Windows))
	var buckets bucketInsert
	var count, sum int64
	for key, stats := range batch.Windows {
		if key.Series.Service() != service || key.Series.Route() != run.Spec.Route {
			return app.ErrInvalidRequest
		}
		starts = append(starts, key.Start)
		counts = append(counts, int32(stats.Count.Int64()))
		sums = append(sums, stats.Sum.Int64())
		mins = append(mins, int32(stats.Min))
		maxes = append(maxes, int32(stats.Max))
		metrics := batch.RunMetrics[key]
		statusCounts = append(statusCounts, int32(metrics.StatusSamples))
		failureCounts = append(failureCounts, int32(metrics.FailedSamples))
		for upper, count := range metrics.Latency.Buckets {
			buckets.starts = append(buckets.starts, key.Start)
			buckets.bounds = append(buckets.bounds, int32(upper))
			buckets.counts = append(buckets.counts, int32(count))
		}
		count += stats.Count.Int64()
		sum += stats.Sum.Int64()
	}
	if run.AcceptedSamples+count > app.MaxRunSamples {
		return app.ErrRunConflict
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO run_windows (run_id, route, window_start, sample_count, sum_ms, min_ms, max_ms, status_samples, failed_samples)
		SELECT $1, $2, start, samples, sum_ms, min_ms, max_ms, statuses, failures
		FROM unnest($3::timestamptz[], $4::integer[], $5::bigint[], $6::integer[], $7::integer[],
		            $8::integer[], $9::integer[])
		    AS input(start, samples, sum_ms, min_ms, max_ms, statuses, failures)
		ORDER BY start
		ON CONFLICT (run_id, route, window_start) DO UPDATE SET
		    sample_count = run_windows.sample_count + EXCLUDED.sample_count,
		    sum_ms = run_windows.sum_ms + EXCLUDED.sum_ms,
		    min_ms = LEAST(run_windows.min_ms, EXCLUDED.min_ms),
		    max_ms = GREATEST(run_windows.max_ms, EXCLUDED.max_ms),
		    status_samples = run_windows.status_samples + EXCLUDED.status_samples,
		    failed_samples = run_windows.failed_samples + EXCLUDED.failed_samples`,
		batch.RunID, run.Spec.Route, starts, counts, sums, mins, maxes, statusCounts, failureCounts)
	if err != nil {
		return fmt.Errorf("upsert run windows: %w", err)
	}
	if err := buckets.upsert(ctx, tx, batch.RunID, run.Spec.Route); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
		UPDATE test_runs SET accepted_samples = accepted_samples + $2, accepted_sum_ms = accepted_sum_ms + $3
		WHERE run_id = $1`, batch.RunID, count, sum)
	if err != nil {
		return fmt.Errorf("update run totals: %w", err)
	}
	return nil
}

func (s *Store) ReadRunWindows(ctx context.Context, id string, from, to time.Time) ([]app.Window, error) {
	run, err := s.ReadRun(ctx, id)
	if err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `
		SELECT window_start, sample_count::text, sum_ms::text, min_ms, max_ms
		FROM run_windows
		WHERE run_id = $1 AND route = $2 AND window_start >= $3 AND window_start < $4
		ORDER BY window_start`, id, run.Spec.Route, from, to)
	return readWindows(rows, err)
}
