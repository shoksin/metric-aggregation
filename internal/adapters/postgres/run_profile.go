package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/shoksin/metric-aggregation/internal/app"
	"github.com/shoksin/metric-aggregation/internal/domain"
)

type bucketInsert struct {
	starts []time.Time
	bounds []int32
	counts []int32
}

func (b bucketInsert) upsert(ctx context.Context, tx pgx.Tx, runID, route string) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO run_latency_buckets (run_id, route, window_start, upper_ms, sample_count)
		SELECT $1, $2, start, upper_ms, samples
		FROM unnest($3::timestamptz[], $4::integer[], $5::integer[]) AS input(start, upper_ms, samples)
		ORDER BY start, upper_ms
		ON CONFLICT (run_id, route, window_start, upper_ms) DO UPDATE SET
		    sample_count = run_latency_buckets.sample_count + EXCLUDED.sample_count`,
		runID, route, b.starts, b.bounds, b.counts)
	if err != nil {
		return fmt.Errorf("upsert latency histogram: %w", err)
	}
	return nil
}

// A single snapshot keeps the totals and histogram consistent during ingestion.
func (s *Store) ReadRunProfile(ctx context.Context, id string) ([]app.ProfiledWindow, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT w.window_start, COALESCE(w.sample_count, 0), COALESCE(w.sum_ms, 0),
		    COALESCE(w.min_ms, 0), COALESCE(w.max_ms, 0), COALESCE(w.status_samples, 0),
		    COALESCE(w.failed_samples, 0), buckets.bounds, buckets.counts
		FROM test_runs AS r
		LEFT JOIN run_windows AS w ON w.run_id = r.run_id AND w.route = r.route
		LEFT JOIN LATERAL (
		    SELECT array_agg(upper_ms ORDER BY upper_ms) AS bounds,
		           array_agg(sample_count ORDER BY upper_ms) AS counts
		    FROM run_latency_buckets
		    WHERE run_id = w.run_id AND route = w.route AND window_start = w.window_start
		) AS buckets ON true
		WHERE r.run_id = $1
		ORDER BY w.window_start`, id)
	if err != nil {
		return nil, fmt.Errorf("query run profile: %w", err)
	}
	defer rows.Close()

	var profile []app.ProfiledWindow
	found := false
	for rows.Next() {
		found = true
		var start *time.Time
		var count, sum int64
		var bounds, counts []int32
		stats := new(domain.WindowStats)
		var metrics domain.WindowMetrics
		if err := rows.Scan(&start, &count, &sum, &stats.Min, &stats.Max,
			&metrics.StatusSamples, &metrics.FailedSamples, &bounds, &counts); err != nil {
			return nil, fmt.Errorf("scan run profile: %w", err)
		}
		if start == nil {
			continue
		}
		for i, bound := range bounds {
			if !metrics.Latency.RestoreBucket(int64(bound), int64(counts[i])) {
				return nil, fmt.Errorf("read latency histogram: invalid bucket %d ms", bound)
			}
		}
		stats.Count.SetInt64(count)
		stats.Sum.SetInt64(sum)
		profile = append(profile, app.ProfiledWindow{
			Window: app.Window{Start: start.UTC(), Stats: stats}, Metrics: metrics,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read run profile: %w", err)
	}
	if !found {
		return nil, app.ErrRunNotFound
	}
	return profile, nil
}
