package postgres

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shoksin/metric-aggregation/internal/app"
	"github.com/shoksin/metric-aggregation/internal/domain"
)

type Store struct {
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

func (s *Store) ApplyBatch(ctx context.Context, batch app.Batch) (app.BatchResult, error) {
	result := app.BatchApplied
	// After a conflict with a concurrent INSERT, the next statement needs a
	// fresh snapshot to read the winning transaction's committed hash.
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		var err error
		result, err = claimBatch(ctx, tx, batch)
		if err != nil || result != app.BatchApplied {
			return err
		}
		if !batch.EventTimeValid {
			return app.ErrEventTimeOutOfRange
		}
		if batch.RunID == "" {
			if err := upsertWindows(ctx, tx, batch.Windows); err != nil {
				return fmt.Errorf("upsert metric windows: %w", err)
			}
		} else if err := applyRunWindows(ctx, tx, batch); err != nil {
			return err
		}

		// Start the retention period as close to commit as possible, after
		// waiting for any competing writes to these windows.
		_, err = tx.Exec(ctx, "UPDATE processed_batches SET processed_at = clock_timestamp() WHERE batch_id = $1", batch.ID)
		if err != nil {
			return fmt.Errorf("record batch processing time: %w", err)
		}
		return nil
	})
	if err != nil {
		return "", fmt.Errorf("apply batch: %w", err)
	}
	return result, nil
}

func claimBatch(ctx context.Context, tx pgx.Tx, batch app.Batch) (app.BatchResult, error) {
	for {
		tag, err := tx.Exec(ctx, `
			INSERT INTO processed_batches (batch_id, body_hash)
			VALUES ($1, $2)
			ON CONFLICT (batch_id) DO NOTHING`, batch.ID, batch.BodyHash[:])
		if err != nil {
			return "", fmt.Errorf("claim batch ID: %w", err)
		}
		if tag.RowsAffected() != 0 {
			return app.BatchApplied, nil
		}

		var storedHash []byte
		err = tx.QueryRow(ctx, `
			SELECT body_hash FROM processed_batches WHERE batch_id = $1 FOR KEY SHARE`, batch.ID).Scan(&storedHash)
		if errors.Is(err, pgx.ErrNoRows) {
			// Retention removed the old identity after INSERT saw a conflict.
			// Try to claim it again so a new claim gets full age validation.
			continue
		}
		if err != nil {
			return "", fmt.Errorf("read stored batch hash: %w", err)
		}
		if bytes.Equal(storedHash, batch.BodyHash[:]) {
			return app.BatchDuplicate, nil
		}
		return app.BatchConflict, nil
	}
}

const upsertWindowsSQL = `
	INSERT INTO metric_windows (metric_name, service, route, window_start, sample_count, sum_ms, min_ms, max_ms)
	SELECT metric_name, service, route, window_start, sample_count, sum_ms, min_ms, max_ms
	FROM unnest($1::text[], $2::text[], $3::text[], $4::timestamptz[],
	            $5::numeric[], $6::numeric[], $7::integer[], $8::integer[])
	     AS input(metric_name, service, route, window_start, sample_count, sum_ms, min_ms, max_ms)
	ORDER BY metric_name COLLATE "C", service COLLATE "C", route COLLATE "C", window_start
	ON CONFLICT (metric_name, service, route, window_start) DO UPDATE SET
	    sample_count = metric_windows.sample_count + EXCLUDED.sample_count,
	    sum_ms = metric_windows.sum_ms + EXCLUDED.sum_ms,
	    min_ms = LEAST(metric_windows.min_ms, EXCLUDED.min_ms),
	    max_ms = GREATEST(metric_windows.max_ms, EXCLUDED.max_ms)`

// A common lock order prevents cycles when multiple batches share windows.
func upsertWindows(ctx context.Context, tx pgx.Tx, windows map[domain.WindowKey]*domain.WindowStats) error {
	names := make([]string, 0, len(windows))
	services := make([]string, 0, len(windows))
	routes := make([]string, 0, len(windows))
	starts := make([]time.Time, 0, len(windows))
	counts := make([]pgtype.Numeric, 0, len(windows))
	sums := make([]pgtype.Numeric, 0, len(windows))
	mins := make([]int32, 0, len(windows))
	maxes := make([]int32, 0, len(windows))
	for key, stats := range windows {
		names = append(names, key.Series.Name())
		services = append(services, key.Series.Service())
		routes = append(routes, key.Series.Route())
		starts = append(starts, key.Start)
		counts = append(counts, pgtype.Numeric{Int: &stats.Count, Valid: true})
		sums = append(sums, pgtype.Numeric{Int: &stats.Sum, Valid: true})
		mins = append(mins, int32(stats.Min))
		maxes = append(maxes, int32(stats.Max))
	}
	_, err := tx.Exec(ctx, upsertWindowsSQL, names, services, routes, starts, counts, sums, mins, maxes)
	return err
}

func (s *Store) ReadWindows(ctx context.Context, series domain.SeriesKey, from, to time.Time) ([]app.Window, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT window_start, trim_scale(sample_count)::text, trim_scale(sum_ms)::text, min_ms, max_ms
		FROM metric_windows
		WHERE metric_name = $1 AND service = $2 AND route = $3 AND window_start >= $4 AND window_start < $5
		ORDER BY window_start`, series.Name(), series.Service(), series.Route(), from, to)
	return readWindows(rows, err)
}

func readWindows(rows pgx.Rows, err error) ([]app.Window, error) {
	if err != nil {
		return nil, fmt.Errorf("query metric windows: %w", err)
	}
	defer rows.Close()

	windows := make([]app.Window, 0)
	for rows.Next() {
		var start time.Time
		var count, sum string
		stats := new(domain.WindowStats)
		if err := rows.Scan(&start, &count, &sum, &stats.Min, &stats.Max); err != nil {
			return nil, fmt.Errorf("scan metric window: %w", err)
		}
		if _, ok := stats.Count.SetString(count, 10); !ok {
			return nil, fmt.Errorf("decode window count: expected a decimal integer")
		}
		if _, ok := stats.Sum.SetString(sum, 10); !ok {
			return nil, fmt.Errorf("decode window sum: expected a decimal integer")
		}
		windows = append(windows, app.Window{Start: start.UTC(), Stats: stats})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read metric windows: %w", err)
	}
	return windows, nil
}
