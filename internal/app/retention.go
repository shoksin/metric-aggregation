package app

import (
	"context"
	"time"
)

const (
	batchRetention  = 48 * time.Hour
	windowRetention = 7 * 24 * time.Hour
	retentionLimit  = 1000
	retentionPasses = 16
)

type RetentionStore interface {
	// PurgeExpired removes at most limit rows per table and returns their counts.
	PurgeExpired(ctx context.Context, batchCutoff, windowCutoff time.Time, limit int) (batches, windows int, err error)
}

type Retention struct {
	store RetentionStore
}

func NewRetention(store RetentionStore) *Retention {
	return &Retention{store: store}
}

// Sweep removes expired rows in bounded transactions. A window's retention
// period starts at the end of the minute, one minute after its stored key.
func (r *Retention) Sweep(ctx context.Context, now time.Time) error {
	batchCutoff := now.Add(-batchRetention)
	windowCutoff := now.Add(-windowRetention - time.Minute)
	for range retentionPasses {
		batches, windows, err := r.store.PurgeExpired(ctx, batchCutoff, windowCutoff, retentionLimit)
		if err != nil {
			return err
		}
		if batches < retentionLimit && windows < retentionLimit {
			break
		}
	}
	return nil
}
