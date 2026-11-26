// Package app implements metrics ingestion and queries over stored windows.
package app

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/shoksin/metric-aggregation/internal/domain"
)

var (
	ErrInvalidRequest      = errors.New("invalid request")
	ErrEventTimeOutOfRange = errors.New("event time is outside the ingestion interval")
	batchIDPattern         = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
)

type BatchResult string

const (
	BatchApplied   BatchResult = "applied"
	BatchDuplicate BatchResult = "duplicate"
	BatchConflict  BatchResult = "conflict"
)

// Batch contains the identity and the preaggregated contribution of a request.
type Batch struct {
	ID             string
	BodyHash       [sha256.Size]byte
	Windows        map[domain.WindowKey]*domain.WindowStats
	EventTimeValid bool
}

type BatchStore interface {
	// ApplyBatch checks existing identities before using EventTimeValid. For a
	// new ID, it either commits all windows and the identity or changes nothing.
	ApplyBatch(ctx context.Context, batch Batch) (BatchResult, error)
}

type Window struct {
	Start time.Time
	Stats *domain.WindowStats
}

type WindowReader interface {
	// ReadWindows returns existing windows in ascending start order.
	ReadWindows(ctx context.Context, series domain.SeriesKey, from, to time.Time) ([]Window, error)
}

type Service struct {
	batches BatchStore
	windows WindowReader
}

func NewService(batches BatchStore, windows WindowReader) *Service {
	return &Service{batches: batches, windows: windows}
}

// Ingest takes decoded samples and the same request's original bytes. The
// supplied time is the single reference point for every sample in the batch.
func (s *Service) Ingest(ctx context.Context, id string, body []byte, samples []domain.Sample, now time.Time) (BatchResult, error) {
	if !batchIDPattern.MatchString(id) {
		return "", fmt.Errorf("%w: batch ID must be a lowercase UUIDv4", ErrInvalidRequest)
	}
	windows, err := domain.AggregateBatch(samples)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrInvalidRequest, err)
	}

	oldest, newest := now.Add(-24*time.Hour), now.Add(time.Minute)
	eventTimeValid := true
	for _, sample := range samples {
		if sample.Timestamp.Before(oldest) || sample.Timestamp.After(newest) {
			eventTimeValid = false
			break
		}
	}
	return s.batches.ApplyBatch(ctx, Batch{
		ID: id, BodyHash: sha256.Sum256(body), Windows: windows, EventTimeValid: eventTimeValid,
	})
}

func (s *Service) ListWindows(ctx context.Context, series domain.SeriesKey, from, to time.Time) ([]Window, error) {
	if series == (domain.SeriesKey{}) {
		return nil, fmt.Errorf("%w: missing series key", ErrInvalidRequest)
	}
	from, to = from.UTC(), to.UTC()
	if !from.Equal(from.Truncate(time.Minute)) || !to.Equal(to.Truncate(time.Minute)) ||
		!from.Before(to) || to.Sub(from) > 24*time.Hour {
		return nil, fmt.Errorf("%w: expected a minute-aligned interval of up to 24 hours", ErrInvalidRequest)
	}
	return s.windows.ReadWindows(ctx, series, from, to)
}
