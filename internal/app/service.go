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
	uuidV4Pattern          = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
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
	RunID          string
	BodyHash       [sha256.Size]byte
	Windows        map[domain.WindowKey]*domain.WindowStats
	RunMetrics     map[domain.WindowKey]*domain.WindowMetrics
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
func (s *Service) Ingest(ctx context.Context, request IngestRequest) (BatchResult, error) {
	if !uuidV4Pattern.MatchString(request.ID) {
		return "", fmt.Errorf("%w: batch ID must be a lowercase UUIDv4", ErrInvalidRequest)
	}
	if request.RunID != "" && !uuidV4Pattern.MatchString(request.RunID) {
		return "", fmt.Errorf("%w: run ID must be a lowercase UUIDv4", ErrInvalidRequest)
	}
	windows, err := domain.AggregateBatch(request.Samples)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrInvalidRequest, err)
	}

	oldest, newest := request.Now.Add(-24*time.Hour), request.Now.Add(time.Minute)
	eventTimeValid := true
	for _, sample := range request.Samples {
		if sample.Timestamp.Before(oldest) || sample.Timestamp.After(newest) {
			eventTimeValid = false
			break
		}
	}
	batch := Batch{
		ID: request.ID, RunID: request.RunID, BodyHash: hashBatch(request.RunID, request.Body),
		Windows: windows, EventTimeValid: eventTimeValid,
	}
	if request.RunID != "" && eventTimeValid {
		batch.RunMetrics = domain.ProfileBatch(request.Samples)
	}
	return s.batches.ApplyBatch(ctx, batch)
}

func hashBatch(runID string, body []byte) [sha256.Size]byte {
	if runID == "" {
		return sha256.Sum256(body)
	}
	// The path is part of a run batch's identity. The legacy hash still
	// covers only the original body, so previously committed IDs can replay.
	hash := sha256.New()
	hash.Write([]byte(runID))
	hash.Write(body)
	var digest [sha256.Size]byte
	hash.Sum(digest[:0])
	return digest
}

func (s *Service) ListWindows(ctx context.Context, series domain.SeriesKey, from, to time.Time) ([]Window, error) {
	if series == (domain.SeriesKey{}) {
		return nil, fmt.Errorf("%w: missing series key", ErrInvalidRequest)
	}
	from, to = from.UTC(), to.UTC()
	if !validWindowInterval(from, to) {
		return nil, fmt.Errorf("%w: expected a minute-aligned interval of up to 24 hours", ErrInvalidRequest)
	}
	return s.windows.ReadWindows(ctx, series, from, to)
}

func validWindowInterval(from, to time.Time) bool {
	return from.Equal(from.Truncate(time.Minute)) && to.Equal(to.Truncate(time.Minute)) &&
		from.Before(to) && to.Sub(from) <= 24*time.Hour
}
