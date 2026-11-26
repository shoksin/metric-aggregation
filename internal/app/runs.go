package app

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"

	"github.com/shoksin/metric-aggregation/internal/domain"
)

const MaxRunSamples = 60_001 // k6 can start an iteration on the final boundary.

var (
	ErrRunNotFound = errors.New("run not found")
	ErrRunConflict = errors.New("run conflicts with stored state")
)

type RunStatus string

const (
	RunRunning    RunStatus = "running"
	RunComplete   RunStatus = "complete"
	RunIncomplete RunStatus = "incomplete"
)

type RunSpec struct {
	Revision        string `json:"revision"`
	Scenario        string `json:"scenario"`
	Route           string `json:"route"`
	Environment     string `json:"environment"`
	Rate            int64  `json:"rate"`
	DurationSeconds int64  `json:"duration_seconds"`
	WarmupSeconds   int64  `json:"warmup_seconds"`
}

// RunResult is the generator's manifest. It records what should have arrived.
type RunResult struct {
	ExpectedSamples   int64 `json:"expected_samples"`
	ExpectedSumMS     int64 `json:"expected_sum_ms"`
	DroppedIterations int64 `json:"dropped_iterations"`
}

type Run struct {
	ID              string     `json:"run_id"`
	Spec            RunSpec    `json:"spec"`
	Status          RunStatus  `json:"status"`
	AcceptedSamples int64      `json:"accepted_samples"`
	AcceptedSumMS   int64      `json:"accepted_sum_ms"`
	CreatedAt       time.Time  `json:"created_at"`
	FinishedAt      *time.Time `json:"finished_at,omitempty"`
	Result          *RunResult `json:"result,omitempty"`
}

func (r Run) CompletionStatus(result RunResult) RunStatus {
	if result.DroppedIterations == 0 && result.ExpectedSamples > 0 &&
		r.AcceptedSamples == result.ExpectedSamples && r.AcceptedSumMS == result.ExpectedSumMS {
		return RunComplete
	}
	return RunIncomplete
}

type RunStore interface {
	RegisterRun(context.Context, string, RunSpec) (Run, error)
	ReadRun(context.Context, string) (Run, error)
	ReadRuns(context.Context) ([]Run, error)
	FinishRun(context.Context, string, RunResult) (Run, error)
	ReadRunWindows(context.Context, string, time.Time, time.Time) ([]Window, error)
	ReadRunProfile(context.Context, string) ([]ProfiledWindow, error)
}

type RunRegistry struct {
	store RunStore
}

func NewRunRegistry(store RunStore) *RunRegistry {
	return &RunRegistry{store: store}
}

func RunServiceLabel(id string) string { return "compare-" + id }

func (r *RunRegistry) Register(ctx context.Context, id string, spec RunSpec) (Run, error) {
	if !uuidV4Pattern.MatchString(id) {
		return Run{}, ErrInvalidRequest
	}
	if _, err := domain.NewSeriesKey(domain.RequestDurationMS, map[string]string{
		"service": RunServiceLabel(id), "route": spec.Route,
	}); err != nil {
		return Run{}, fmt.Errorf("%w: %w", ErrInvalidRequest, err)
	}
	for _, label := range []string{spec.Revision, spec.Scenario, spec.Environment} {
		if label == "" || len(label) > 128 || label != strings.TrimSpace(label) ||
			strings.ContainsFunc(label, unicode.IsControl) {
			return Run{}, ErrInvalidRequest
		}
	}
	if spec.Rate < 1 || spec.Rate > 500 || spec.DurationSeconds < 1 || spec.DurationSeconds > 600 ||
		spec.WarmupSeconds < 0 || spec.WarmupSeconds > 3600 || spec.Rate*spec.DurationSeconds > 60_000 {
		return Run{}, ErrInvalidRequest
	}
	return r.store.RegisterRun(ctx, id, spec)
}

func (r *RunRegistry) Get(ctx context.Context, id string) (Run, error) {
	if !uuidV4Pattern.MatchString(id) {
		return Run{}, ErrInvalidRequest
	}
	return r.store.ReadRun(ctx, id)
}

func (r *RunRegistry) List(ctx context.Context) ([]Run, error) {
	return r.store.ReadRuns(ctx)
}

func (r *RunRegistry) Finish(ctx context.Context, id string, result RunResult) (Run, error) {
	if !uuidV4Pattern.MatchString(id) || result.ExpectedSamples < 0 || result.ExpectedSamples > MaxRunSamples ||
		result.ExpectedSumMS < 0 || result.ExpectedSumMS > result.ExpectedSamples*domain.MaxDurationMS ||
		result.DroppedIterations < 0 || result.DroppedIterations > MaxRunSamples {
		return Run{}, ErrInvalidRequest
	}
	return r.store.FinishRun(ctx, id, result)
}

func (r *RunRegistry) Windows(ctx context.Context, id string, from, to time.Time) ([]Window, error) {
	if !uuidV4Pattern.MatchString(id) || !validWindowInterval(from, to) {
		return nil, ErrInvalidRequest
	}
	return r.store.ReadRunWindows(ctx, id, from, to)
}
