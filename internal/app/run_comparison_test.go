package app

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/shoksin/metric-aggregation/internal/domain"
)

func TestCompareRuns(t *testing.T) {
	const baselineID = "10000000-0000-4000-8000-000000000001"
	const candidateID = "20000000-0000-4000-8000-000000000002"
	spec := RunSpec{Revision: "v1", Scenario: "single-get", Route: "/checkout",
		Environment: "test", Rate: 5, DurationSeconds: 120, WarmupSeconds: 0}

	for _, tt := range []struct {
		name        string
		status      RunStatus
		rate        int64
		environment string
		differences []RunSetting
		comparable  bool
	}{
		{"same workload", RunComplete, 5, "test", nil, true},
		{"different rate and environment", RunComplete, 8, "other", []RunSetting{SettingEnvironment, SettingRate}, false},
		{"incomplete", RunIncomplete, 5, "test", nil, false},
		{"still running", RunRunning, 5, "test", nil, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			newSpec := spec
			newSpec.Revision, newSpec.Rate, newSpec.Environment = "v2", tt.rate, tt.environment
			store := &comparisonStore{
				runs: map[string]Run{
					baselineID:  {ID: baselineID, Spec: spec, Status: RunComplete},
					candidateID: {ID: candidateID, Spec: newSpec, Status: tt.status},
				},
				profile: map[string][]ProfiledWindow{
					baselineID:  {testProfile(19, 20, 20)},
					candidateID: {testProfile(96, 97, 100)},
				},
			}
			result, err := NewRunRegistry(store).Compare(t.Context(), baselineID, candidateID)
			if err != nil || result.Comparable() != tt.comparable || !slices.Equal(result.Differences, tt.differences) {
				t.Fatalf("comparison returned %+v, err %v", result, err)
			}
			change, present := result.P95Change()
			if tt.comparable {
				if !present || change != (P95Change{MinMS: 76, MaxMS: 78}) || store.profileReads != 2 {
					t.Fatalf("comparable runs: change %+v, ok %t, profile reads %d", change, present, store.profileReads)
				}
			} else if present || store.profileReads != 0 {
				t.Fatalf("non-comparable runs must not yield a change or query profiles: %+v, %d", change, store.profileReads)
			}
		})
	}
}

type comparisonStore struct {
	RunStore
	runs         map[string]Run
	profile      map[string][]ProfiledWindow
	profileReads int
}

func (s *comparisonStore) ReadRun(_ context.Context, id string) (Run, error) {
	return s.runs[id], nil
}

func (s *comparisonStore) ReadRunProfile(_ context.Context, id string) ([]ProfiledWindow, error) {
	s.profileReads++
	return s.profile[id], nil
}

func testProfile(lower, upper, bucket int64) ProfiledWindow {
	stats := &domain.WindowStats{Min: lower, Max: upper}
	stats.Count.SetInt64(2)
	stats.Sum.SetInt64(lower + upper)
	var metrics domain.WindowMetrics
	metrics.Latency.RestoreBucket(bucket, 2)
	return ProfiledWindow{
		Window: Window{Start: time.Unix(0, 0).UTC(), Stats: stats}, Metrics: metrics,
	}
}
