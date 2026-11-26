package app

import (
	"context"
	"time"

	"github.com/shoksin/metric-aggregation/internal/domain"
)

type ProfiledWindow struct {
	Window
	Metrics domain.WindowMetrics
}

type ProfileStats struct {
	Count          int64                `json:"count"`
	HistogramCount int64                `json:"histogram_count"`
	StatusSamples  int64                `json:"status_samples"`
	FailedSamples  int64                `json:"failed_samples"`
	P95            *domain.LatencyRange `json:"p95"`
	ErrorRate      *float64             `json:"error_rate"`
}

type WindowProfile struct {
	Start time.Time `json:"start"`
	ProfileStats
}

type RunProfile struct {
	RunID   string          `json:"run_id"`
	Summary ProfileStats    `json:"summary"`
	Windows []WindowProfile `json:"windows"`
}

func (r *RunRegistry) Profile(ctx context.Context, id string) (RunProfile, error) {
	if !uuidV4Pattern.MatchString(id) {
		return RunProfile{}, ErrInvalidRequest
	}
	windows, err := r.store.ReadRunProfile(ctx, id)
	if err != nil {
		return RunProfile{}, err
	}
	var stats domain.WindowStats
	var metrics domain.WindowMetrics
	profile := RunProfile{RunID: id, Windows: make([]WindowProfile, 0, len(windows))}
	for _, window := range windows {
		stats.Merge(window.Stats)
		metrics.Merge(&window.Metrics)
		profile.Windows = append(profile.Windows, WindowProfile{
			Start: window.Start, ProfileStats: profileStats(window.Stats, &window.Metrics),
		})
	}
	profile.Summary = profileStats(&stats, &metrics)
	return profile, nil
}

func profileStats(stats *domain.WindowStats, metrics *domain.WindowMetrics) ProfileStats {
	out := ProfileStats{
		Count: stats.Count.Int64(), HistogramCount: metrics.Latency.Count(),
		StatusSamples: metrics.StatusSamples, FailedSamples: metrics.FailedSamples,
	}
	if out.Count > 0 && out.HistogramCount == out.Count {
		if p95, ok := metrics.Latency.P95(stats.Min, stats.Max); ok {
			out.P95 = &p95
		}
	}
	if out.Count > 0 && out.StatusSamples == out.Count {
		rate := float64(out.FailedSamples) / float64(out.Count)
		out.ErrorRate = &rate
	}
	return out
}
