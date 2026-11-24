package domain

import (
	"fmt"
	"math/big"
)

const (
	MaxBatchSize  = 1000
	MaxDurationMS = 86_400_000
)

// WindowStats accumulates exact statistics for a single series and minute.
// Its zero value is empty. Like big.Int, populated values must not be shallow-copied.
type WindowStats struct {
	Count, Sum big.Int
	Min, Max   int64
}

// AggregateBatch computes the contribution of one batch. An invalid sample
// rejects the entire batch. Event age and delivery identity belong to ingestion.
func AggregateBatch(samples []Sample) (map[WindowKey]*WindowStats, error) {
	if len(samples) == 0 || len(samples) > MaxBatchSize {
		return nil, fmt.Errorf("batch size %d outside [1, %d]", len(samples), MaxBatchSize)
	}
	windows := make(map[WindowKey]*WindowStats)
	for i, sample := range samples {
		if sample.Series == (SeriesKey{}) {
			return nil, fmt.Errorf("sample %d: missing series key", i)
		}
		if sample.Value < 0 || sample.Value > MaxDurationMS {
			return nil, fmt.Errorf("sample %d: duration %d outside [0, %d]", i, sample.Value, MaxDurationMS)
		}
		key := sample.Window()
		stats := windows[key]
		if stats == nil {
			stats = &WindowStats{Min: sample.Value, Max: sample.Value}
			windows[key] = stats
		}
		stats.Count.Add(&stats.Count, big.NewInt(1))
		stats.Sum.Add(&stats.Sum, big.NewInt(sample.Value))
		stats.Min = min(stats.Min, sample.Value)
		stats.Max = max(stats.Max, sample.Value)
	}
	return windows, nil
}

// Merge adds the contribution of another batch for the same window.
func (s *WindowStats) Merge(other *WindowStats) {
	if other.Count.Sign() == 0 {
		return
	}
	if s.Count.Sign() == 0 {
		s.Min, s.Max = other.Min, other.Max
	} else {
		s.Min = min(s.Min, other.Min)
		s.Max = max(s.Max, other.Max)
	}
	s.Count.Add(&s.Count, &other.Count)
	s.Sum.Add(&s.Sum, &other.Sum)
}

// AverageMillis returns the mean rounded half up to three decimal places.
// An empty window has no mean.
func (s *WindowStats) AverageMillis() (string, bool) {
	if s.Count.Sign() == 0 {
		return "", false
	}
	var mean big.Rat
	mean.SetFrac(&s.Sum, &s.Count)
	return mean.FloatString(3), true
}
