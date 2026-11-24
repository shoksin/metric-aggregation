package domain_test

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/shoksin/metric-aggregation/internal/domain"
)

// These fixtures fit in int64. The oracle groups raw values by calendar
// minute and scans each group, independently of Sample.Window and WindowStats.
type totals struct{ count, sum, min, max int64 }

func reference(samples []domain.Sample) map[domain.WindowKey]totals {
	groups := make(map[domain.WindowKey][]int64)
	for _, sample := range samples {
		ts := sample.Timestamp.UTC()
		start := time.Date(ts.Year(), ts.Month(), ts.Day(), ts.Hour(), ts.Minute(), 0, 0, time.UTC)
		key := domain.WindowKey{Series: sample.Series, Start: start}
		groups[key] = append(groups[key], sample.Value)
	}
	result := make(map[domain.WindowKey]totals)
	for key, values := range groups {
		stats := totals{count: int64(len(values)), min: values[0], max: values[0]}
		for _, value := range values {
			stats.sum += value
			stats.min = min(stats.min, value)
			stats.max = max(stats.max, value)
		}
		result[key] = stats
	}
	return result
}

func checkWindows(t *testing.T, got map[domain.WindowKey]*domain.WindowStats, want map[domain.WindowKey]totals) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d windows, want %d", len(got), len(want))
	}
	for key, expected := range want {
		actual := got[key]
		if actual == nil {
			t.Fatalf("missing window %v", key)
		}
		if !actual.Count.IsInt64() || !actual.Sum.IsInt64() || actual.Count.Int64() != expected.count ||
			actual.Sum.Int64() != expected.sum || actual.Min != expected.min || actual.Max != expected.max {
			t.Fatalf("%v: got count=%s sum=%s min=%d max=%d, want %+v",
				key, &actual.Count, &actual.Sum, actual.Min, actual.Max, expected)
		}
	}
}

func TestContractExample(t *testing.T) {
	k := series(t, "checkout", "/orders/{id}")
	start := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	second := start.Add(time.Minute)
	samples := []domain.Sample{
		{Series: k, Timestamp: start.Add(59 * time.Second), Value: 20},
		{Series: k, Timestamp: start.Add(59 * time.Second), Value: 40},
		{Series: k, Timestamp: second, Value: 90},
	}
	want := map[domain.WindowKey]totals{
		{Series: k, Start: start}:  {2, 60, 20, 40},
		{Series: k, Start: second}: {1, 90, 90, 90},
	}
	ref := reference(samples)
	if len(ref) != len(want) {
		t.Fatalf("unexpected reference windows %v", ref)
	}
	for key, stat := range want {
		if ref[key] != stat {
			t.Fatalf("reference window %v = %+v, want %+v", key, ref[key], stat)
		}
	}
	got, err := domain.AggregateBatch(samples)
	if err != nil {
		t.Fatal(err)
	}
	checkWindows(t, got, want)
}

func TestBatchPartitionInvariance(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261124, 2))
	start := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	keys := []domain.SeriesKey{
		series(t, "checkout", "/orders"), series(t, "checkout", "/orders/{id}"),
		series(t, "checkout-v2", "/orders"), series(t, "search", "/"),
	}
	samples := make([]domain.Sample, 3017)
	for i := range samples {
		samples[i] = domain.Sample{
			Series:    keys[rng.IntN(len(keys))],
			Timestamp: start.Add(time.Duration(rng.Int64N(int64(4 * time.Minute)))),
			Value:     rng.Int64N(domain.MaxDurationMS + 1),
		}
	}
	want := reference(samples)
	for _, size := range []int{1, 7, 97, domain.MaxBatchSize} {
		rng.Shuffle(len(samples), func(i, j int) { samples[i], samples[j] = samples[j], samples[i] })
		windows := make(map[domain.WindowKey]*domain.WindowStats)
		for offset := 0; offset < len(samples); offset += size {
			batch := samples[offset:min(offset+size, len(samples))]
			partial, err := domain.AggregateBatch(batch)
			if err != nil {
				t.Fatalf("batch at offset %d: %v", offset, err)
			}
			for key, stats := range partial {
				if windows[key] == nil {
					windows[key] = new(domain.WindowStats)
				}
				windows[key].Merge(stats)
			}
		}
		checkWindows(t, windows, want)
	}
}
