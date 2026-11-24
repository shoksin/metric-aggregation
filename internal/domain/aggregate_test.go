package domain_test

import (
	"testing"
	"time"

	"github.com/shoksin/metric-aggregation/internal/domain"
)

func TestBatchLimits(t *testing.T) {
	base := domain.Sample{Series: series(t, "checkout", "/orders/{id}"), Timestamp: time.Unix(0, 0), Value: domain.MaxDurationMS}
	full := make([]domain.Sample, domain.MaxBatchSize)
	for i := range full {
		full[i] = base
	}
	windows, err := domain.AggregateBatch(full)
	if err != nil {
		t.Fatal(err)
	}
	stats := windows[base.Window()]
	if len(windows) != 1 || stats.Count.String() != "1000" || stats.Sum.String() != "86400000000" ||
		stats.Min != domain.MaxDurationMS || stats.Max != domain.MaxDurationMS {
		t.Fatalf("maximum batch: %+v", stats)
	}
	tooSmall, tooLarge := base, base
	tooSmall.Value = -1
	tooLarge.Value++
	for _, tt := range []struct {
		name    string
		samples []domain.Sample
	}{
		{"empty", nil}, {"too many", append(full, base)}, {"missing key", []domain.Sample{base, {}}},
		{"negative duration", []domain.Sample{base, tooSmall}}, {"over one day", []domain.Sample{base, tooLarge}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got, err := domain.AggregateBatch(tt.samples); err == nil || got != nil {
				t.Fatalf("invalid batch produced %v, error %v", got, err)
			}
		})
	}
}

func TestMergeExactTotals(t *testing.T) {
	base := domain.Sample{Series: series(t, "app", "/"), Timestamp: time.Unix(0, 0), Value: 3}
	windows, err := domain.AggregateBatch([]domain.Sample{base})
	if err != nil {
		t.Fatal(err)
	}
	one := windows[base.Window()]
	var total, empty domain.WindowStats
	total.Merge(&empty)
	if _, ok := total.AverageMillis(); ok {
		t.Fatal("empty window has an average")
	}
	total.Merge(one)
	for range 65 {
		total.Merge(&total)
	}
	total.Merge(&empty)
	if total.Count.String() != "36893488147419103232" || total.Sum.String() != "110680464442257309696" ||
		total.Min != 3 || total.Max != 3 || one.Count.String() != "1" || one.Sum.String() != "3" {
		t.Fatalf("incorrect merged totals: %s points, sum %s", &total.Count, &total.Sum)
	}
	if got, ok := total.AverageMillis(); !ok || got != "3.000" {
		t.Fatalf("average = %q", got)
	}
}

func TestAverageRounding(t *testing.T) {
	key := series(t, "app", "/")
	for _, tt := range []struct {
		n    int
		last int64
		want string
	}{
		{1, 0, "0.000"}, {1, 42, "42.000"}, {3, 1, "0.333"}, {3, 2, "0.667"}, {16, 1, "0.063"},
	} {
		samples := make([]domain.Sample, tt.n)
		for i := range samples {
			samples[i].Series = key
		}
		samples[tt.n-1].Value = tt.last
		windows, err := domain.AggregateBatch(samples)
		if err != nil {
			t.Fatal(err)
		}
		if got, ok := windows[samples[0].Window()].AverageMillis(); !ok || got != tt.want {
			t.Errorf("average of %d over %d points = %q, want %q", tt.last, tt.n, got, tt.want)
		}
	}
}
