package domain_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/shoksin/metric-aggregation/internal/domain"
)

func BenchmarkAggregateBatch(b *testing.B) {
	const batchSize = 200
	start := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
	for _, size := range []int{1, 100} {
		b.Run(fmt.Sprintf("series=%d", size), func(b *testing.B) {
			keys := make([]domain.SeriesKey, size)
			for i := range keys {
				keys[i] = series(b, "benchmark", fmt.Sprintf("/series/%d", i))
			}
			batch := make([]domain.Sample, batchSize)
			for i := range batch {
				batch[i] = domain.Sample{Series: keys[i%len(keys)], Timestamp: start, Value: int64(i + 1)}
			}

			b.ReportAllocs()
			for b.Loop() {
				windows, err := domain.AggregateBatch(batch)
				if err != nil || len(windows) != size {
					b.Fatalf("unexpected aggregation: %d windows, error %v", len(windows), err)
				}
			}
			b.ReportMetric(float64(batchSize), "samples/op")
		})
	}
}
