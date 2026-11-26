package domain

import "slices"

// Each bucket ends at its inclusive upper bound in integer milliseconds.
// The bounds also identify stored buckets. Changes require a storage migration
// or a separate version because they can change the meaning of existing rows.
var latencyBounds = [...]int64{
	0, 1, 2, 3, 5, 8, 10, 12, 15, 18, 20, 25, 30, 40, 50, 60, 75, 90, 100,
	125, 150, 175, 200, 250, 300, 400, 500, 750, 1000, 1500, 2000, 3000, 5000,
	10_000, 30_000, 60_000, 300_000, 3_600_000, MaxDurationMS,
}

type LatencyHistogram [len(latencyBounds)]int64

func (h *LatencyHistogram) observe(ms int64) {
	i, _ := slices.BinarySearch(latencyBounds[:], ms)
	h[i]++
}

func (h *LatencyHistogram) RestoreBucket(upperMS, count int64) bool {
	i, found := slices.BinarySearch(latencyBounds[:], upperMS)
	if !found || count <= 0 {
		return false
	}
	h[i] += count
	return true
}

func (h *LatencyHistogram) Buckets(yield func(upperMS, count int64) bool) {
	for i, count := range h {
		if count > 0 && !yield(latencyBounds[i], count) {
			return
		}
	}
}

func (h *LatencyHistogram) Count() int64 {
	var total int64
	for _, count := range h {
		total += count
	}
	return total
}

type LatencyRange struct {
	LowerMS int64 `json:"lower_ms"`
	UpperMS int64 `json:"upper_ms"`
}

// P95 locates the nearest-rank quantile and bounds it using the observed extrema.
func (h *LatencyHistogram) P95(minMS, maxMS int64) (LatencyRange, bool) {
	total := h.Count()
	if total == 0 {
		return LatencyRange{}, false
	}
	rank := (95*total + 99) / 100
	lower := int64(0)
	for i, count := range h {
		if rank <= count {
			return LatencyRange{max(lower, minMS), min(latencyBounds[i], maxMS)}, true
		}
		rank -= count
		lower = latencyBounds[i] + 1
	}
	return LatencyRange{}, false
}

// Zero is the absence of a status. One represents a transport failure with
// no HTTP response (status 0 on the wire).
type HTTPStatus uint16

func ParseHTTPStatus(code int64) (HTTPStatus, bool) {
	if code == 0 {
		return 1, true
	}
	if code >= 100 && code <= 599 {
		return HTTPStatus(code), true
	}
	return 0, false
}

type WindowMetrics struct {
	Latency       LatencyHistogram
	StatusSamples int64
	FailedSamples int64
}

func (m *WindowMetrics) Merge(other *WindowMetrics) {
	for i, count := range &other.Latency {
		m.Latency[i] += count
	}
	m.StatusSamples += other.StatusSamples
	m.FailedSamples += other.FailedSamples
}

// ProfileBatch takes the same samples already validated for window aggregation.
func ProfileBatch(samples []Sample) map[WindowKey]*WindowMetrics {
	windows := make(map[WindowKey]*WindowMetrics)
	for _, sample := range samples {
		key := sample.Window()
		metrics := windows[key]
		if metrics == nil {
			metrics = new(WindowMetrics)
			windows[key] = metrics
		}
		metrics.Latency.observe(sample.Value)
		if sample.Status != 0 {
			metrics.StatusSamples++
			if sample.Status < 200 || sample.Status >= 300 {
				metrics.FailedSamples++
			}
		}
	}
	return windows
}
