// Package observability records service behavior and exposes it to Prometheus.
package observability

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/shoksin/metric-aggregation/internal/app"
	"github.com/shoksin/metric-aggregation/internal/domain"
)

const namespace = "metricsd"

type Metrics struct {
	registry     *prometheus.Registry
	requests     *prometheus.CounterVec
	httpDuration *prometheus.HistogramVec
	batches      *prometheus.CounterVec
	samples      prometheus.Counter
}

func New() *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "http_requests_total",
			Help: "Completed requests on documented HTTP routes.",
		}, []string{"route", "code"}),
		httpDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Name: "http_request_duration_seconds",
			Help:    "Duration from handler entry to response, including queueing and storage.",
			Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2, 5, 10, 15},
		}, []string{"route", "code"}),
		batches: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "ingestion_batches_total",
			Help: "Batches with a confirmed storage outcome by result.",
		}, []string{"result"}),
		samples: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "ingestion_committed_samples_total",
			Help: "Input samples in newly committed batches with a confirmed commit.",
		}),
	}
	for _, result := range []app.BatchResult{app.BatchApplied, app.BatchDuplicate, app.BatchConflict} {
		m.batches.WithLabelValues(string(result))
	}
	m.registry.MustRegister(m.requests, m.httpDuration, m.batches, m.samples,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return m
}

func (m *Metrics) RegisterRuntime(queueDepth func() int, capacity int, pool *pgxpool.Pool) {
	m.registry.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: namespace, Name: "ingestion_queue_depth", Help: "Batches waiting for a worker.",
		}, func() float64 { return float64(queueDepth()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: namespace, Name: "ingestion_queue_capacity", Help: "Maximum batches waiting for a worker.",
		}, func() float64 { return float64(capacity) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Namespace: namespace, Name: "postgres_pool_wait_seconds_total",
			Help: "Time waited by successful PostgreSQL acquires that found the pool empty.",
		}, func() float64 { return pool.Stat().EmptyAcquireWaitTime().Seconds() }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Namespace: namespace, Name: "postgres_pool_waits_total",
			Help: "Successful PostgreSQL acquires that found the pool empty.",
		}, func() float64 { return float64(pool.Stat().EmptyAcquireCount()) }),
	)
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

func (m *Metrics) ObserveHTTP(route string, status int, duration time.Duration) {
	code := strconv.Itoa(status)
	m.requests.WithLabelValues(route, code).Inc()
	m.httpDuration.WithLabelValues(route, code).Observe(duration.Seconds())
}

// InstrumentIngester observes storage results inside the worker. A client
// disconnect after COMMIT does not suppress the already confirmed result.
func (m *Metrics) InstrumentIngester(next app.Ingester, logger *slog.Logger) app.Ingester {
	return &ingester{next: next, metrics: m, logger: logger}
}

type ingester struct {
	next    app.Ingester
	metrics *Metrics
	logger  *slog.Logger
}

func (i *ingester) Ingest(ctx context.Context, id string, body []byte, samples []domain.Sample, now time.Time) (app.BatchResult, error) {
	result, err := i.next.Ingest(ctx, id, body, samples, now)
	if err != nil {
		return result, err
	}
	switch result {
	case app.BatchApplied:
		i.metrics.samples.Add(float64(len(samples)))
	case app.BatchDuplicate, app.BatchConflict:
	default:
		return result, nil
	}
	i.metrics.batches.WithLabelValues(string(result)).Inc()
	i.logger.DebugContext(ctx, "batch completed", "batch_id", id, "result", result, "samples", len(samples))
	return result, nil
}
