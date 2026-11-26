package app

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/shoksin/metric-aggregation/internal/domain"
)

var (
	ErrOverloaded        = errors.New("ingestion queue is full")
	ErrIngestionStopping = errors.New("ingestion is stopping")
)

type Ingester interface {
	Ingest(context.Context, string, []byte, []domain.Sample, time.Time) (BatchResult, error)
}

type ingestionJob struct {
	ctx     context.Context
	id      string
	body    []byte
	samples []domain.Sample
	now     time.Time
	reply   chan ingestionResult
}

type ingestionResult struct {
	batch BatchResult
	err   error
}

// IngestionPool runs batches on a fixed number of workers. Its queue holds
// jobs waiting for a worker, and submission never waits for space.
type IngestionPool struct {
	mu      sync.Mutex // serializes sends with closing the queue
	closing bool
	jobs    chan ingestionJob
	done    chan struct{}
}

func NewIngestionPool(ingester Ingester, workers, queueSize int) (*IngestionPool, error) {
	if workers < 1 || queueSize < 1 {
		return nil, errors.New("ingestion workers and queue size must be positive")
	}
	p := &IngestionPool{jobs: make(chan ingestionJob, queueSize), done: make(chan struct{})}
	var running sync.WaitGroup
	for range workers {
		running.Go(func() {
			for job := range p.jobs {
				if job.ctx.Err() != nil {
					continue
				}
				batch, err := ingester.Ingest(job.ctx, job.id, job.body, job.samples, job.now)
				job.reply <- ingestionResult{batch: batch, err: err}
			}
		})
	}
	go func() {
		running.Wait()
		close(p.done)
	}()
	return p, nil
}

// Ingest borrows body and samples until the caller and worker finish using
// them. Callers submit private request data and may not modify it after submission.
func (p *IngestionPool) Ingest(ctx context.Context, id string, body []byte, samples []domain.Sample, now time.Time) (BatchResult, error) {
	job := ingestionJob{
		ctx: ctx, id: id, body: body, samples: samples, now: now,
		reply: make(chan ingestionResult, 1), // a departed client cannot block the worker
	}
	if err := p.submit(job); err != nil {
		return "", err
	}
	select {
	case result := <-job.reply:
		return result.batch, result.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (p *IngestionPool) submit(job ingestionJob) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := job.ctx.Err(); err != nil {
		return err
	}
	if p.closing {
		return ErrIngestionStopping
	}
	select {
	case p.jobs <- job:
		return nil
	default:
		return ErrOverloaded
	}
}

func (p *IngestionPool) QueueDepth() int {
	return len(p.jobs)
}

// Close stops submission and lets workers drain accepted jobs. Request
// contexts remain responsible for cancelling queued and running work.
func (p *IngestionPool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.closing {
		p.closing = true
		close(p.jobs)
	}
}

func (p *IngestionPool) Wait(ctx context.Context) error {
	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
