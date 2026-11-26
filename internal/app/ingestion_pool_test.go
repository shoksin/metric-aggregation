package app

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/shoksin/metric-aggregation/internal/domain"
)

type ingesterFunc func(context.Context, string) (BatchResult, error)

func (f ingesterFunc) Ingest(ctx context.Context, id string, _ []byte, _ []domain.Sample, _ time.Time) (BatchResult, error) {
	return f(ctx, id)
}

func TestIngestionPoolCancellationAndDrain(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	started := make(chan string, 3)
	release := make(chan struct{})
	pool, err := NewIngestionPool(ingesterFunc(func(workCtx context.Context, id string) (BatchResult, error) {
		started <- id
		if id == "running" {
			// Simulate work unwinding after the request has already left.
			<-workCtx.Done()
			select {
			case <-release:
			case <-ctx.Done():
			}
			return "", workCtx.Err()
		}
		return BatchApplied, nil
	}), 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	send := func(request context.Context, id string) <-chan ingestionResult {
		result := make(chan ingestionResult, 1)
		go func() {
			batch, err := pool.Ingest(request, id, nil, nil, time.Time{})
			result <- ingestionResult{batch, err}
		}()
		return result
	}
	runningCtx, cancelRunning := context.WithCancel(ctx)
	defer cancelRunning()
	running := send(runningCtx, "running")
	select {
	case id := <-started:
		if id != "running" {
			t.Fatalf("unexpected first job %q", id)
		}
	case <-ctx.Done():
		t.Fatal("worker did not start")
	}

	queuedCtx, cancelQueued := context.WithCancel(ctx)
	defer cancelQueued()
	queued := send(queuedCtx, "cancelled while queued")
	remaining := send(ctx, "remaining")
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for pool.QueueDepth() != 2 {
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal("jobs did not reach the queue")
		}
	}
	cancelQueued()
	cancelRunning()
	for _, reply := range []<-chan ingestionResult{queued, running} {
		select {
		case got := <-reply:
			if !errors.Is(got.err, context.Canceled) {
				t.Fatalf("expected caller to leave with context.Canceled, got %v", got.err)
			}
		case <-ctx.Done():
			t.Fatal("caller waited for a worker after cancellation")
		}
	}

	pool.Close()
	if _, err := pool.Ingest(ctx, "late", nil, nil, time.Time{}); !errors.Is(err, ErrIngestionStopping) {
		t.Fatalf("submission after closing: %v", err)
	}
	waitCtx, cancelWait := context.WithTimeout(ctx, 5*time.Millisecond)
	defer cancelWait()
	if err := pool.Wait(waitCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected drain deadline, got %v", err)
	}
	close(release)
	if err := pool.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-remaining:
		if got.err != nil || got.batch != BatchApplied {
			t.Fatalf("remaining batch did not finish: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal("remaining caller never received the result")
	}
	if len(started) != 1 || <-started != "remaining" || pool.QueueDepth() != 0 {
		t.Fatal("worker did not skip the cancelled queued job and drain the rest")
	}
}

func TestIngestionPoolRejectsExpiredSubmission(t *testing.T) {
	pool, err := NewIngestionPool(ingesterFunc(func(context.Context, string) (BatchResult, error) {
		t.Error("pre-cancelled submission reached the worker")
		return BatchApplied, nil
	}), 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		pool.Close()
		if err := pool.Wait(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := pool.Ingest(ctx, "expired", nil, nil, time.Time{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-cancelled submission: %v", err)
	}
}
