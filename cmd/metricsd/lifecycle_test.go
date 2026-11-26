package main

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/shoksin/metric-aggregation/internal/app"
)

type retentionStoreFunc func(context.Context) (int, int, error)

func (f retentionStoreFunc) PurgeExpired(ctx context.Context, _, _ time.Time, _ int) (int, int, error) {
	return f(ctx)
}

func (f retentionStoreFunc) PurgeRuns(ctx context.Context, _ time.Time, _ int) (int, error) {
	return 0, ctx.Err()
}

func TestRetentionStopsWhenLifecycleIsCancelled(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	lifetime, stop := context.WithCancel(ctx)
	defer stop()
	entered := make(chan struct{})
	store := retentionStoreFunc(func(ctx context.Context) (int, int, error) {
		close(entered)
		<-ctx.Done()
		return 0, 0, ctx.Err()
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		runRetention(lifetime, app.NewRetention(store), slog.New(slog.DiscardHandler))
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("initial sweep did not start")
	}
	stop()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("sweep did not stop on cancellation")
	}
}

func TestReadinessDuringShutdown(t *testing.T) {
	lifetime, stop := context.WithCancel(t.Context())
	defer stop()
	probes := 0
	check := readiness(lifetime, func(context.Context) error {
		probes++
		stop()
		return nil
	})
	if err := check(t.Context()); !errors.Is(err, context.Canceled) {
		t.Fatalf("probe overlapping shutdown: %v", err)
	}
	if err := check(t.Context()); !errors.Is(err, context.Canceled) || probes != 1 {
		t.Fatalf("probe after shutdown: err=%v, postgres probes=%d", err, probes)
	}
}
