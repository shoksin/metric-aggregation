package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/shoksin/metric-aggregation/internal/app"
	"github.com/shoksin/metric-aggregation/internal/domain"
)

type shutdownIngester struct {
	entered chan struct{}
	release <-chan struct{}
}

func (i *shutdownIngester) Ingest(ctx context.Context, id string, _ []byte, _ []domain.Sample, _ time.Time) (app.BatchResult, error) {
	if id == "/running" {
		close(i.entered)
		select {
		case <-i.release:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	return app.BatchApplied, nil
}

type observableListener struct {
	net.Listener
	once   sync.Once
	closed chan struct{}
}

func (l *observableListener) Close() error {
	err := l.Listener.Close()
	l.once.Do(func() { close(l.closed) })
	return err
}

func TestServeDrainsActiveAndQueuedRequests(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stop, signal := context.WithCancel(ctx)
	defer signal()
	requests, cancelRequests := context.WithCancel(ctx)
	defer cancelRequests()

	release := make(chan struct{})
	ingester := &shutdownIngester{entered: make(chan struct{}), release: release}
	pool, err := app.NewIngestionPool(ingester, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	socket, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	listener := &observableListener{Listener: socket, closed: make(chan struct{})}
	server := &http.Server{
		BaseContext: func(net.Listener) context.Context { return requests },
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			result, err := pool.Ingest(r.Context(), r.URL.Path, nil, nil, time.Time{})
			if err != nil {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			_, _ = io.WriteString(w, string(result))
		}),
	}
	done := make(chan error, 1)
	go func() { done <- serve(stop, server, listener, pool, cancelRequests) }()

	type reply struct {
		body string
		err  error
	}
	client := &http.Client{Timeout: 4 * time.Second}
	responses := make(chan reply, 2)
	send := func(path string) {
		resp, err := client.Get("http://" + listener.Addr().String() + path)
		if err != nil {
			responses <- reply{err: err}
			return
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		responses <- reply{body: string(data), err: err}
	}
	go send("/running")
	select {
	case <-ingester.entered:
	case <-ctx.Done():
		t.Fatal("first HTTP request did not start")
	}
	go send("/queued")
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for pool.QueueDepth() != 1 {
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal("second HTTP request did not reach the queue")
		}
	}

	signal()
	select {
	case <-listener.closed:
	case <-ctx.Done():
		t.Fatal("shutdown did not close the listener")
	}
	select {
	case err := <-done:
		t.Fatalf("server returned before finishing accepted work: %v", err)
	default:
	}
	close(release)
	for range 2 {
		select {
		case response := <-responses:
			if response.err != nil || response.body != string(app.BatchApplied) {
				t.Fatalf("request failed during shutdown: %+v", response)
			}
		case <-ctx.Done():
			t.Fatal("shutdown did not finish an accepted request")
		}
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("shutdown did not finish")
	}
}
