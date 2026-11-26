package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/shoksin/metric-aggregation/internal/app"
	"github.com/shoksin/metric-aggregation/internal/domain"
)

const validBatch = `{"batch_id":"706c16a4-a6bc-4936-8544-d360b1df5a6a","samples":[{"name":"request_duration_ms","labels":{"route":"/","service":"checkout"},"timestamp":"2026-11-26T12:00:00Z","value":20}]}`

func TestDecodeBatch(t *testing.T) {
	for _, tt := range []struct {
		name, input string
	}{
		{"extra object", validBatch + "{}"},
		{"wrong field case", strings.Replace(validBatch, "batch_id", "BATCH_ID", 1)},
		{"duplicate label", strings.Replace(validBatch, `"route":"/"`, `"route":"/","route":"/orders"`, 1)},
		{"unknown field", strings.Replace(validBatch, `"value":20`, `"value":20,"extra":true`, 1)},
		{"missing value", strings.Replace(validBatch, `,"value":20`, "", 1)},
		{"null value", strings.Replace(validBatch, `"value":20`, `"value":null`, 1)},
		{"quoted value", strings.Replace(validBatch, `"value":20`, `"value":"20"`, 1)},
		{"fractional value", strings.Replace(validBatch, `"value":20`, `"value":20.000000000000000001`, 1)},
		{"non-UTC timestamp", strings.Replace(validBatch, "12:00:00Z", "12:00:00+00:00", 1)},
		{"impossible date", strings.Replace(validBatch, "11-26", "11-31", 1)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, _, err := decodeBatch([]byte(tt.input)); err == nil {
				t.Fatal("accepted invalid batch")
			}
		})
	}
	for _, literal := range []string{"20", "20.0", "2e1", "200.000e-1", "0.0020e4"} {
		input := strings.Replace(validBatch, `"value":20`, `"value":`+literal, 1)
		if _, points, err := decodeBatch([]byte(input)); err != nil || len(points) != 1 || points[0].Value != 20 {
			t.Fatalf("decode %s: got %v, %v", literal, points, err)
		}
	}
}

type testService struct {
	ingest func(context.Context) (app.BatchResult, error)
}

func (s testService) Ingest(ctx context.Context, _ string, _ []byte, _ []domain.Sample, _ time.Time) (app.BatchResult, error) {
	return s.ingest(ctx)
}

func (testService) ListWindows(context.Context, domain.SeriesKey, time.Time, time.Time) ([]app.Window, error) {
	return nil, errors.New("database connection lost")
}

func postRequest(ctx context.Context, body io.Reader) *http.Request {
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/batches", body)
	req.Header.Set("Content-Type", "application/json")
	return req
}

func assertResponse(t *testing.T, w *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	if w.Code != status {
		t.Fatalf("got HTTP %d, want %d. Body: %s", w.Code, status, w.Body.String())
	}
	var response errorResponse
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil || response.Code != code {
		t.Fatalf("got %s, error %v. Expected code %s", w.Body.String(), err, code)
	}
}

func TestIngestionAdmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started, release := make(chan struct{}, 1), make(chan struct{})
	router := New(testService{ingest: func(ctx context.Context) (app.BatchResult, error) {
		started <- struct{}{}
		select {
		case <-release:
			return app.BatchApplied, nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}}, slog.New(slog.DiscardHandler))
	first := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		router.ServeHTTP(first, postRequest(ctx, strings.NewReader(validBatch)))
	}()
	select {
	case <-ctx.Done():
		t.Fatal("first request did not reach ingestion")
	case <-started:
	}

	second := httptest.NewRecorder()
	body := &unreadBody{}
	router.ServeHTTP(second, postRequest(ctx, body))
	assertResponse(t, second, http.StatusTooManyRequests, "overloaded")
	if body.wasRead || second.Header().Get("Retry-After") != "1" {
		t.Fatalf("overloaded request was read or missing retry delay: body read=%v, headers=%v", body.wasRead, second.Header())
	}
	close(release)
	<-done
	if first.Code != http.StatusOK {
		t.Fatal(first.Body.String())
	}
	third := httptest.NewRecorder()
	router.ServeHTTP(third, postRequest(ctx, strings.NewReader(validBatch)))
	if third.Code != http.StatusOK {
		t.Fatal(third.Body.String())
	}
}

type unreadBody struct{ wasRead bool }

func (b *unreadBody) Read([]byte) (int, error) {
	b.wasRead = true
	return 0, io.EOF
}

func TestBodyLimitAndStorageError(t *testing.T) {
	router := New(testService{ingest: func(context.Context) (app.BatchResult, error) {
		return "", errors.New("database connection lost")
	}}, slog.New(slog.DiscardHandler))
	body := validBatch + strings.Repeat(" ", maxBatchBytes-len(validBatch))
	for _, size := range []int{maxBatchBytes, maxBatchBytes + 1} {
		for _, unknownLength := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d/streamed=%t", size, unknownLength), func(t *testing.T) {
				payload := body + strings.Repeat(" ", size-maxBatchBytes)
				req := postRequest(t.Context(), strings.NewReader(payload))
				if unknownLength {
					req.ContentLength = -1
				}
				w := httptest.NewRecorder()
				router.ServeHTTP(w, req)
				if size > maxBatchBytes {
					assertResponse(t, w, http.StatusRequestEntityTooLarge, "body_too_large")
					return
				}
				assertResponse(t, w, http.StatusServiceUnavailable, "storage_unavailable")
			})
		}
	}
}
