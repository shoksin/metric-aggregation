package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/shoksin/metric-aggregation/internal/app"
)

func runRetention(ctx context.Context, retention *app.Retention, logger *slog.Logger) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for ctx.Err() == nil {
		sweep, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := retention.Sweep(sweep, time.Now())
		cancel()
		if err != nil && ctx.Err() == nil {
			logger.Error("clean expired metric data", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
