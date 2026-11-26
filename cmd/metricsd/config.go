package main

import (
	"fmt"
	"strconv"
)

type ingestionConfig struct {
	workers, queueSize, maxRequests int
}

func readIngestionConfig(getenv func(string) string) (ingestionConfig, error) {
	cfg := ingestionConfig{workers: 4, queueSize: 32, maxRequests: 64}
	for _, setting := range []struct {
		name string
		dest *int
	}{
		{"INGEST_WORKERS", &cfg.workers},
		{"INGEST_QUEUE_SIZE", &cfg.queueSize},
		{"INGEST_MAX_REQUESTS", &cfg.maxRequests},
	} {
		value := getenv(setting.name)
		if value == "" {
			continue
		}
		parsed, err := strconv.ParseUint(value, 10, 16)
		if err != nil || parsed == 0 {
			return ingestionConfig{}, fmt.Errorf("%s must be an integer from 1 to 65535", setting.name)
		}
		*setting.dest = int(parsed)
	}
	return cfg, nil
}
