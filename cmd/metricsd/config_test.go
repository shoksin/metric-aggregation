package main

import (
	"strings"
	"testing"
)

func TestReadIngestionConfig(t *testing.T) {
	defaults, err := readIngestionConfig(func(string) string { return "" })
	if err != nil || defaults != (ingestionConfig{4, 32, 64}) {
		t.Fatalf("default configuration = %+v, %v", defaults, err)
	}
	env := map[string]string{
		"INGEST_WORKERS":      "1",
		"INGEST_QUEUE_SIZE":   "8",
		"INGEST_MAX_REQUESTS": "16",
	}
	config, err := readIngestionConfig(func(key string) string { return env[key] })
	if err != nil || config != (ingestionConfig{1, 8, 16}) {
		t.Fatalf("custom configuration = %+v, %v", config, err)
	}
	for key := range env {
		for _, bad := range []string{"0", "-3", "1.5", "65536"} {
			_, err := readIngestionConfig(func(name string) string {
				if name == key {
					return bad
				}
				return env[name]
			})
			if err == nil || !strings.Contains(err.Error(), key) {
				t.Fatalf("%s=%s: got %v", key, bad, err)
			}
		}
	}
}
