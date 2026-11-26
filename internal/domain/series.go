// Package domain groups measurements into minute windows by their event time.
package domain

import (
	"fmt"
	"regexp"
	"time"
)

const RequestDurationMS = "request_duration_ms"

const routeSegment = `([a-zA-Z0-9._~-]+|\{[a-zA-Z_][a-zA-Z0-9_]*\})`

var (
	servicePattern = regexp.MustCompile(`^[a-z][a-z0-9-]*$`)
	routePattern   = regexp.MustCompile(`^/(` + routeSegment + `(/` + routeSegment + `)*)?$`)
)

// SeriesKey holds the exact metric name and both v1 labels in fixed positions.
// It is comparable and independent of the order and lifetime of the input map.
type SeriesKey struct {
	name, service, route string
}

func NewSeriesKey(name string, labels map[string]string) (SeriesKey, error) {
	if name != RequestDurationMS {
		return SeriesKey{}, fmt.Errorf("unsupported metric %q", name)
	}
	service, route := labels["service"], labels["route"]
	if len(labels) != 2 || service == "" || route == "" {
		return SeriesKey{}, fmt.Errorf("%s requires service and route labels", name)
	}
	if len(service) > 63 || !servicePattern.MatchString(service) {
		return SeriesKey{}, fmt.Errorf("invalid service label %q", service)
	}
	if len(route) > 128 || !routePattern.MatchString(route) {
		return SeriesKey{}, fmt.Errorf("invalid route label %q", route)
	}
	return SeriesKey{name: name, service: service, route: route}, nil
}

func (k SeriesKey) Name() string    { return k.name }
func (k SeriesKey) Service() string { return k.service }
func (k SeriesKey) Route() string   { return k.route }

type Sample struct {
	Series    SeriesKey
	Timestamp time.Time
	Value     int64 // milliseconds
	Status    HTTPStatus
}

type WindowKey struct {
	Series SeriesKey
	Start  time.Time
}

func (s Sample) Window() WindowKey {
	return WindowKey{Series: s.Series, Start: s.Timestamp.UTC().Truncate(time.Minute)}
}
