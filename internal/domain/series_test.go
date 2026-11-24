package domain_test

import (
	"strings"
	"testing"
	"time"

	"github.com/shoksin/metric-aggregation/internal/domain"
)

func series(t testing.TB, service, route string) domain.SeriesKey {
	t.Helper()
	k, err := domain.NewSeriesKey(domain.RequestDurationMS, map[string]string{"service": service, "route": route})
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func TestSeriesKey(t *testing.T) {
	labels := map[string]string{"route": "/orders/{id}", "service": "checkout"}
	key, err := domain.NewSeriesKey(domain.RequestDurationMS, labels)
	if err != nil {
		t.Fatal(err)
	}
	labels["route"] = "/orders"
	if key != series(t, "checkout", "/orders/{id}") || key == series(t, "checkout", "/orders") ||
		key == series(t, "checkout-v2", "/orders/{id}") {
		t.Fatal("series identity must include the exact service and route")
	}
	series(t, strings.Repeat("s", 63), "/"+strings.Repeat("x", 127))
	series(t, "checkout", "/")
	tests := []struct {
		name, metric string
		labels       map[string]string
	}{
		{"unknown metric", "duration", labels},
		{"missing label", domain.RequestDurationMS, map[string]string{"route": "/"}},
		{"extra label", domain.RequestDurationMS, map[string]string{"service": "app", "route": "/", "x": "y"}},
		{"long service", domain.RequestDurationMS, map[string]string{"service": strings.Repeat("x", 64), "route": "/"}},
		{"invalid service", domain.RequestDurationMS, map[string]string{"service": "Checkout", "route": "/"}},
		{"long route", domain.RequestDurationMS, map[string]string{"service": "app", "route": "/" + strings.Repeat("x", 128)}},
		{"invalid placeholder", domain.RequestDurationMS, map[string]string{"service": "app", "route": "/orders/{123}"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := domain.NewSeriesKey(tt.metric, tt.labels); err == nil {
				t.Fatal("accepted invalid series")
			}
		})
	}
}

func TestEventMinute(t *testing.T) {
	end := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	k := series(t, "app", "/")
	for _, tt := range []struct{ event, want time.Time }{
		{end.Add(-time.Nanosecond), end.Add(-time.Minute)},
		{end, end},
		{end.In(time.FixedZone("UTC+3", 3*60*60)), end},
	} {
		s := domain.Sample{Series: k, Timestamp: tt.event}
		if got := s.Window(); got != (domain.WindowKey{Series: k, Start: tt.want}) {
			t.Errorf("Window(%v) = %v, want UTC minute %v", tt.event, got, tt.want)
		}
	}
}

func FuzzSeriesKey(f *testing.F) {
	f.Add("checkout", "/orders/{id}", "checkout", "/orders")
	f.Add("app", "/", "application", "/")
	f.Add("a", "/b", "a", "/b")
	f.Fuzz(func(t *testing.T, service, route, otherService, otherRoute string) {
		a, err := domain.NewSeriesKey(domain.RequestDurationMS, map[string]string{"route": route, "service": service})
		if err != nil {
			return
		}
		if a.Name() != domain.RequestDurationMS || a.Service() != service || a.Route() != route || a != series(t, service, route) {
			t.Fatal("key lost or changed a label")
		}
		b, err := domain.NewSeriesKey(domain.RequestDurationMS, map[string]string{"service": otherService, "route": otherRoute})
		if err == nil && (a == b) != (service == otherService && route == otherRoute) {
			t.Fatal("key equality disagrees with label equality")
		}
	})
}
