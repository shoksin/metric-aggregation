package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/shoksin/metric-aggregation/internal/domain"
)

const minuteLayout = "2006-01-02T15:04:00Z"

var timestampPattern = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-5][0-9](\.[0-9]{1,9})?Z$`)

func decodeBatch(body []byte, runBatch bool) (string, []domain.Sample, error) {
	if !utf8.Valid(body) {
		return "", nil, errors.New("batch must be UTF-8")
	}
	var id string
	var points []json.RawMessage
	if err := decodeObject(body, map[string]any{"batch_id": &id, "samples": &points}); err != nil {
		return "", nil, err
	}
	if len(points) < 1 || len(points) > domain.MaxBatchSize {
		return "", nil, fmt.Errorf("samples must contain 1 to %d entries", domain.MaxBatchSize)
	}
	samples := make([]domain.Sample, len(points))
	for i, point := range points {
		sample, err := decodeSample(point, runBatch)
		if err != nil {
			return "", nil, fmt.Errorf("sample %d: %w", i, err)
		}
		samples[i] = sample
	}
	return id, samples, nil
}

func decodeSample(point []byte, runBatch bool) (domain.Sample, error) {
	var name, timestamp string
	var labels, value, status json.RawMessage
	var optional map[string]any
	if runBatch {
		optional = map[string]any{"http_status": &status}
	}
	if err := decodeFields(point, map[string]any{
		"name": &name, "labels": &labels, "timestamp": &timestamp, "value": &value,
	}, optional); err != nil {
		return domain.Sample{}, err
	}
	var service, route string
	if err := decodeObject(labels, map[string]any{"service": &service, "route": &route}); err != nil {
		return domain.Sample{}, err
	}
	series, err := domain.NewSeriesKey(name, map[string]string{"service": service, "route": route})
	if err != nil {
		return domain.Sample{}, err
	}
	if !timestampPattern.MatchString(timestamp) {
		return domain.Sample{}, errors.New("timestamp must be an RFC 3339 UTC timestamp")
	}
	eventTime, err := time.Parse(time.RFC3339Nano, timestamp)
	if err != nil {
		return domain.Sample{}, err
	}
	duration, err := decodeInteger(value)
	if err != nil {
		return domain.Sample{}, err
	}
	sample := domain.Sample{Series: series, Timestamp: eventTime, Value: duration}
	if status != nil {
		code, err := decodeInteger(status)
		parsed, valid := domain.ParseHTTPStatus(code)
		if err != nil || !valid {
			return domain.Sample{}, errors.New("http_status must be 0 or an integer from 100 to 599")
		}
		sample.Status = parsed
	}
	return sample, nil
}

func decodeObject(raw []byte, fields map[string]any) error {
	return decodeFields(raw, fields, nil)
}

// Field names are exact. The decoder consumes each member at most once.
func decodeFields(raw []byte, fields, optional map[string]any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	if open, err := dec.Token(); err != nil || open != json.Delim('{') {
		return errors.New("expected JSON object")
	}
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return err
		}
		name := key.(string) // the decoder is reading an object member name
		target, ok := fields[name]
		if !ok {
			target, ok = optional[name]
		}
		if !ok {
			return fmt.Errorf("unknown or repeated field %q", name)
		}
		if err := dec.Decode(target); err != nil {
			return err
		}
		delete(fields, name)
		delete(optional, name)
	}
	if _, err := dec.Token(); err != nil {
		return err
	}
	if len(fields) != 0 {
		return errors.New("missing required fields")
	}
	if _, err := dec.Token(); err != io.EOF {
		return errors.New("unexpected content after JSON object")
	}
	return nil
}

// JSON Schema integers include integral values written with a decimal point
// or exponent. Normalize those without rounding through a float64.
func decodeInteger(raw json.RawMessage) (int64, error) {
	invalid := errors.New("value must be an integer in the supported range")
	literal := strings.TrimSpace(string(raw))
	negative := strings.HasPrefix(literal, "-")
	unsigned := strings.TrimPrefix(literal, "-")
	if len(unsigned) == 0 || unsigned[0] < '0' || unsigned[0] > '9' {
		return 0, invalid
	}
	if value, err := strconv.ParseInt(literal, 10, 64); err == nil {
		return value, nil
	}

	mantissa, exponent := unsigned, ""
	if i := strings.IndexAny(unsigned, "eE"); i >= 0 {
		mantissa, exponent = unsigned[:i], unsigned[i+1:]
	}
	whole, fraction, _ := strings.Cut(mantissa, ".")
	digits := strings.TrimLeft(whole+fraction, "0")
	if digits == "" {
		return 0, nil
	}
	significant := strings.TrimRight(digits, "0")
	scale := len(digits) - len(significant) - len(fraction)
	if exponent != "" {
		shift, err := strconv.Atoi(exponent)
		if err != nil || shift < -len(mantissa) || shift > len(mantissa)+19 {
			return 0, invalid
		}
		scale += shift
	}
	if scale < 0 || len(significant)+scale > 19 {
		return 0, invalid
	}
	normalized := significant + strings.Repeat("0", scale)
	if negative {
		normalized = "-" + normalized
	}
	return strconv.ParseInt(normalized, 10, 64)
}

type windowsQuery struct {
	series   domain.SeriesKey
	from, to time.Time
}

func parseWindowsQuery(query string) (windowsQuery, error) {
	params, err := url.ParseQuery(query)
	if err != nil || len(params) != 5 {
		return windowsQuery{}, errors.New("expected name, service, route, from and to")
	}
	for _, key := range []string{"name", "service", "route", "from", "to"} {
		if len(params[key]) != 1 {
			return windowsQuery{}, fmt.Errorf("expected one %s parameter", key)
		}
	}
	series, err := domain.NewSeriesKey(params.Get("name"), map[string]string{
		"service": params.Get("service"),
		"route":   params.Get("route"),
	})
	if err != nil {
		return windowsQuery{}, err
	}

	from, err := parseMinute(params.Get("from"))
	if err != nil {
		return windowsQuery{}, err
	}
	to, err := parseMinute(params.Get("to"))
	if err != nil {
		return windowsQuery{}, err
	}
	return windowsQuery{series: series, from: from, to: to}, nil
}

func parseMinute(value string) (time.Time, error) {
	at, err := time.Parse(minuteLayout, value)
	if err != nil || at.Format(minuteLayout) != value {
		return time.Time{}, errors.New("query times must use YYYY-MM-DDTHH:MM:00Z")
	}
	return at, nil
}
