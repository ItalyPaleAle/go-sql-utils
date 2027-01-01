package instrument

import (
	"bytes"
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type testHandler struct {
	mu      sync.Mutex
	level   slog.Level
	records []slog.Record
}

func (h *testHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= h.level
}

func (h *testHandler) Handle(_ context.Context, record slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, record.Clone())
	return nil
}

func (h *testHandler) WithAttrs([]slog.Attr) slog.Handler {
	return h
}

func (h *testHandler) WithGroup(string) slog.Handler {
	return h
}

func recordSpans(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	previous := otel.GetTracerProvider()

	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(provider)

	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
	})

	return recorder
}

func readSpanAttr(span sdktrace.ReadOnlySpan, key string) (string, bool) {
	for _, attr := range span.Attributes() {
		if string(attr.Key) == key {
			return attr.Value.AsString(), true
		}
	}
	return "", false
}

func readRecordAttr(record slog.Record, key string) (slog.Value, bool) {
	var value slog.Value
	found := false
	record.Attrs(func(attr slog.Attr) bool {
		if attr.Key == key {
			value = attr.Value
			found = true
		}
		return true
	})

	return value, found
}

func TestNilOptionsUseZeroValueDefaults(t *testing.T) {
	var opts *Options
	assert.Equal(t, "sqlite", opts.SystemName("sqlite"))
	assert.Nil(t, opts.Logger())
	assert.False(t, opts.QueryLoggingEnabled())
	assert.False(t, opts.QueryParametersIncluded())
	assert.Zero(t, opts.SlowQueryThreshold())
}

func TestNonPositiveSlowThresholdIsDisabled(t *testing.T) {
	assert.Zero(t, (&Options{SlowThreshold: -time.Second}).SlowQueryThreshold())
}

func TestInstrumentationSnapshotsOptions(t *testing.T) {
	recorder := recordSpans(t)
	firstHandler := &testHandler{level: slog.LevelDebug}
	secondHandler := &testHandler{level: slog.LevelDebug}
	opts := &Options{
		System:            "custom-db",
		Log:               slog.New(firstHandler),
		QueryLog:          true,
		IncludeParameters: true,
	}
	instrumentation := NewInstrumentation("fallback", opts)

	// Mutating the source after construction must not affect active calls
	opts.System = "mutated"
	opts.Log = slog.New(secondHandler)
	opts.QueryLog = false
	opts.IncludeParameters = false

	ctx, span := instrumentation.StartQuerySpan(t.Context(), "query", "SELECT $1", []QueryParameter{{Name: "1", Value: "value"}})
	EndSpan(span, nil)
	instrumentation.EmitQueryLogWithParameters(ctx, "query", "SELECT $1", []QueryParameter{{Name: "1", Value: "value"}}, time.Millisecond, nil)

	ended := recorder.Ended()
	require.Len(t, ended, 1)
	assert.Equal(t, "custom-db.query", ended[0].Name())

	system, ok := readSpanAttr(ended[0], "db.system.name")
	require.True(t, ok)
	assert.Equal(t, "custom-db", system)

	query, ok := readSpanAttr(ended[0], "db.query.text")
	require.True(t, ok)
	assert.Equal(t, "SELECT $1", query)
	parameter, ok := readSpanAttr(ended[0], "db.query.parameter.1")
	require.True(t, ok)
	assert.Equal(t, "value", parameter)
	require.Len(t, firstHandler.records, 1)
	assert.Empty(t, secondHandler.records)
}

func TestQueryLogNormalizesWhitespaceAndIncludesCallSource(t *testing.T) {
	handler := &testHandler{level: slog.LevelDebug}
	instrumentation := NewInstrumentation("sqlite", &Options{
		Log:      slog.New(handler),
		QueryLog: true,
	})

	ctx, span := instrumentation.StartSpan(t.Context(), "query", "\n\t SELECT  id\nFROM\titems  ")
	EndSpan(span, nil)
	instrumentation.EmitQueryLog(ctx, "query", "\n\t SELECT  id\nFROM\titems  ", time.Millisecond, nil)

	require.Len(t, handler.records, 1)
	query, ok := readRecordAttr(handler.records[0], "db.query.text")
	require.True(t, ok)
	assert.Equal(t, "SELECT id FROM items", query.String())
	file, ok := readRecordAttr(handler.records[0], "code.file.path")
	require.True(t, ok)
	assert.Equal(t, "instrument_test.go", file.String())
	line, ok := readRecordAttr(handler.records[0], "code.line.number")
	require.True(t, ok)
	assert.Positive(t, line.Int64())
}

func TestSlowWarningOmitsQueryTextWhenDebugIsDisabled(t *testing.T) {
	handler := &testHandler{level: slog.LevelInfo}
	instrumentation := NewInstrumentation("sqlite", &Options{
		Log:           slog.New(handler),
		QueryLog:      true,
		SlowThreshold: time.Millisecond,
	})

	instrumentation.EmitQueryLog(t.Context(), "query", "SELECT inline_secret", time.Second, nil)
	require.Len(t, handler.records, 1)
	assert.Equal(t, slog.LevelWarn, handler.records[0].Level)

	hasQueryText := false
	handler.records[0].Attrs(func(attr slog.Attr) bool {
		hasQueryText = hasQueryText || attr.Key == "db.query.text"
		return true
	})
	assert.False(t, hasQueryText)
}

func TestSlowWarningOmitsQueryParametersWhenDebugIsDisabled(t *testing.T) {
	recorder := recordSpans(t)
	handler := &testHandler{level: slog.LevelInfo}
	instrumentation := NewInstrumentation("sqlite", &Options{
		Log:               slog.New(handler),
		QueryLog:          true,
		IncludeParameters: true,
		SlowThreshold:     time.Millisecond,
	})
	parameters := []QueryParameter{{Name: "account_id", Value: "secret-value"}}

	ctx, span := instrumentation.StartQuerySpan(t.Context(), "query", "SELECT  id\nFROM accounts WHERE id = ?", parameters)
	EndSpan(span, nil)
	instrumentation.EmitQueryLogWithParameters(ctx, "query", "SELECT  id\nFROM accounts WHERE id = ?", parameters, time.Second, nil)

	require.Len(t, handler.records, 1)
	_, queryOK := readRecordAttr(handler.records[0], "db.query.text")
	assert.False(t, queryOK)
	_, parameterOK := readRecordAttr(handler.records[0], "db.query.parameter.account_id")
	assert.False(t, parameterOK)

	ended := recorder.Ended()
	require.Len(t, ended, 1)
	spanParameter, ok := readSpanAttr(ended[0], "db.query.parameter.account_id")
	require.True(t, ok)
	assert.Equal(t, "secret-value", spanParameter)
}

type testSQLStateError struct{}

func (*testSQLStateError) Error() string    { return "invalid input: secret-value" }
func (*testSQLStateError) SQLState() string { return "22P02" }

type testCodeError struct{}

func (*testCodeError) Error() string { return "no such column: secret-value" }
func (*testCodeError) Code() int     { return 1 }

func TestQueryError(t *testing.T) {
	const omitted = " (message omitted because it may contain query parameters)"

	tests := []struct {
		name     string
		err      error
		expected string
	}{
		{name: "SQLSTATE", err: &testSQLStateError{}, expected: "*instrument.testSQLStateError (SQLSTATE 22P02)"},
		{name: "wrapped SQLSTATE", err: fmt.Errorf("secret-value: %w", &testSQLStateError{}), expected: "*instrument.testSQLStateError (SQLSTATE 22P02)"},
		{name: "joined SQLSTATE", err: errors.Join(nil, &testSQLStateError{}), expected: "*instrument.testSQLStateError (SQLSTATE 22P02)"},
		{name: "result code", err: &testCodeError{}, expected: "*instrument.testCodeError (code 1)"},
		{name: "canceled", err: fmt.Errorf("secret-value: %w", context.Canceled), expected: "context canceled"},
		{name: "deadline exceeded", err: context.DeadlineExceeded, expected: "context deadline exceeded"},
		{name: "bad connection", err: driver.ErrBadConn, expected: "driver: bad connection"},
		{name: "other error", err: fmt.Errorf("failed to encode secret-value: %w", errors.New("no plan")), expected: "*fmt.wrapError" + omitted},
		{name: "joined errors", err: errors.Join(nil, errors.New("secret-value")), expected: "*errors.errorString" + omitted},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			excluded := NewInstrumentation("sqlite", nil)
			recorded := excluded.QueryError(tt.err)
			require.EqualError(t, recorded, tt.expected)

			// The original error must not be reachable from the one that is recorded
			require.NotErrorIs(t, recorded, tt.err)

			// Replacing an error again must not lose its description
			again := excluded.QueryError(recorded)
			require.EqualError(t, again, tt.expected)

			// The error is unchanged when parameters are included
			included := NewInstrumentation("sqlite", &Options{IncludeParameters: true})
			unchanged := included.QueryError(tt.err)
			assert.Equal(t, tt.err, unchanged)
		})
	}

	t.Run("nil", func(t *testing.T) {
		err := NewInstrumentation("sqlite", nil).QueryError(nil)
		require.NoError(t, err)
	})
}

func TestQueryErrorTextFollowsParameterPolicy(t *testing.T) {
	queryErr := errors.New("cannot encode secret-value")

	// Collects everything that is recorded in the span and in the logs for a failed query
	record := func(t *testing.T, includeParameters bool) (sdktrace.ReadOnlySpan, string) {
		t.Helper()

		recorder := recordSpans(t)
		var logs bytes.Buffer
		instrumentation := NewInstrumentation("sqlite", &Options{
			Log:               slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
			QueryLog:          true,
			IncludeParameters: includeParameters,
		})

		ctx, span := instrumentation.StartQuerySpan(t.Context(), "query", "SELECT $1", nil)
		instrumentation.EndQuerySpan(span, queryErr)
		instrumentation.EmitQueryLogWithParameters(ctx, "query", "SELECT $1", nil, time.Millisecond, queryErr)

		ended := recorder.Ended()
		require.Len(t, ended, 1)
		require.Len(t, ended[0].Events(), 1)
		return ended[0], logs.String()
	}

	t.Run("omitted by default", func(t *testing.T) {
		span, logs := record(t, false)
		assert.NotContains(t, span.Status().Description, "secret-value")
		assert.NotContains(t, fmt.Sprint(span.Events()[0].Attributes), "secret-value")
		assert.NotContains(t, logs, "secret-value")
		assert.Contains(t, logs, "*errors.errorString")
	})

	t.Run("included with parameters", func(t *testing.T) {
		span, logs := record(t, true)
		assert.Equal(t, queryErr.Error(), span.Status().Description)
		assert.Contains(t, fmt.Sprint(span.Events()[0].Attributes), "secret-value")
		assert.Contains(t, logs, "secret-value")
	})
}
