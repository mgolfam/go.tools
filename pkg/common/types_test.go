package common

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestMetricType(t *testing.T) {
	now := time.Now()
	metric := &Metric{
		Name:      "test.metric",
		Value:     42.0,
		Labels:    map[string]string{"env": "prod"},
		Timestamp: now,
		Type:      MetricCounter,
	}

	assert.Equal(t, TelemetryMetric, metric.GetType())
	assert.Equal(t, now, metric.GetTimestamp())
}

func TestLogEntryType(t *testing.T) {
	now := time.Now()
	log := &LogEntry{
		Timestamp:   now,
		Level:       LogInfo,
		Message:     "test message",
		Fields:      map[string]interface{}{"key": "value"},
		TraceID:     "trace-123",
		ServiceName: "test-service",
	}

	assert.Equal(t, TelemetryLog, log.GetType())
	assert.Equal(t, now, log.GetTimestamp())
}

func TestSpanType(t *testing.T) {
	now := time.Now()
	span := &Span{
		TraceID:   "trace-123",
		SpanID:    "span-456",
		Name:      "test.span",
		StartTime: now,
		EndTime:   now.Add(time.Second),
		Attributes: map[string]interface{}{
			"http.method": "GET",
		},
		Status: SpanStatus{
			Code: StatusOK,
		},
	}

	assert.Equal(t, TelemetryTrace, span.GetType())
	assert.Equal(t, now, span.GetTimestamp())
}

func TestEventType(t *testing.T) {
	now := time.Now()
	event := &Event{
		ID:        "event-123",
		Type:      "user.login",
		Timestamp: now,
		Source:    "auth-service",
		Attributes: map[string]interface{}{
			"user_id": "user-456",
		},
		TraceID: "trace-789",
	}

	assert.Equal(t, TelemetryEvent, event.GetType())
	assert.Equal(t, now, event.GetTimestamp())
}

func TestProfileType(t *testing.T) {
	now := time.Now()
	profile := &Profile{
		Type:      ProfileCPU,
		Timestamp: now,
		Duration:  time.Minute,
		Data:      []byte("profile data"),
		Labels:    map[string]string{"service": "api"},
	}

	assert.Equal(t, TelemetryProfile, profile.GetType())
	assert.Equal(t, now, profile.GetTimestamp())
}

func TestMetricTypes(t *testing.T) {
	types := []MetricType{
		MetricCounter,
		MetricGauge,
		MetricHistogram,
		MetricSummary,
	}

	for _, mt := range types {
		assert.NotEmpty(t, string(mt))
	}
}

func TestLogLevels(t *testing.T) {
	levels := []LogLevel{
		LogDebug,
		LogInfo,
		LogWarn,
		LogError,
		LogFatal,
	}

	for _, level := range levels {
		assert.NotEmpty(t, string(level))
	}
}

func TestStatusCodes(t *testing.T) {
	assert.Equal(t, StatusCode(0), StatusUnset)
	assert.Equal(t, StatusCode(1), StatusOK)
	assert.Equal(t, StatusCode(2), StatusError)
}
