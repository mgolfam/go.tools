package tracing

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestDistributedTracer(t *testing.T) {
	tracer := NewDistributedTracer()

	span := &Span{
		TraceID:     "trace-123",
		SpanID:      "span-456",
		Name:        "test-span",
		ServiceName: "test-service",
		StartTime:   time.Now(),
		EndTime:     time.Now().Add(100 * time.Millisecond),
		Duration:    100 * time.Millisecond,
		Region:      "us-east-1",
	}

	tracer.RecordSpan(span)

	trace, err := tracer.GetTrace("trace-123")
	assert.NoError(t, err)
	assert.NotNil(t, trace)
	assert.Len(t, trace.Spans, 1)
}

func TestLatencyHeatmap(t *testing.T) {
	heatmap := NewLatencyHeatmap()

	heatmap.Record("us-east-1", 100*time.Millisecond)
	heatmap.Record("us-west-1", 200*time.Millisecond)

	data := heatmap.GetHeatmap()
	assert.Len(t, data, 2)
	assert.NotNil(t, data["us-east-1"])
	assert.NotNil(t, data["us-west-1"])
}

func TestN1Detector(t *testing.T) {
	detector := NewN1Detector()

	span := &Span{
		SpanID:       "span-1",
		ParentSpanID: "parent-1",
	}

	// Should not detect initially
	detected := detector.AnalyzeSpan(span)
	assert.False(t, detected)

	// After many queries, should detect
	for i := 0; i < 15; i++ {
		detector.AnalyzeSpan(span)
	}

	detected = detector.AnalyzeSpan(span)
	assert.True(t, detected)
}

func TestTraceDrivenLoadBalancer(t *testing.T) {
	lb := NewTraceDrivenLoadBalancer()

	lb.UpdateLatency("service-1", 100*time.Millisecond)
	lb.UpdateLatency("service-2", 50*time.Millisecond)

	selected := lb.SelectService([]string{"service-1", "service-2"})
	assert.Equal(t, "service-2", selected)
}

func TestTraceAwareCircuitBreaker(t *testing.T) {
	cb := NewTraceAwareCircuitBreaker(3, time.Second)

	assert.True(t, cb.AllowRequest())

	// Record failures
	cb.RecordTrace(false)
	cb.RecordTrace(false)
	cb.RecordTrace(false)

	// Should open circuit
	assert.False(t, cb.AllowRequest())
}
