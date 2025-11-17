package observability

import (
	"context"
	"testing"
	"time"

	"github.com/mgolfam/go.tools/pkg/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRateSampling(t *testing.T) {
	config := SamplerConfig{
		Strategy: SamplingRate,
		Rate:     0.5,
	}

	sampler := NewAdaptiveSampler(config)

	sampled := 0
	total := 1000

	for i := 0; i < total; i++ {
		span := &common.Span{
			TraceID:   "trace-123",
			SpanID:    "span-456",
			Name:      "test.span",
			StartTime: time.Now(),
			EndTime:   time.Now().Add(10 * time.Millisecond),
		}

		result, err := sampler.ShouldSample(context.Background(), span)
		require.NoError(t, err)

		if result {
			sampled++
		}
	}

	// Should be approximately 50%
	assert.InDelta(t, total/2, sampled, float64(total)*0.1)
}

func TestReservoirSampling(t *testing.T) {
	config := SamplerConfig{
		Strategy:      SamplingReservoir,
		ReservoirSize: 100,
	}

	sampler := NewAdaptiveSampler(config)

	// Add more spans than reservoir size
	for i := 0; i < 1000; i++ {
		span := &common.Span{
			TraceID:   "trace-123",
			SpanID:    "span-456",
			Name:      "test.span",
			StartTime: time.Now(),
			EndTime:   time.Now().Add(10 * time.Millisecond),
		}

		_, err := sampler.ShouldSample(context.Background(), span)
		require.NoError(t, err)
	}

	stats := sampler.GetStats()
	assert.Equal(t, int64(1000), stats.TotalSpans)

	reservoir := sampler.GetReservoir()
	assert.LessOrEqual(t, len(reservoir), 100)
}

func TestTailSampling(t *testing.T) {
	config := SamplerConfig{
		Strategy:         SamplingTail,
		LatencyThreshold: 100 * time.Millisecond,
	}

	sampler := NewAdaptiveSampler(config)

	// Fast span - should not be sampled
	fastSpan := &common.Span{
		TraceID:   "trace-123",
		SpanID:    "span-456",
		Name:      "fast.span",
		StartTime: time.Now(),
		EndTime:   time.Now().Add(10 * time.Millisecond),
		Status:    common.SpanStatus{Code: common.StatusOK},
	}

	sampled, err := sampler.ShouldSample(context.Background(), fastSpan)
	require.NoError(t, err)
	assert.False(t, sampled)

	// Slow span - should be sampled
	slowSpan := &common.Span{
		TraceID:   "trace-789",
		SpanID:    "span-012",
		Name:      "slow.span",
		StartTime: time.Now(),
		EndTime:   time.Now().Add(200 * time.Millisecond),
		Status:    common.SpanStatus{Code: common.StatusOK},
	}

	sampled, err = sampler.ShouldSample(context.Background(), slowSpan)
	require.NoError(t, err)
	assert.True(t, sampled)

	// Error span - should be sampled
	errorSpan := &common.Span{
		TraceID:   "trace-345",
		SpanID:    "span-678",
		Name:      "error.span",
		StartTime: time.Now(),
		EndTime:   time.Now().Add(10 * time.Millisecond),
		Status:    common.SpanStatus{Code: common.StatusError},
	}

	sampled, err = sampler.ShouldSample(context.Background(), errorSpan)
	require.NoError(t, err)
	assert.True(t, sampled)
}

func TestErrorSampling(t *testing.T) {
	config := SamplerConfig{
		Strategy:      SamplingRate,
		Rate:          0.01, // Very low rate
		ErrorSampling: true,
	}

	sampler := NewAdaptiveSampler(config)

	// Error span should always be sampled
	errorSpan := &common.Span{
		TraceID:   "trace-123",
		SpanID:    "span-456",
		Name:      "error.span",
		StartTime: time.Now(),
		EndTime:   time.Now().Add(10 * time.Millisecond),
		Status:    common.SpanStatus{Code: common.StatusError},
	}

	for i := 0; i < 100; i++ {
		sampled, err := sampler.ShouldSample(context.Background(), errorSpan)
		require.NoError(t, err)
		assert.True(t, sampled)
	}

	stats := sampler.GetStats()
	assert.Equal(t, int64(100), stats.ErrorSpans)
}

func TestAdaptiveSampling(t *testing.T) {
	config := SamplerConfig{
		Strategy:  SamplingAdaptive,
		Rate:      0.5,
		TargetTPS: 100,
	}

	sampler := NewAdaptiveSampler(config)

	// Simulate varying load
	for i := 0; i < 1000; i++ {
		span := &common.Span{
			TraceID:   "trace-123",
			SpanID:    "span-456",
			Name:      "test.span",
			StartTime: time.Now(),
			EndTime:   time.Now().Add(10 * time.Millisecond),
		}

		_, err := sampler.ShouldSample(context.Background(), span)
		require.NoError(t, err)

		// Sleep occasionally to trigger rate adjustment
		if i%200 == 0 {
			time.Sleep(1100 * time.Millisecond)
		}
	}

	stats := sampler.GetStats()
	assert.Greater(t, stats.SampledSpans, int64(0))
}

func TestSamplerUpdateConfig(t *testing.T) {
	config := SamplerConfig{
		Strategy: SamplingRate,
		Rate:     0.5,
	}

	sampler := NewAdaptiveSampler(config)

	// Update config
	newConfig := SamplerConfig{
		Strategy: SamplingRate,
		Rate:     0.9,
	}

	err := sampler.UpdateConfig(newConfig)
	require.NoError(t, err)

	// Verify new rate is applied
	sampled := 0
	total := 1000

	for i := 0; i < total; i++ {
		span := &common.Span{
			TraceID:   "trace-123",
			SpanID:    "span-456",
			Name:      "test.span",
			StartTime: time.Now(),
			EndTime:   time.Now().Add(10 * time.Millisecond),
		}

		result, _ := sampler.ShouldSample(context.Background(), span)
		if result {
			sampled++
		}
	}

	// Should be approximately 90%
	assert.InDelta(t, 900, sampled, 100)
}

func TestHeadBasedSampler(t *testing.T) {
	sampler := NewHeadBasedSampler(0.5)

	sampled := 0
	total := 1000

	for i := 0; i < total; i++ {
		span := &common.Span{
			TraceID:   "trace-123",
			SpanID:    "span-456",
			Name:      "test.span",
			StartTime: time.Now(),
			EndTime:   time.Now().Add(10 * time.Millisecond),
		}

		result, err := sampler.ShouldSample(context.Background(), span)
		require.NoError(t, err)

		if result {
			sampled++
		}
	}

	// Should be approximately 50%
	assert.InDelta(t, total/2, sampled, float64(total)*0.1)

	stats := sampler.GetStats()
	assert.Equal(t, int64(total), stats.TotalSpans)
	assert.InDelta(t, int64(total/2), stats.SampledSpans, float64(total)*0.1)
}

func BenchmarkRateSampling(b *testing.B) {
	config := SamplerConfig{
		Strategy: SamplingRate,
		Rate:     0.1,
	}

	sampler := NewAdaptiveSampler(config)
	span := &common.Span{
		TraceID:   "trace-123",
		SpanID:    "span-456",
		Name:      "benchmark.span",
		StartTime: time.Now(),
		EndTime:   time.Now().Add(10 * time.Millisecond),
	}

	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = sampler.ShouldSample(ctx, span)
	}
}

func BenchmarkReservoirSampling(b *testing.B) {
	config := SamplerConfig{
		Strategy:      SamplingReservoir,
		ReservoirSize: 1000,
	}

	sampler := NewAdaptiveSampler(config)
	span := &common.Span{
		TraceID:   "trace-123",
		SpanID:    "span-456",
		Name:      "benchmark.span",
		StartTime: time.Now(),
		EndTime:   time.Now().Add(10 * time.Millisecond),
	}

	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = sampler.ShouldSample(ctx, span)
	}
}
