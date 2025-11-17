package observability

import (
	"context"
	"testing"
	"time"

	"github.com/mgolfam/go.tools/pkg/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTenantRegistration(t *testing.T) {
	til := NewTenantIsolationLayer()

	quota := TenantQuota{
		MaxMetricsPerSecond: 1000,
		MaxLogsPerSecond:    1000,
		MaxTracesPerSecond:  100,
		MaxBytesPerSecond:   1000000,
		MaxCardinality:      10000,
	}

	err := til.RegisterTenant("tenant-1", quota)
	require.NoError(t, err)

	// Try to register same tenant again
	err = til.RegisterTenant("tenant-1", quota)
	assert.Error(t, err)
}

func TestTenantCollect(t *testing.T) {
	til := NewTenantIsolationLayer()

	quota := TenantQuota{
		MaxMetricsPerSecond: 1000,
		MaxLogsPerSecond:    1000,
		MaxTracesPerSecond:  100,
		MaxBytesPerSecond:   1000000,
		MaxCardinality:      10000,
	}

	err := til.RegisterTenant("tenant-1", quota)
	require.NoError(t, err)

	metric := &common.Metric{
		Name:      "test.metric",
		Value:     42.0,
		Timestamp: time.Now(),
		Type:      common.MetricCounter,
	}

	ctx := context.Background()
	err = til.Collect(ctx, "tenant-1", metric)
	assert.NoError(t, err)

	stats, err := til.GetTenantStats("tenant-1")
	require.NoError(t, err)
	assert.Equal(t, int64(1), stats.TotalMetrics)
}

func TestTenantIsolation(t *testing.T) {
	til := NewTenantIsolationLayer()

	quota := TenantQuota{
		MaxMetricsPerSecond: 1000,
		MaxLogsPerSecond:    1000,
		MaxTracesPerSecond:  100,
		MaxBytesPerSecond:   1000000,
		MaxCardinality:      10000,
	}

	// Register multiple tenants
	err := til.RegisterTenant("tenant-1", quota)
	require.NoError(t, err)

	err = til.RegisterTenant("tenant-2", quota)
	require.NoError(t, err)

	ctx := context.Background()

	// Collect data for tenant-1
	for i := 0; i < 10; i++ {
		metric := &common.Metric{
			Name:      "test.metric",
			Value:     float64(i),
			Timestamp: time.Now(),
			Type:      common.MetricCounter,
		}
		_ = til.Collect(ctx, "tenant-1", metric)
	}

	// Collect data for tenant-2
	for i := 0; i < 5; i++ {
		metric := &common.Metric{
			Name:      "test.metric",
			Value:     float64(i),
			Timestamp: time.Now(),
			Type:      common.MetricCounter,
		}
		_ = til.Collect(ctx, "tenant-2", metric)
	}

	// Verify isolation
	stats1, err := til.GetTenantStats("tenant-1")
	require.NoError(t, err)
	assert.Equal(t, int64(10), stats1.TotalMetrics)

	stats2, err := til.GetTenantStats("tenant-2")
	require.NoError(t, err)
	assert.Equal(t, int64(5), stats2.TotalMetrics)
}

func TestRateLimiter(t *testing.T) {
	rl := &RateLimiter{
		tokens:     10,
		maxTokens:  10,
		refillRate: 1,
	}

	// Should allow up to max tokens
	for i := 0; i < 10; i++ {
		assert.True(t, rl.Allow())
	}

	// Should deny when out of tokens
	assert.False(t, rl.Allow())
}

func TestRealTimeDashboard(t *testing.T) {
	dashboard := NewRealTimeDashboard()

	labels := map[string]string{"route": "LAX-JFK"}

	dashboard.UpdateMetric("bookings.rate", 100.0, labels)

	metric, err := dashboard.GetMetric("bookings.rate")
	require.NoError(t, err)
	assert.Equal(t, "bookings.rate", metric.Name)
	assert.Equal(t, 100.0, metric.Value)
	assert.Equal(t, labels, metric.Labels)
}

func TestRealTimeDashboardTimeSeries(t *testing.T) {
	dashboard := NewRealTimeDashboard()

	// Update metric multiple times
	for i := 0; i < 10; i++ {
		dashboard.UpdateMetric("test.metric", float64(i), nil)
	}

	ts, err := dashboard.GetTimeSeries("test.metric")
	require.NoError(t, err)
	assert.Len(t, ts.Values, 10)
	assert.Len(t, ts.Timestamps, 10)
}

func TestAnomalyDetector(t *testing.T) {
	detector := NewAnomalyDetector(3.0) // 3 standard deviations

	// Build baseline with normal values
	for i := 0; i < 100; i++ {
		detector.UpdateBaseline("bookings.rate", 100.0+float64(i%10))
	}

	// Normal value should not be anomalous
	isAnomaly, _ := detector.DetectAnomaly("bookings.rate", 105.0)
	assert.False(t, isAnomaly)

	// Extreme value should be anomalous
	isAnomaly, zScore := detector.DetectAnomaly("bookings.rate", 1000.0)
	assert.True(t, isAnomaly)
	assert.Greater(t, zScore, 3.0)
}

func TestAnomalyDetectorBaseline(t *testing.T) {
	detector := NewAnomalyDetector(2.0)

	values := []float64{10, 12, 11, 13, 10, 12, 11, 13}

	// Build baseline
	for _, v := range values {
		detector.UpdateBaseline("test.metric", v)
	}

	// Value within range
	isAnomaly, _ := detector.DetectAnomaly("test.metric", 11.5)
	assert.False(t, isAnomaly)

	// Value outside range
	isAnomaly, zScore := detector.DetectAnomaly("test.metric", 50.0)
	assert.True(t, isAnomaly)
	assert.Greater(t, zScore, 2.0)
}

func TestAnomalyDetectorNewMetric(t *testing.T) {
	detector := NewAnomalyDetector(3.0)

	// No baseline exists
	isAnomaly, zScore := detector.DetectAnomaly("new.metric", 100.0)
	assert.False(t, isAnomaly)
	assert.Equal(t, 0.0, zScore)

	// Add first value
	detector.UpdateBaseline("new.metric", 100.0)

	// Still no anomaly with single value
	isAnomaly, _ = detector.DetectAnomaly("new.metric", 105.0)
	assert.False(t, isAnomaly)
}
