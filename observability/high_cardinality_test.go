package observability

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/mgolfam/go.tools/pkg/common"
	"github.com/stretchr/testify/assert"
)

func TestCardinalityLimiter(t *testing.T) {
	limiter := NewCardinalityLimiter(100, EvictLRU)

	metric := &common.Metric{
		Name:      "test.metric",
		Value:     42.0,
		Labels:    map[string]string{"env": "prod"},
		Timestamp: time.Now(),
		Type:      common.MetricCounter,
	}

	allowed, err := limiter.CheckAndRegister(metric)
	assert.True(t, allowed)
	assert.NoError(t, err)
	assert.Equal(t, int64(1), limiter.GetCardinality())

	// Same metric should be allowed
	allowed, err = limiter.CheckAndRegister(metric)
	assert.True(t, allowed)
	assert.NoError(t, err)
	assert.Equal(t, int64(1), limiter.GetCardinality())
}

func TestCardinalityLimiterMaxLimit(t *testing.T) {
	limiter := NewCardinalityLimiter(10, EvictLRU)

	// Add metrics up to limit
	for i := 0; i < 15; i++ {
		metric := &common.Metric{
			Name:      fmt.Sprintf("test.metric.%d", i),
			Value:     float64(i),
			Labels:    map[string]string{"id": fmt.Sprintf("%d", i)},
			Timestamp: time.Now(),
			Type:      common.MetricCounter,
		}

		allowed, _ := limiter.CheckAndRegister(metric)
		if i < 10 {
			assert.True(t, allowed)
		}
	}

	// Should have evicted some to stay at limit
	assert.LessOrEqual(t, limiter.GetCardinality(), int64(10))
}

func TestCardinalityLimiterEviction(t *testing.T) {
	limiter := NewCardinalityLimiter(5, EvictLFU)

	metrics := make([]*common.Metric, 10)
	for i := 0; i < 10; i++ {
		metrics[i] = &common.Metric{
			Name:      fmt.Sprintf("test.metric.%d", i),
			Value:     float64(i),
			Labels:    map[string]string{"id": fmt.Sprintf("%d", i)},
			Timestamp: time.Now(),
			Type:      common.MetricCounter,
		}
	}

	// Register first 5
	for i := 0; i < 5; i++ {
		allowed, err := limiter.CheckAndRegister(metrics[i])
		assert.True(t, allowed)
		assert.NoError(t, err)
	}

	// Access first metric multiple times
	for i := 0; i < 10; i++ {
		limiter.CheckAndRegister(metrics[0])
	}

	// Add more metrics, should evict least frequently used
	for i := 5; i < 10; i++ {
		limiter.CheckAndRegister(metrics[i])
	}

	assert.LessOrEqual(t, limiter.GetCardinality(), int64(5))
}

type mockMetricProcessor struct {
	processed []*common.Metric
	mu        sync.Mutex
}

func (m *mockMetricProcessor) Process(ctx context.Context, metric *common.Metric) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.processed = append(m.processed, metric)
	return nil
}

func TestHighThroughputIngester(t *testing.T) {
	config := IngesterConfig{
		Workers:             4,
		BufferSizePerWorker: 1000,
		MaxCardinality:      10000,
		CardinalityStrategy: EvictLRU,
	}

	ingester := NewHighThroughputIngester(config)
	processor := &mockMetricProcessor{}
	ingester.AddProcessor(processor)

	ingester.Start()
	defer ingester.Stop(context.Background())

	// Ingest metrics
	for i := 0; i < 100; i++ {
		metric := &common.Metric{
			Name:      "test.metric",
			Value:     float64(i),
			Labels:    map[string]string{"id": fmt.Sprintf("%d", i%10)},
			Timestamp: time.Now(),
			Type:      common.MetricCounter,
		}

		err := ingester.Ingest(metric)
		assert.NoError(t, err)
	}

	// Wait for processing
	time.Sleep(200 * time.Millisecond)

	stats := ingester.GetStats()
	assert.Equal(t, int64(100), stats.TotalReceived)
	assert.Greater(t, stats.TotalProcessed, int64(0))
}

func TestHighThroughputIngesterConcurrency(t *testing.T) {
	config := IngesterConfig{
		Workers:             8,
		BufferSizePerWorker: 10000,
		MaxCardinality:      100000,
		CardinalityStrategy: EvictLRU,
	}

	ingester := NewHighThroughputIngester(config)
	processor := &mockMetricProcessor{}
	ingester.AddProcessor(processor)

	ingester.Start()
	defer ingester.Stop(context.Background())

	var wg sync.WaitGroup
	numGoroutines := 100
	metricsPerGoroutine := 1000

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < metricsPerGoroutine; j++ {
				metric := &common.Metric{
					Name:      fmt.Sprintf("test.metric.%d", id),
					Value:     float64(j),
					Labels:    map[string]string{"goroutine": fmt.Sprintf("%d", id)},
					Timestamp: time.Now(),
					Type:      common.MetricCounter,
				}
				_ = ingester.Ingest(metric)
			}
		}(i)
	}

	wg.Wait()
	time.Sleep(500 * time.Millisecond)

	stats := ingester.GetStats()
	expectedTotal := int64(numGoroutines * metricsPerGoroutine)
	assert.Equal(t, expectedTotal, stats.TotalReceived)
	assert.Greater(t, stats.TotalProcessed, int64(0))
}

func TestHighThroughputIngesterCardinality(t *testing.T) {
	config := IngesterConfig{
		Workers:             4,
		BufferSizePerWorker: 1000,
		MaxCardinality:      100,
		CardinalityStrategy: EvictLRU,
	}

	ingester := NewHighThroughputIngester(config)
	processor := &mockMetricProcessor{}
	ingester.AddProcessor(processor)

	ingester.Start()
	defer ingester.Stop(context.Background())

	// Ingest metrics with high cardinality
	for i := 0; i < 200; i++ {
		metric := &common.Metric{
			Name:      fmt.Sprintf("test.metric.%d", i),
			Value:     float64(i),
			Labels:    map[string]string{"unique": fmt.Sprintf("%d", i)},
			Timestamp: time.Now(),
			Type:      common.MetricCounter,
		}

		err := ingester.Ingest(metric)
		assert.NoError(t, err)
	}

	time.Sleep(200 * time.Millisecond)

	stats := ingester.GetStats()
	assert.Equal(t, int64(200), stats.TotalReceived)
	assert.Greater(t, stats.CardinalityHits, int64(0))
}

func BenchmarkHighThroughputIngester(b *testing.B) {
	config := IngesterConfig{
		Workers:             16,
		BufferSizePerWorker: 100000,
		MaxCardinality:      1000000,
		CardinalityStrategy: EvictLRU,
	}

	ingester := NewHighThroughputIngester(config)
	processor := &mockMetricProcessor{}
	ingester.AddProcessor(processor)

	ingester.Start()
	defer ingester.Stop(context.Background())

	metric := &common.Metric{
		Name:      "benchmark.metric",
		Value:     42.0,
		Labels:    map[string]string{"env": "test"},
		Timestamp: time.Now(),
		Type:      common.MetricCounter,
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = ingester.Ingest(metric)
		}
	})
}

func BenchmarkCardinalityLimiter(b *testing.B) {
	limiter := NewCardinalityLimiter(1000000, EvictLRU)

	metric := &common.Metric{
		Name:      "benchmark.metric",
		Value:     42.0,
		Labels:    map[string]string{"env": "test"},
		Timestamp: time.Now(),
		Type:      common.MetricCounter,
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = limiter.CheckAndRegister(metric)
		}
	})
}
