package observability

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/mgolfam/go.tools/pkg/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockCollector struct {
	collected []common.TelemetryData
	mu        sync.Mutex
}

func (m *mockCollector) Collect(ctx context.Context, data common.TelemetryData) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.collected = append(m.collected, data)
	return nil
}

func (m *mockCollector) Flush(ctx context.Context) error {
	return nil
}

func (m *mockCollector) Close() error {
	return nil
}

type mockProcessor struct{}

func (m *mockProcessor) Process(ctx context.Context, data common.TelemetryData) (common.TelemetryData, error) {
	return data, nil
}

type mockExporter struct {
	exported [][]common.TelemetryData
	mu       sync.Mutex
}

func (m *mockExporter) Export(ctx context.Context, data []common.TelemetryData) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.exported = append(m.exported, data)
	return nil
}

func (m *mockExporter) Close() error {
	return nil
}

func TestNewPlatform(t *testing.T) {
	config := PlatformConfig{
		BufferSize:    1000,
		FlushInterval: 100 * time.Millisecond,
		MaxBatchSize:  100,
	}

	platform := NewPlatform(config)
	assert.NotNil(t, platform)

	stats := platform.GetStats()
	assert.Equal(t, 1000, stats.BufferSize)
	assert.Equal(t, 0, stats.BufferUsed)
	assert.Equal(t, 0, stats.CollectorCount)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	err := platform.Shutdown(ctx)
	assert.NoError(t, err)
}

func TestPlatformRegistration(t *testing.T) {
	config := PlatformConfig{
		BufferSize:    1000,
		FlushInterval: 100 * time.Millisecond,
		MaxBatchSize:  100,
	}

	platform := NewPlatform(config)
	defer platform.Shutdown(context.Background())

	collector := &mockCollector{}
	processor := &mockProcessor{}
	exporter := &mockExporter{}

	platform.RegisterCollector(common.TelemetryMetric, collector)
	platform.RegisterProcessor(common.TelemetryMetric, processor)
	platform.RegisterExporter(common.TelemetryMetric, exporter)

	stats := platform.GetStats()
	assert.Equal(t, 1, stats.CollectorCount)
	assert.Equal(t, 1, stats.ProcessorCount)
	assert.Equal(t, 1, stats.ExporterCount)
}

func TestPlatformCollect(t *testing.T) {
	config := PlatformConfig{
		BufferSize:    1000,
		FlushInterval: 50 * time.Millisecond,
		MaxBatchSize:  100,
	}

	platform := NewPlatform(config)
	defer platform.Shutdown(context.Background())

	exporter := &mockExporter{}
	platform.RegisterExporter(common.TelemetryMetric, exporter)

	metric := &common.Metric{
		Name:      "test.metric",
		Value:     42.0,
		Timestamp: time.Now(),
		Type:      common.MetricCounter,
	}

	ctx := context.Background()
	err := platform.Collect(ctx, metric)
	require.NoError(t, err)

	// Wait for flush
	time.Sleep(200 * time.Millisecond)

	exporter.mu.Lock()
	defer exporter.mu.Unlock()
	assert.Greater(t, len(exporter.exported), 0)
}

func TestPlatformBatchFlush(t *testing.T) {
	config := PlatformConfig{
		BufferSize:    1000,
		FlushInterval: 1 * time.Second,
		MaxBatchSize:  10,
	}

	platform := NewPlatform(config)
	defer platform.Shutdown(context.Background())

	exporter := &mockExporter{}
	platform.RegisterExporter(common.TelemetryMetric, exporter)

	ctx := context.Background()

	// Send more than batch size
	for i := 0; i < 15; i++ {
		metric := &common.Metric{
			Name:      "test.metric",
			Value:     float64(i),
			Timestamp: time.Now(),
			Type:      common.MetricCounter,
		}
		err := platform.Collect(ctx, metric)
		require.NoError(t, err)
	}

	// Wait for batch flush
	time.Sleep(200 * time.Millisecond)

	exporter.mu.Lock()
	defer exporter.mu.Unlock()
	assert.Greater(t, len(exporter.exported), 0)
}

func TestPlatformConcurrency(t *testing.T) {
	config := PlatformConfig{
		BufferSize:    10000,
		FlushInterval: 100 * time.Millisecond,
		MaxBatchSize:  1000,
	}

	platform := NewPlatform(config)
	defer platform.Shutdown(context.Background())

	exporter := &mockExporter{}
	platform.RegisterExporter(common.TelemetryMetric, exporter)

	ctx := context.Background()
	var wg sync.WaitGroup

	// Concurrent writes
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				metric := &common.Metric{
					Name:      "test.metric",
					Value:     float64(id*10 + j),
					Timestamp: time.Now(),
					Type:      common.MetricCounter,
				}
				_ = platform.Collect(ctx, metric)
			}
		}(i)
	}

	wg.Wait()
	time.Sleep(300 * time.Millisecond)

	exporter.mu.Lock()
	defer exporter.mu.Unlock()

	totalExported := 0
	for _, batch := range exporter.exported {
		totalExported += len(batch)
	}
	assert.Greater(t, totalExported, 0)
}
