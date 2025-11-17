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

type mockCustomCollector struct {
	name string
	data []common.TelemetryData
}

func (m *mockCustomCollector) Start(ctx context.Context) error {
	return nil
}

func (m *mockCustomCollector) Stop(ctx context.Context) error {
	return nil
}

func (m *mockCustomCollector) Collect(ctx context.Context) ([]common.TelemetryData, error) {
	return m.data, nil
}

func (m *mockCustomCollector) Name() string {
	return m.name
}

type mockPipelineProcessor struct {
	name string
}

func (m *mockPipelineProcessor) Process(ctx context.Context, data []common.TelemetryData) ([]common.TelemetryData, error) {
	return data, nil
}

func (m *mockPipelineProcessor) Name() string {
	return m.name
}

type mockPipelineExporter struct {
	name     string
	exported [][]common.TelemetryData
	mu       sync.Mutex
}

func (m *mockPipelineExporter) Export(ctx context.Context, data []common.TelemetryData) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.exported = append(m.exported, data)
	return nil
}

func (m *mockPipelineExporter) Name() string {
	return m.name
}

func (m *mockPipelineExporter) Close() error {
	return nil
}

func TestNewOTelPipeline(t *testing.T) {
	config := OTelPipelineConfig{
		CollectionInterval: 100 * time.Millisecond,
		BatchSize:          100,
		BatchTimeout:       1 * time.Second,
		MaxQueueSize:       1000,
	}

	pipeline := NewOTelPipeline(config)
	assert.NotNil(t, pipeline)
	assert.NotNil(t, pipeline.batcher)
}

func TestOTelPipelineComponents(t *testing.T) {
	config := OTelPipelineConfig{
		CollectionInterval: 100 * time.Millisecond,
		BatchSize:          100,
		BatchTimeout:       1 * time.Second,
		MaxQueueSize:       1000,
	}

	pipeline := NewOTelPipeline(config)

	collector := &mockCustomCollector{name: "test-collector"}
	processor := &mockPipelineProcessor{name: "test-processor"}
	exporter := &mockPipelineExporter{name: "test-exporter"}

	pipeline.AddCollector(collector)
	pipeline.AddProcessor(processor)
	pipeline.AddExporter(exporter)

	assert.Len(t, pipeline.collectors, 1)
	assert.Len(t, pipeline.processors, 1)
	assert.Len(t, pipeline.exporters, 1)
}

func TestOTelPipelineCollectionAndExport(t *testing.T) {
	config := OTelPipelineConfig{
		CollectionInterval: 50 * time.Millisecond,
		BatchSize:          5,
		BatchTimeout:       100 * time.Millisecond,
		MaxQueueSize:       1000,
	}

	pipeline := NewOTelPipeline(config)

	metric := &common.Metric{
		Name:      "test.metric",
		Value:     42.0,
		Timestamp: time.Now(),
		Type:      common.MetricCounter,
	}

	collector := &mockCustomCollector{
		name: "test-collector",
		data: []common.TelemetryData{metric},
	}

	exporter := &mockPipelineExporter{name: "test-exporter"}

	pipeline.AddCollector(collector)
	pipeline.AddExporter(exporter)

	err := pipeline.Start(50 * time.Millisecond)
	require.NoError(t, err)

	time.Sleep(300 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	err = pipeline.Stop(ctx)
	require.NoError(t, err)

	exporter.mu.Lock()
	defer exporter.mu.Unlock()
	assert.Greater(t, len(exporter.exported), 0)
}

func TestBatcher(t *testing.T) {
	config := BatcherConfig{
		MaxBatchSize: 10,
		MaxWaitTime:  100 * time.Millisecond,
		MaxQueueSize: 100,
	}

	batcher := NewBatcher(config)

	metric := &common.Metric{
		Name:      "test.metric",
		Value:     42.0,
		Timestamp: time.Now(),
		Type:      common.MetricCounter,
	}

	// Add items
	for i := 0; i < 15; i++ {
		batcher.Add(metric)
	}

	ctx := context.Background()
	batch := batcher.GetBatch(ctx)

	assert.NotNil(t, batch)
	assert.LessOrEqual(t, len(batch), 15)
}

func TestBatcherTimeout(t *testing.T) {
	config := BatcherConfig{
		MaxBatchSize: 100,
		MaxWaitTime:  50 * time.Millisecond,
		MaxQueueSize: 1000,
	}

	batcher := NewBatcher(config)

	metric := &common.Metric{
		Name:      "test.metric",
		Value:     42.0,
		Timestamp: time.Now(),
		Type:      common.MetricCounter,
	}

	// Add a few items (less than batch size)
	for i := 0; i < 5; i++ {
		batcher.Add(metric)
	}

	ctx := context.Background()
	start := time.Now()
	batch := batcher.GetBatch(ctx)
	duration := time.Since(start)

	assert.NotNil(t, batch)
	assert.Len(t, batch, 5)
	assert.GreaterOrEqual(t, duration, 50*time.Millisecond)
}

func TestBatcherFlush(t *testing.T) {
	config := BatcherConfig{
		MaxBatchSize: 100,
		MaxWaitTime:  1 * time.Second,
		MaxQueueSize: 1000,
	}

	batcher := NewBatcher(config)

	metric := &common.Metric{
		Name:      "test.metric",
		Value:     42.0,
		Timestamp: time.Now(),
		Type:      common.MetricCounter,
	}

	// Add items
	for i := 0; i < 25; i++ {
		batcher.Add(metric)
	}

	batch := batcher.Flush()

	assert.NotNil(t, batch)
	assert.Len(t, batch, 25)
}

func TestBatcherConcurrency(t *testing.T) {
	config := BatcherConfig{
		MaxBatchSize: 100,
		MaxWaitTime:  100 * time.Millisecond,
		MaxQueueSize: 10000,
	}

	batcher := NewBatcher(config)

	var wg sync.WaitGroup

	// Concurrent adds
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			metric := &common.Metric{
				Name:      "test.metric",
				Value:     42.0,
				Timestamp: time.Now(),
				Type:      common.MetricCounter,
			}
			for j := 0; j < 100; j++ {
				batcher.Add(metric)
			}
		}()
	}

	wg.Wait()

	batch := batcher.Flush()
	assert.NotNil(t, batch)
	assert.Greater(t, len(batch), 0)
}
