package observability

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/mgolfam/go.tools/pkg/common"
)

// Task 2: Build an end-to-end OpenTelemetry pipeline with custom collectors

// OTelPipeline represents an OpenTelemetry pipeline
type OTelPipeline struct {
	collectors []CustomCollector
	processors []PipelineProcessor
	exporters  []PipelineExporter
	batcher    *Batcher
	mu         sync.RWMutex
	ctx        context.Context
	cancel     context.CancelFunc
	wg         sync.WaitGroup
}

// CustomCollector is a custom collector interface for OTel
type CustomCollector interface {
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	Collect(ctx context.Context) ([]common.TelemetryData, error)
	Name() string
}

// PipelineProcessor processes telemetry data in the pipeline
type PipelineProcessor interface {
	Process(ctx context.Context, data []common.TelemetryData) ([]common.TelemetryData, error)
	Name() string
}

// PipelineExporter exports processed telemetry data
type PipelineExporter interface {
	Export(ctx context.Context, data []common.TelemetryData) error
	Name() string
	Close() error
}

// OTelPipelineConfig holds configuration for the OTel pipeline
type OTelPipelineConfig struct {
	CollectionInterval time.Duration
	BatchSize          int
	BatchTimeout       time.Duration
	MaxQueueSize       int
}

// NewOTelPipeline creates a new OpenTelemetry pipeline
func NewOTelPipeline(config OTelPipelineConfig) *OTelPipeline {
	ctx, cancel := context.WithCancel(context.Background())

	pipeline := &OTelPipeline{
		collectors: make([]CustomCollector, 0),
		processors: make([]PipelineProcessor, 0),
		exporters:  make([]PipelineExporter, 0),
		batcher: NewBatcher(BatcherConfig{
			MaxBatchSize: config.BatchSize,
			MaxWaitTime:  config.BatchTimeout,
			MaxQueueSize: config.MaxQueueSize,
		}),
		ctx:    ctx,
		cancel: cancel,
	}

	return pipeline
}

// AddCollector adds a custom collector to the pipeline
func (p *OTelPipeline) AddCollector(collector CustomCollector) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.collectors = append(p.collectors, collector)
}

// AddProcessor adds a processor to the pipeline
func (p *OTelPipeline) AddProcessor(processor PipelineProcessor) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.processors = append(p.processors, processor)
}

// AddExporter adds an exporter to the pipeline
func (p *OTelPipeline) AddExporter(exporter PipelineExporter) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.exporters = append(p.exporters, exporter)
}

// Start starts the OpenTelemetry pipeline
func (p *OTelPipeline) Start(collectionInterval time.Duration) error {
	p.mu.RLock()
	collectors := p.collectors
	p.mu.RUnlock()

	// Start all collectors
	for _, collector := range collectors {
		if err := collector.Start(p.ctx); err != nil {
			return fmt.Errorf("failed to start collector %s: %w", collector.Name(), err)
		}
	}

	// Start collection loop
	p.wg.Add(1)
	go p.collectionLoop(collectionInterval)

	// Start export loop
	p.wg.Add(1)
	go p.exportLoop()

	return nil
}

// collectionLoop continuously collects data from collectors
func (p *OTelPipeline) collectionLoop(interval time.Duration) {
	defer p.wg.Done()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-p.ctx.Done():
			return
		case <-ticker.C:
			p.mu.RLock()
			collectors := p.collectors
			p.mu.RUnlock()

			for _, collector := range collectors {
				data, err := collector.Collect(p.ctx)
				if err != nil {
					// Log error
					continue
				}

				// Process data through processors
				processedData := data
				p.mu.RLock()
				processors := p.processors
				p.mu.RUnlock()

				for _, processor := range processors {
					processedData, err = processor.Process(p.ctx, processedData)
					if err != nil {
						// Log error
						continue
					}
				}

				// Add to batcher
				for _, item := range processedData {
					p.batcher.Add(item)
				}
			}
		}
	}
}

// exportLoop continuously exports batched data
func (p *OTelPipeline) exportLoop() {
	defer p.wg.Done()

	for {
		select {
		case <-p.ctx.Done():
			// Final flush
			p.flushAndExport()
			return
		default:
			batch := p.batcher.GetBatch(p.ctx)
			if len(batch) > 0 {
				p.export(batch)
			}
		}
	}
}

func (p *OTelPipeline) export(data []common.TelemetryData) {
	p.mu.RLock()
	exporters := p.exporters
	p.mu.RUnlock()

	for _, exporter := range exporters {
		if err := exporter.Export(p.ctx, data); err != nil {
			// Log error
			_ = err
		}
	}
}

func (p *OTelPipeline) flushAndExport() {
	batch := p.batcher.Flush()
	if len(batch) > 0 {
		p.export(batch)
	}
}

// Stop stops the OpenTelemetry pipeline
func (p *OTelPipeline) Stop(ctx context.Context) error {
	p.cancel()

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		// Stop all collectors
		p.mu.RLock()
		collectors := p.collectors
		exporters := p.exporters
		p.mu.RUnlock()

		for _, collector := range collectors {
			if err := collector.Stop(ctx); err != nil {
				return err
			}
		}

		for _, exporter := range exporters {
			if err := exporter.Close(); err != nil {
				return err
			}
		}

		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Batcher batches telemetry data for efficient export
type Batcher struct {
	batch        []common.TelemetryData
	maxBatchSize int
	maxWaitTime  time.Duration
	maxQueueSize int
	mu           sync.Mutex
	cond         *sync.Cond
	lastFlush    time.Time
}

// BatcherConfig holds configuration for the batcher
type BatcherConfig struct {
	MaxBatchSize int
	MaxWaitTime  time.Duration
	MaxQueueSize int
}

// NewBatcher creates a new batcher
func NewBatcher(config BatcherConfig) *Batcher {
	b := &Batcher{
		batch:        make([]common.TelemetryData, 0, config.MaxBatchSize),
		maxBatchSize: config.MaxBatchSize,
		maxWaitTime:  config.MaxWaitTime,
		maxQueueSize: config.MaxQueueSize,
		lastFlush:    time.Now(),
	}
	b.cond = sync.NewCond(&b.mu)
	return b
}

// Add adds data to the batch
func (b *Batcher) Add(data common.TelemetryData) {
	b.mu.Lock()
	defer b.mu.Unlock()

	// Drop if queue is full
	if len(b.batch) >= b.maxQueueSize {
		return
	}

	b.batch = append(b.batch, data)

	// Signal if batch is ready
	if len(b.batch) >= b.maxBatchSize {
		b.cond.Signal()
	}
}

// GetBatch gets a batch of data when ready
func (b *Batcher) GetBatch(ctx context.Context) []common.TelemetryData {
	b.mu.Lock()
	defer b.mu.Unlock()

	// Wait for batch to be ready or timeout
	for len(b.batch) < b.maxBatchSize && time.Since(b.lastFlush) < b.maxWaitTime {
		done := make(chan struct{})
		go func() {
			b.cond.Wait()
			close(done)
		}()

		b.mu.Unlock()
		select {
		case <-done:
		case <-ctx.Done():
			return nil
		case <-time.After(b.maxWaitTime - time.Since(b.lastFlush)):
		}
		b.mu.Lock()
	}

	if len(b.batch) == 0 {
		return nil
	}

	// Take batch
	result := make([]common.TelemetryData, len(b.batch))
	copy(result, b.batch)
	b.batch = b.batch[:0]
	b.lastFlush = time.Now()

	return result
}

// Flush flushes all remaining data
func (b *Batcher) Flush() []common.TelemetryData {
	b.mu.Lock()
	defer b.mu.Unlock()

	result := make([]common.TelemetryData, len(b.batch))
	copy(result, b.batch)
	b.batch = b.batch[:0]
	b.lastFlush = time.Now()

	return result
}
