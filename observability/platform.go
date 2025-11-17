package observability

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/mgolfam/go.tools/pkg/common"
)

// Task 1: Design a unified observability platform integrating metrics, logs, traces, events, profiles

// Platform is a unified observability platform
type Platform struct {
	collectors map[common.TelemetryType][]common.Collector
	processors map[common.TelemetryType][]common.Processor
	exporters  map[common.TelemetryType][]common.Exporter
	mu         sync.RWMutex
	bufferSize int
	buffer     chan common.TelemetryData
	ctx        context.Context
	cancel     context.CancelFunc
	wg         sync.WaitGroup
}

// PlatformConfig holds configuration for the observability platform
type PlatformConfig struct {
	BufferSize      int
	FlushInterval   time.Duration
	MaxBatchSize    int
	EnableProfiling bool
}

// NewPlatform creates a new unified observability platform
func NewPlatform(config PlatformConfig) *Platform {
	ctx, cancel := context.WithCancel(context.Background())

	p := &Platform{
		collectors: make(map[common.TelemetryType][]common.Collector),
		processors: make(map[common.TelemetryType][]common.Processor),
		exporters:  make(map[common.TelemetryType][]common.Exporter),
		bufferSize: config.BufferSize,
		buffer:     make(chan common.TelemetryData, config.BufferSize),
		ctx:        ctx,
		cancel:     cancel,
	}

	p.wg.Add(1)
	go p.processLoop(config.FlushInterval, config.MaxBatchSize)

	return p
}

// RegisterCollector registers a collector for a specific telemetry type
func (p *Platform) RegisterCollector(telemetryType common.TelemetryType, collector common.Collector) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.collectors[telemetryType] = append(p.collectors[telemetryType], collector)
}

// RegisterProcessor registers a processor for a specific telemetry type
func (p *Platform) RegisterProcessor(telemetryType common.TelemetryType, processor common.Processor) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.processors[telemetryType] = append(p.processors[telemetryType], processor)
}

// RegisterExporter registers an exporter for a specific telemetry type
func (p *Platform) RegisterExporter(telemetryType common.TelemetryType, exporter common.Exporter) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.exporters[telemetryType] = append(p.exporters[telemetryType], exporter)
}

// Collect collects telemetry data through the platform
func (p *Platform) Collect(ctx context.Context, data common.TelemetryData) error {
	// Process data through processors
	processedData := data
	telemetryType := data.GetType()

	p.mu.RLock()
	processors := p.processors[telemetryType]
	p.mu.RUnlock()

	for _, processor := range processors {
		var err error
		processedData, err = processor.Process(ctx, processedData)
		if err != nil {
			return fmt.Errorf("processor error: %w", err)
		}
	}

	// Send to buffer for async processing
	select {
	case p.buffer <- processedData:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-p.ctx.Done():
		return p.ctx.Err()
	default:
		return fmt.Errorf("buffer full")
	}
}

// processLoop continuously processes telemetry data from the buffer
func (p *Platform) processLoop(flushInterval time.Duration, maxBatchSize int) {
	defer p.wg.Done()

	ticker := time.NewTicker(flushInterval)
	defer ticker.Stop()

	batch := make(map[common.TelemetryType][]common.TelemetryData)

	flush := func() {
		for telemetryType, data := range batch {
			p.mu.RLock()
			exporters := p.exporters[telemetryType]
			p.mu.RUnlock()

			for _, exporter := range exporters {
				if err := exporter.Export(p.ctx, data); err != nil {
					// Log error (in production, use proper error handling)
					_ = err
				}
			}
		}
		batch = make(map[common.TelemetryType][]common.TelemetryData)
	}

	for {
		select {
		case <-p.ctx.Done():
			flush() // Final flush
			return
		case <-ticker.C:
			flush()
		case data := <-p.buffer:
			telemetryType := data.GetType()
			batch[telemetryType] = append(batch[telemetryType], data)

			// Check if batch size exceeded
			totalSize := 0
			for _, items := range batch {
				totalSize += len(items)
			}
			if totalSize >= maxBatchSize {
				flush()
			}
		}
	}
}

// Shutdown gracefully shuts down the platform
func (p *Platform) Shutdown(ctx context.Context) error {
	p.cancel()

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		// Close all exporters
		p.mu.RLock()
		defer p.mu.RUnlock()

		for _, exporters := range p.exporters {
			for _, exporter := range exporters {
				if err := exporter.Close(); err != nil {
					return err
				}
			}
		}

		for _, collectors := range p.collectors {
			for _, collector := range collectors {
				if err := collector.Close(); err != nil {
					return err
				}
			}
		}

		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// GetStats returns platform statistics
func (p *Platform) GetStats() PlatformStats {
	p.mu.RLock()
	defer p.mu.RUnlock()

	return PlatformStats{
		BufferSize:      p.bufferSize,
		BufferUsed:      len(p.buffer),
		CollectorCount:  p.countCollectors(),
		ProcessorCount:  p.countProcessors(),
		ExporterCount:   p.countExporters(),
	}
}

func (p *Platform) countCollectors() int {
	count := 0
	for _, collectors := range p.collectors {
		count += len(collectors)
	}
	return count
}

func (p *Platform) countProcessors() int {
	count := 0
	for _, processors := range p.processors {
		count += len(processors)
	}
	return count
}

func (p *Platform) countExporters() int {
	count := 0
	for _, exporters := range p.exporters {
		count += len(exporters)
	}
	return count
}

// PlatformStats holds platform statistics
type PlatformStats struct {
	BufferSize     int
	BufferUsed     int
	CollectorCount int
	ProcessorCount int
	ExporterCount  int
}
