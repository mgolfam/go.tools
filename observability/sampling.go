package observability

import (
	"context"
	"math"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mgolfam/go.tools/pkg/common"
)

// Task 5: Implement an adaptive sampling algorithm for traces (rate, reservoir, tail sampling)

// SamplingStrategy defines the sampling strategy type
type SamplingStrategy int

const (
	SamplingRate      SamplingStrategy = iota // Fixed rate sampling
	SamplingReservoir                         // Reservoir sampling
	SamplingTail                              // Tail sampling (sample slow/error traces)
	SamplingAdaptive                          // Adaptive sampling
)

// Sampler interface for trace sampling
type Sampler interface {
	ShouldSample(ctx context.Context, span *common.Span) (bool, error)
	UpdateConfig(config SamplerConfig) error
	GetStats() SamplerStats
}

// SamplerConfig holds sampling configuration
type SamplerConfig struct {
	Strategy      SamplingStrategy
	Rate          float64       // For rate-based sampling (0.0 - 1.0)
	ReservoirSize int           // For reservoir sampling
	LatencyThreshold time.Duration // For tail sampling
	ErrorSampling bool          // Always sample errors
	TargetTPS     int           // Target traces per second for adaptive
}

// SamplerStats holds sampling statistics
type SamplerStats struct {
	TotalSpans    int64
	SampledSpans  int64
	DroppedSpans  int64
	ErrorSpans    int64
	SlowSpans     int64
	SamplingRate  float64
}

// AdaptiveSampler implements adaptive sampling with multiple strategies
type AdaptiveSampler struct {
	config          SamplerConfig
	mu              sync.RWMutex
	reservoir       []*common.Span
	reservoirCount  int64
	totalCount      int64
	sampledCount    int64
	droppedCount    int64
	errorCount      int64
	slowCount       int64
	rand            *rand.Rand
	lastAdjustment  time.Time
	currentRate     float64
}

// NewAdaptiveSampler creates a new adaptive sampler
func NewAdaptiveSampler(config SamplerConfig) *AdaptiveSampler {
	return &AdaptiveSampler{
		config:         config,
		reservoir:      make([]*common.Span, 0, config.ReservoirSize),
		rand:           rand.New(rand.NewSource(time.Now().UnixNano())),
		lastAdjustment: time.Now(),
		currentRate:    config.Rate,
	}
}

// ShouldSample determines if a span should be sampled
func (s *AdaptiveSampler) ShouldSample(ctx context.Context, span *common.Span) (bool, error) {
	atomic.AddInt64(&s.totalCount, 1)

	s.mu.RLock()
	config := s.config
	s.mu.RUnlock()

	// Always sample errors if configured
	if config.ErrorSampling && span.Status.Code == common.StatusError {
		atomic.AddInt64(&s.errorCount, 1)
		atomic.AddInt64(&s.sampledCount, 1)
		return true, nil
	}

	// Check for tail sampling (slow traces)
	duration := span.EndTime.Sub(span.StartTime)
	if duration > config.LatencyThreshold {
		atomic.AddInt64(&s.slowCount, 1)
		atomic.AddInt64(&s.sampledCount, 1)
		return true, nil
	}

	// Apply primary sampling strategy
	switch config.Strategy {
	case SamplingRate:
		return s.rateSampling(), nil
	case SamplingReservoir:
		return s.reservoirSampling(span), nil
	case SamplingTail:
		return s.tailSampling(span), nil
	case SamplingAdaptive:
		return s.adaptiveSampling(), nil
	default:
		return false, nil
	}
}

func (s *AdaptiveSampler) rateSampling() bool {
	s.mu.RLock()
	rate := s.config.Rate
	s.mu.RUnlock()

	if s.rand.Float64() < rate {
		atomic.AddInt64(&s.sampledCount, 1)
		return true
	}

	atomic.AddInt64(&s.droppedCount, 1)
	return false
}

func (s *AdaptiveSampler) reservoirSampling(span *common.Span) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	count := atomic.LoadInt64(&s.reservoirCount)

	if int(count) < s.config.ReservoirSize {
		s.reservoir = append(s.reservoir, span)
		atomic.AddInt64(&s.reservoirCount, 1)
		atomic.AddInt64(&s.sampledCount, 1)
		return true
	}

	// Randomly replace existing item
	j := s.rand.Int63n(count + 1)
	if j < int64(s.config.ReservoirSize) {
		s.reservoir[j] = span
		atomic.AddInt64(&s.sampledCount, 1)
		return true
	}

	atomic.AddInt64(&s.droppedCount, 1)
	return false
}

func (s *AdaptiveSampler) tailSampling(span *common.Span) bool {
	duration := span.EndTime.Sub(span.StartTime)

	s.mu.RLock()
	threshold := s.config.LatencyThreshold
	s.mu.RUnlock()

	if duration > threshold || span.Status.Code == common.StatusError {
		atomic.AddInt64(&s.sampledCount, 1)
		return true
	}

	atomic.AddInt64(&s.droppedCount, 1)
	return false
}

func (s *AdaptiveSampler) adaptiveSampling() bool {
	// Adjust rate based on current throughput
	if time.Since(s.lastAdjustment) > time.Second {
		s.adjustSamplingRate()
		s.lastAdjustment = time.Now()
	}

	if s.rand.Float64() < s.currentRate {
		atomic.AddInt64(&s.sampledCount, 1)
		return true
	}

	atomic.AddInt64(&s.droppedCount, 1)
	return false
}

func (s *AdaptiveSampler) adjustSamplingRate() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.config.TargetTPS == 0 {
		return
	}

	totalCount := atomic.LoadInt64(&s.totalCount)
	sampledCount := atomic.LoadInt64(&s.sampledCount)

	if totalCount == 0 {
		return
	}

	// Calculate current TPS
	currentTPS := float64(sampledCount)

	// Adjust rate to meet target
	targetTPS := float64(s.config.TargetTPS)
	adjustment := targetTPS / currentTPS

	// Apply gradual adjustment
	s.currentRate = math.Min(1.0, math.Max(0.001, s.currentRate*adjustment))

	// Reset counters
	atomic.StoreInt64(&s.totalCount, 0)
	atomic.StoreInt64(&s.sampledCount, 0)
}

// UpdateConfig updates the sampler configuration
func (s *AdaptiveSampler) UpdateConfig(config SamplerConfig) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.config = config
	s.currentRate = config.Rate

	return nil
}

// GetStats returns sampling statistics
func (s *AdaptiveSampler) GetStats() SamplerStats {
	totalCount := atomic.LoadInt64(&s.totalCount)
	sampledCount := atomic.LoadInt64(&s.sampledCount)

	samplingRate := 0.0
	if totalCount > 0 {
		samplingRate = float64(sampledCount) / float64(totalCount)
	}

	return SamplerStats{
		TotalSpans:   totalCount,
		SampledSpans: sampledCount,
		DroppedSpans: atomic.LoadInt64(&s.droppedCount),
		ErrorSpans:   atomic.LoadInt64(&s.errorCount),
		SlowSpans:    atomic.LoadInt64(&s.slowCount),
		SamplingRate: samplingRate,
	}
}

// GetReservoir returns the current reservoir (for testing/analysis)
func (s *AdaptiveSampler) GetReservoir() []*common.Span {
	s.mu.RLock()
	defer s.mu.RUnlock()

	result := make([]*common.Span, len(s.reservoir))
	copy(result, s.reservoir)
	return result
}

// HeadBasedSampler makes sampling decisions at span start
type HeadBasedSampler struct {
	rate   float64
	rand   *rand.Rand
	mu     sync.Mutex
	stats  SamplerStats
}

// NewHeadBasedSampler creates a new head-based sampler
func NewHeadBasedSampler(rate float64) *HeadBasedSampler {
	return &HeadBasedSampler{
		rate: rate,
		rand: rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// ShouldSample makes a sampling decision
func (h *HeadBasedSampler) ShouldSample(ctx context.Context, span *common.Span) (bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	atomic.AddInt64(&h.stats.TotalSpans, 1)

	if h.rand.Float64() < h.rate {
		atomic.AddInt64(&h.stats.SampledSpans, 1)
		return true, nil
	}

	atomic.AddInt64(&h.stats.DroppedSpans, 1)
	return false, nil
}

// UpdateConfig updates configuration
func (h *HeadBasedSampler) UpdateConfig(config SamplerConfig) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.rate = config.Rate
	return nil
}

// GetStats returns statistics
func (h *HeadBasedSampler) GetStats() SamplerStats {
	return SamplerStats{
		TotalSpans:   atomic.LoadInt64(&h.stats.TotalSpans),
		SampledSpans: atomic.LoadInt64(&h.stats.SampledSpans),
		DroppedSpans: atomic.LoadInt64(&h.stats.DroppedSpans),
	}
}
