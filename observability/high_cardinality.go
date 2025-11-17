package observability

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mgolfam/go.tools/pkg/common"
)

// Task 3: Implement high-cardinality-safe metrics ingestion
// Task 4: Tune ingestion for >5M metrics/sec (Prometheus remote-write scaling)

// CardinalityLimiter limits metric cardinality to prevent explosion
type CardinalityLimiter struct {
	maxCardinality   int
	cardinalityMap   sync.Map // map[string]*cardinalityEntry
	evictionStrategy EvictionStrategy
	mu               sync.RWMutex
	currentCount     int64
}

type cardinalityEntry struct {
	hash       string
	lastAccess time.Time
	count      int64
}

// EvictionStrategy defines how to evict metrics when limit is reached
type EvictionStrategy int

const (
	EvictLRU       EvictionStrategy = iota // Least Recently Used
	EvictLFU                                // Least Frequently Used
	EvictRandom                             // Random eviction
	EvictOldest                             // Oldest first
)

// NewCardinalityLimiter creates a new cardinality limiter
func NewCardinalityLimiter(maxCardinality int, strategy EvictionStrategy) *CardinalityLimiter {
	return &CardinalityLimiter{
		maxCardinality:   maxCardinality,
		evictionStrategy: strategy,
	}
}

// CheckAndRegister checks if a metric is allowed and registers it
func (cl *CardinalityLimiter) CheckAndRegister(metric *common.Metric) (bool, error) {
	hash := cl.hashMetric(metric)

	if entry, exists := cl.cardinalityMap.Load(hash); exists {
		e := entry.(*cardinalityEntry)
		e.lastAccess = time.Now()
		atomic.AddInt64(&e.count, 1)
		return true, nil
	}

	currentCount := atomic.LoadInt64(&cl.currentCount)
	if currentCount >= int64(cl.maxCardinality) {
		// Try eviction
		if !cl.evictOne() {
			return false, fmt.Errorf("cardinality limit reached: %d", cl.maxCardinality)
		}
	}

	entry := &cardinalityEntry{
		hash:       hash,
		lastAccess: time.Now(),
		count:      1,
	}

	cl.cardinalityMap.Store(hash, entry)
	atomic.AddInt64(&cl.currentCount, 1)

	return true, nil
}

func (cl *CardinalityLimiter) hashMetric(metric *common.Metric) string {
	h := sha256.New()
	h.Write([]byte(metric.Name))
	for k, v := range metric.Labels {
		h.Write([]byte(k))
		h.Write([]byte(v))
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (cl *CardinalityLimiter) evictOne() bool {
	var toEvict string
	var evictEntry *cardinalityEntry

	cl.cardinalityMap.Range(func(key, value interface{}) bool {
		hash := key.(string)
		entry := value.(*cardinalityEntry)

		if evictEntry == nil {
			toEvict = hash
			evictEntry = entry
			return true
		}

		switch cl.evictionStrategy {
		case EvictLRU:
			if entry.lastAccess.Before(evictEntry.lastAccess) {
				toEvict = hash
				evictEntry = entry
			}
		case EvictLFU:
			if entry.count < evictEntry.count {
				toEvict = hash
				evictEntry = entry
			}
		case EvictOldest:
			if entry.lastAccess.Before(evictEntry.lastAccess) {
				toEvict = hash
				evictEntry = entry
			}
		}

		return true
	})

	if toEvict != "" {
		cl.cardinalityMap.Delete(toEvict)
		atomic.AddInt64(&cl.currentCount, -1)
		return true
	}

	return false
}

// GetCardinality returns current cardinality count
func (cl *CardinalityLimiter) GetCardinality() int64 {
	return atomic.LoadInt64(&cl.currentCount)
}

// HighThroughputIngester handles >5M metrics/sec ingestion
type HighThroughputIngester struct {
	workers          int
	bufferSize       int
	queues           []chan *common.Metric
	processors       []MetricProcessor
	cardinalityLimit *CardinalityLimiter
	mu               sync.RWMutex
	ctx              context.Context
	cancel           context.CancelFunc
	wg               sync.WaitGroup
	stats            *IngesterStats
}

// MetricProcessor processes metrics
type MetricProcessor interface {
	Process(ctx context.Context, metric *common.Metric) error
}

// IngesterStats tracks ingestion statistics
type IngesterStats struct {
	TotalReceived   int64
	TotalProcessed  int64
	TotalDropped    int64
	CardinalityHits int64
	mu              sync.RWMutex
}

// IngesterConfig holds configuration for high throughput ingester
type IngesterConfig struct {
	Workers              int
	BufferSizePerWorker  int
	MaxCardinality       int
	CardinalityStrategy  EvictionStrategy
}

// NewHighThroughputIngester creates a new high throughput metric ingester
func NewHighThroughputIngester(config IngesterConfig) *HighThroughputIngester {
	ctx, cancel := context.WithCancel(context.Background())

	ingester := &HighThroughputIngester{
		workers:    config.Workers,
		bufferSize: config.BufferSizePerWorker,
		queues:     make([]chan *common.Metric, config.Workers),
		processors: make([]MetricProcessor, 0),
		cardinalityLimit: NewCardinalityLimiter(
			config.MaxCardinality,
			config.CardinalityStrategy,
		),
		ctx:   ctx,
		cancel: cancel,
		stats: &IngesterStats{},
	}

	// Initialize worker queues
	for i := 0; i < config.Workers; i++ {
		ingester.queues[i] = make(chan *common.Metric, config.BufferSizePerWorker)
	}

	return ingester
}

// AddProcessor adds a metric processor
func (h *HighThroughputIngester) AddProcessor(processor MetricProcessor) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.processors = append(h.processors, processor)
}

// Start starts the ingester workers
func (h *HighThroughputIngester) Start() {
	for i := 0; i < h.workers; i++ {
		h.wg.Add(1)
		go h.worker(i)
	}
}

// worker processes metrics from a queue
func (h *HighThroughputIngester) worker(id int) {
	defer h.wg.Done()

	for {
		select {
		case <-h.ctx.Done():
			return
		case metric := <-h.queues[id]:
			if metric == nil {
				continue
			}

			// Check cardinality
			allowed, err := h.cardinalityLimit.CheckAndRegister(metric)
			if !allowed || err != nil {
				atomic.AddInt64(&h.stats.TotalDropped, 1)
				atomic.AddInt64(&h.stats.CardinalityHits, 1)
				continue
			}

			// Process metric
			h.mu.RLock()
			processors := h.processors
			h.mu.RUnlock()

			for _, processor := range processors {
				if err := processor.Process(h.ctx, metric); err != nil {
					atomic.AddInt64(&h.stats.TotalDropped, 1)
					break
				}
			}

			atomic.AddInt64(&h.stats.TotalProcessed, 1)
		}
	}
}

// Ingest ingests a metric
func (h *HighThroughputIngester) Ingest(metric *common.Metric) error {
	atomic.AddInt64(&h.stats.TotalReceived, 1)

	// Hash-based distribution to workers
	hash := h.hashMetric(metric)
	workerID := hash % uint32(h.workers)

	select {
	case h.queues[workerID] <- metric:
		return nil
	default:
		atomic.AddInt64(&h.stats.TotalDropped, 1)
		return fmt.Errorf("queue full for worker %d", workerID)
	}
}

func (h *HighThroughputIngester) hashMetric(metric *common.Metric) uint32 {
	hash := uint32(0)
	for _, c := range metric.Name {
		hash = hash*31 + uint32(c)
	}
	return hash
}

// Stop stops the ingester
func (h *HighThroughputIngester) Stop(ctx context.Context) error {
	h.cancel()

	done := make(chan struct{})
	go func() {
		h.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// GetStats returns ingester statistics
func (h *HighThroughputIngester) GetStats() IngesterStats {
	return IngesterStats{
		TotalReceived:   atomic.LoadInt64(&h.stats.TotalReceived),
		TotalProcessed:  atomic.LoadInt64(&h.stats.TotalProcessed),
		TotalDropped:    atomic.LoadInt64(&h.stats.TotalDropped),
		CardinalityHits: atomic.LoadInt64(&h.stats.CardinalityHits),
	}
}
