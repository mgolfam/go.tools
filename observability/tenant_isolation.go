package observability

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/mgolfam/go.tools/pkg/common"
)

// Task 6: Build a tenant-isolation layer for multi-tenant telemetry
// Task 7: Architect a real-time insight dashboard for airline ticket demand
// Task 8: Implement anomaly detection pipelines for booking rate drops

// TenantIsolationLayer provides multi-tenant telemetry isolation
type TenantIsolationLayer struct {
	tenants      map[string]*TenantContext
	mu           sync.RWMutex
	quotas       map[string]*TenantQuota
	rateLimiters map[string]*RateLimiter
}

// TenantContext holds tenant-specific context
type TenantContext struct {
	TenantID     string
	collectors   []common.Collector
	processors   []common.Processor
	exporters    []common.Exporter
	mu           sync.RWMutex
	stats        *TenantStats
}

// TenantStats tracks tenant-specific statistics
type TenantStats struct {
	TotalMetrics  int64
	TotalLogs     int64
	TotalTraces   int64
	TotalEvents   int64
	BytesIngested int64
	mu            sync.RWMutex
}

// TenantQuota defines resource quotas for a tenant
type TenantQuota struct {
	MaxMetricsPerSecond int64
	MaxLogsPerSecond    int64
	MaxTracesPerSecond  int64
	MaxBytesPerSecond   int64
	MaxCardinality      int64
}

// RateLimiter implements token bucket rate limiting
type RateLimiter struct {
	tokens       int64
	maxTokens    int64
	refillRate   int64
	lastRefill   int64
	mu           sync.Mutex
}

// NewTenantIsolationLayer creates a new tenant isolation layer
func NewTenantIsolationLayer() *TenantIsolationLayer {
	return &TenantIsolationLayer{
		tenants:      make(map[string]*TenantContext),
		quotas:       make(map[string]*TenantQuota),
		rateLimiters: make(map[string]*RateLimiter),
	}
}

// RegisterTenant registers a new tenant with quotas
func (til *TenantIsolationLayer) RegisterTenant(tenantID string, quota TenantQuota) error {
	til.mu.Lock()
	defer til.mu.Unlock()

	if _, exists := til.tenants[tenantID]; exists {
		return fmt.Errorf("tenant %s already registered", tenantID)
	}

	til.tenants[tenantID] = &TenantContext{
		TenantID:   tenantID,
		collectors: make([]common.Collector, 0),
		processors: make([]common.Processor, 0),
		exporters:  make([]common.Exporter, 0),
		stats:      &TenantStats{},
	}

	til.quotas[tenantID] = &quota

	til.rateLimiters[tenantID] = &RateLimiter{
		tokens:     quota.MaxMetricsPerSecond,
		maxTokens:  quota.MaxMetricsPerSecond,
		refillRate: quota.MaxMetricsPerSecond / 10, // Refill 10x per second
	}

	return nil
}

// Collect collects telemetry data with tenant isolation
func (til *TenantIsolationLayer) Collect(ctx context.Context, tenantID string, data common.TelemetryData) error {
	til.mu.RLock()
	tenant, exists := til.tenants[tenantID]
	rateLimiter, hasLimiter := til.rateLimiters[tenantID]
	til.mu.RUnlock()

	if !exists {
		return fmt.Errorf("tenant %s not registered", tenantID)
	}

	// Apply rate limiting
	if hasLimiter && !rateLimiter.Allow() {
		return fmt.Errorf("rate limit exceeded for tenant %s", tenantID)
	}

	// Update tenant stats
	switch data.GetType() {
	case common.TelemetryMetric:
		atomic.AddInt64(&tenant.stats.TotalMetrics, 1)
	case common.TelemetryLog:
		atomic.AddInt64(&tenant.stats.TotalLogs, 1)
	case common.TelemetryTrace:
		atomic.AddInt64(&tenant.stats.TotalTraces, 1)
	case common.TelemetryEvent:
		atomic.AddInt64(&tenant.stats.TotalEvents, 1)
	}

	// Process through tenant-specific processors
	tenant.mu.RLock()
	processors := tenant.processors
	tenant.mu.RUnlock()

	processedData := data
	for _, processor := range processors {
		var err error
		processedData, err = processor.Process(ctx, processedData)
		if err != nil {
			return fmt.Errorf("processor error: %w", err)
		}
	}

	return nil
}

// GetTenantStats returns statistics for a tenant
func (til *TenantIsolationLayer) GetTenantStats(tenantID string) (*TenantStats, error) {
	til.mu.RLock()
	defer til.mu.RUnlock()

	tenant, exists := til.tenants[tenantID]
	if !exists {
		return nil, fmt.Errorf("tenant %s not found", tenantID)
	}

	return &TenantStats{
		TotalMetrics:  atomic.LoadInt64(&tenant.stats.TotalMetrics),
		TotalLogs:     atomic.LoadInt64(&tenant.stats.TotalLogs),
		TotalTraces:   atomic.LoadInt64(&tenant.stats.TotalTraces),
		TotalEvents:   atomic.LoadInt64(&tenant.stats.TotalEvents),
		BytesIngested: atomic.LoadInt64(&tenant.stats.BytesIngested),
	}, nil
}

// Allow checks if a token is available (rate limiting)
func (rl *RateLimiter) Allow() bool {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	rl.refill()

	if rl.tokens > 0 {
		rl.tokens--
		return true
	}

	return false
}

func (rl *RateLimiter) refill() {
	now := atomic.LoadInt64(&rl.lastRefill)
	current := now + 1 // Simplified time tracking

	elapsed := current - now
	tokensToAdd := elapsed * rl.refillRate

	rl.tokens += tokensToAdd
	if rl.tokens > rl.maxTokens {
		rl.tokens = rl.maxTokens
	}

	atomic.StoreInt64(&rl.lastRefill, current)
}

// RealTimeDashboard provides real-time insights for airline ticket demand
type RealTimeDashboard struct {
	metrics      map[string]*DashboardMetric
	aggregations map[string]*TimeSeriesAggregation
	mu           sync.RWMutex
}

// DashboardMetric represents a dashboard metric
type DashboardMetric struct {
	Name      string
	Value     float64
	Timestamp int64
	Labels    map[string]string
}

// TimeSeriesAggregation aggregates time series data
type TimeSeriesAggregation struct {
	Values    []float64
	Timestamps []int64
	mu        sync.RWMutex
}

// NewRealTimeDashboard creates a new real-time dashboard
func NewRealTimeDashboard() *RealTimeDashboard {
	return &RealTimeDashboard{
		metrics:      make(map[string]*DashboardMetric),
		aggregations: make(map[string]*TimeSeriesAggregation),
	}
}

// UpdateMetric updates a dashboard metric
func (rtd *RealTimeDashboard) UpdateMetric(name string, value float64, labels map[string]string) {
	rtd.mu.Lock()
	defer rtd.mu.Unlock()

	timestamp := currentTimestamp()

	rtd.metrics[name] = &DashboardMetric{
		Name:      name,
		Value:     value,
		Timestamp: timestamp,
		Labels:    labels,
	}

	// Update time series
	if agg, exists := rtd.aggregations[name]; exists {
		agg.mu.Lock()
		agg.Values = append(agg.Values, value)
		agg.Timestamps = append(agg.Timestamps, timestamp)
		agg.mu.Unlock()
	} else {
		rtd.aggregations[name] = &TimeSeriesAggregation{
			Values:    []float64{value},
			Timestamps: []int64{timestamp},
		}
	}
}

// GetMetric retrieves a dashboard metric
func (rtd *RealTimeDashboard) GetMetric(name string) (*DashboardMetric, error) {
	rtd.mu.RLock()
	defer rtd.mu.RUnlock()

	metric, exists := rtd.metrics[name]
	if !exists {
		return nil, fmt.Errorf("metric %s not found", name)
	}

	return metric, nil
}

// GetTimeSeries retrieves time series data for a metric
func (rtd *RealTimeDashboard) GetTimeSeries(name string) (*TimeSeriesAggregation, error) {
	rtd.mu.RLock()
	defer rtd.mu.RUnlock()

	agg, exists := rtd.aggregations[name]
	if !exists {
		return nil, fmt.Errorf("aggregation %s not found", name)
	}

	return agg, nil
}

// AnomalyDetector detects anomalies in booking rates
type AnomalyDetector struct {
	baselines map[string]*Baseline
	threshold float64
	mu        sync.RWMutex
}

// Baseline represents historical baseline data
type Baseline struct {
	Mean   float64
	StdDev float64
	Count  int64
	mu     sync.RWMutex
}

// NewAnomalyDetector creates a new anomaly detector
func NewAnomalyDetector(threshold float64) *AnomalyDetector {
	return &AnomalyDetector{
		baselines: make(map[string]*Baseline),
		threshold: threshold,
	}
}

// UpdateBaseline updates the baseline for a metric
func (ad *AnomalyDetector) UpdateBaseline(name string, value float64) {
	ad.mu.Lock()
	defer ad.mu.Unlock()

	baseline, exists := ad.baselines[name]
	if !exists {
		baseline = &Baseline{
			Mean:   value,
			StdDev: 0,
			Count:  1,
		}
		ad.baselines[name] = baseline
		return
	}

	baseline.mu.Lock()
	defer baseline.mu.Unlock()

	// Update running statistics (Welford's algorithm)
	baseline.Count++
	delta := value - baseline.Mean
	baseline.Mean += delta / float64(baseline.Count)
	delta2 := value - baseline.Mean
	baseline.StdDev += delta * delta2
}

// DetectAnomaly detects if a value is anomalous
func (ad *AnomalyDetector) DetectAnomaly(name string, value float64) (bool, float64) {
	ad.mu.RLock()
	baseline, exists := ad.baselines[name]
	threshold := ad.threshold
	ad.mu.RUnlock()

	if !exists {
		return false, 0
	}

	baseline.mu.RLock()
	defer baseline.mu.RUnlock()

	if baseline.Count < 2 {
		return false, 0
	}

	variance := baseline.StdDev / float64(baseline.Count-1)
	stdDev := 0.0
	if variance > 0 {
		stdDev = variance
	}

	// Calculate z-score
	zScore := 0.0
	if stdDev > 0 {
		zScore = (value - baseline.Mean) / stdDev
	}

	// Anomaly if z-score exceeds threshold
	if zScore < 0 {
		zScore = -zScore
	}

	return zScore > threshold, zScore
}

func currentTimestamp() int64 {
	return 0 // Simplified - use time.Now().Unix() in production
}
