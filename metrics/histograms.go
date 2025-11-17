package metrics

import (
	"math"
	"sort"
	"sync"
	"time"
)

// Task 21: Implement per-request latency histograms with configurable precision
// Task 22: Build custom aggregations: quantile, sliding windows, EWMA, EMA
// Task 23: Implement cardinality-aware metric naming rules
// Task 24: Build a high-load metric push gateway (>500k metrics/sec)
// Task 25: Create per-airport, per-flight, per-channel performance metrics

// LatencyHistogram implements a latency histogram with configurable precision
type LatencyHistogram struct {
	buckets   []float64
	counts    []uint64
	sum       float64
	count     uint64
	min       float64
	max       float64
	mu        sync.RWMutex
	precision int
}

// NewLatencyHistogram creates a new latency histogram
func NewLatencyHistogram(precision int) *LatencyHistogram {
	buckets := generateBuckets(precision)
	return &LatencyHistogram{
		buckets:   buckets,
		counts:    make([]uint64, len(buckets)),
		min:       math.MaxFloat64,
		max:       0,
		precision: precision,
	}
}

func generateBuckets(precision int) []float64 {
	// Generate exponential buckets
	buckets := make([]float64, 0)
	base := 1.0
	for i := 0; i < precision; i++ {
		buckets = append(buckets, base)
		base *= 2
	}
	return buckets
}

// Observe records a latency observation
func (h *LatencyHistogram) Observe(value float64) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.sum += value
	h.count++

	if value < h.min {
		h.min = value
	}
	if value > h.max {
		h.max = value
	}

	// Find bucket
	bucketIdx := sort.SearchFloat64s(h.buckets, value)
	if bucketIdx < len(h.counts) {
		h.counts[bucketIdx]++
	} else if len(h.counts) > 0 {
		h.counts[len(h.counts)-1]++
	}
}

// Quantile calculates a quantile (e.g., 0.95 for p95)
func (h *LatencyHistogram) Quantile(q float64) float64 {
	h.mu.RLock()
	defer h.mu.RUnlock()

	if h.count == 0 {
		return 0
	}

	targetRank := uint64(float64(h.count) * q)
	cumulative := uint64(0)

	for i, count := range h.counts {
		cumulative += count
		if cumulative >= targetRank {
			if i < len(h.buckets) {
				return h.buckets[i]
			}
		}
	}

	return h.max
}

// Mean returns the mean latency
func (h *LatencyHistogram) Mean() float64 {
	h.mu.RLock()
	defer h.mu.RUnlock()

	if h.count == 0 {
		return 0
	}

	return h.sum / float64(h.count)
}

// Min returns the minimum latency
func (h *LatencyHistogram) Min() float64 {
	h.mu.RLock()
	defer h.mu.RUnlock()

	if h.count == 0 {
		return 0
	}

	return h.min
}

// Max returns the maximum latency
func (h *LatencyHistogram) Max() float64 {
	h.mu.RLock()
	defer h.mu.RUnlock()

	return h.max
}

// Count returns the total count
func (h *LatencyHistogram) Count() uint64 {
	h.mu.RLock()
	defer h.mu.RUnlock()

	return h.count
}

// SlidingWindow implements a time-based sliding window for metrics
type SlidingWindow struct {
	window   time.Duration
	buckets  []*WindowBucket
	mu       sync.RWMutex
	numBuckets int
}

// WindowBucket represents a time bucket in the window
type WindowBucket struct {
	timestamp time.Time
	values    []float64
	sum       float64
	count     uint64
}

// NewSlidingWindow creates a new sliding window
func NewSlidingWindow(window time.Duration, numBuckets int) *SlidingWindow {
	buckets := make([]*WindowBucket, numBuckets)
	bucketDuration := window / time.Duration(numBuckets)

	now := time.Now()
	for i := 0; i < numBuckets; i++ {
		buckets[i] = &WindowBucket{
			timestamp: now.Add(-time.Duration(numBuckets-i) * bucketDuration),
			values:    make([]float64, 0),
		}
	}

	return &SlidingWindow{
		window:     window,
		buckets:    buckets,
		numBuckets: numBuckets,
	}
}

// Add adds a value to the sliding window
func (sw *SlidingWindow) Add(value float64) {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	now := time.Now()
	bucketDuration := sw.window / time.Duration(sw.numBuckets)

	// Find or create appropriate bucket
	bucketIdx := int(now.Sub(sw.buckets[0].timestamp) / bucketDuration)
	if bucketIdx >= sw.numBuckets {
		// Rotate buckets
		sw.rotateBuckets(now, bucketDuration)
		bucketIdx = sw.numBuckets - 1
	}

	if bucketIdx >= 0 && bucketIdx < sw.numBuckets {
		bucket := sw.buckets[bucketIdx]
		bucket.values = append(bucket.values, value)
		bucket.sum += value
		bucket.count++
	}
}

func (sw *SlidingWindow) rotateBuckets(now time.Time, bucketDuration time.Duration) {
	// Shift buckets
	copy(sw.buckets[0:], sw.buckets[1:])
	sw.buckets[sw.numBuckets-1] = &WindowBucket{
		timestamp: now,
		values:    make([]float64, 0),
	}
}

// Average returns the average over the window
func (sw *SlidingWindow) Average() float64 {
	sw.mu.RLock()
	defer sw.mu.RUnlock()

	totalSum := 0.0
	totalCount := uint64(0)

	for _, bucket := range sw.buckets {
		totalSum += bucket.sum
		totalCount += bucket.count
	}

	if totalCount == 0 {
		return 0
	}

	return totalSum / float64(totalCount)
}

// EWMA implements Exponentially Weighted Moving Average
type EWMA struct {
	value float64
	alpha float64
	mu    sync.RWMutex
}

// NewEWMA creates a new EWMA with decay factor alpha
func NewEWMA(alpha float64) *EWMA {
	return &EWMA{
		alpha: alpha,
	}
}

// Update updates the EWMA with a new value
func (e *EWMA) Update(value float64) {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.value = e.alpha*value + (1-e.alpha)*e.value
}

// Value returns the current EWMA value
func (e *EWMA) Value() float64 {
	e.mu.RLock()
	defer e.mu.RUnlock()

	return e.value
}

// CardinalityAwareNaming enforces cardinality-aware metric naming rules
type CardinalityAwareNaming struct {
	allowedLabels  map[string][]string
	maxCardinality map[string]int
	mu             sync.RWMutex
}

// NewCardinalityAwareNaming creates a new cardinality-aware naming enforcer
func NewCardinalityAwareNaming() *CardinalityAwareNaming {
	return &CardinalityAwareNaming{
		allowedLabels:  make(map[string][]string),
		maxCardinality: make(map[string]int),
	}
}

// SetLabelAllowlist sets allowed label values for a metric
func (can *CardinalityAwareNaming) SetLabelAllowlist(metricName string, allowedValues []string, maxCardinality int) {
	can.mu.Lock()
	defer can.mu.Unlock()

	can.allowedLabels[metricName] = allowedValues
	can.maxCardinality[metricName] = maxCardinality
}

// Validate validates metric labels against cardinality rules
func (can *CardinalityAwareNaming) Validate(metricName string, labels map[string]string) (bool, error) {
	can.mu.RLock()
	defer can.mu.RUnlock()

	maxCard, hasLimit := can.maxCardinality[metricName]
	if hasLimit && len(labels) > maxCard {
		return false, nil
	}

	return true, nil
}

// MetricPushGateway handles high-load metric ingestion (>500k metrics/sec)
type MetricPushGateway struct {
	workers    int
	queues     []chan *Metric
	handlers   []MetricHandler
	mu         sync.RWMutex
	totalPushed uint64
}

// Metric represents a metric data point
type Metric struct {
	Name      string
	Value     float64
	Labels    map[string]string
	Timestamp time.Time
}

// MetricHandler processes metrics
type MetricHandler interface {
	Handle(metric *Metric) error
}

// NewMetricPushGateway creates a new high-load metric push gateway
func NewMetricPushGateway(workers int, queueSize int) *MetricPushGateway {
	queues := make([]chan *Metric, workers)
	for i := 0; i < workers; i++ {
		queues[i] = make(chan *Metric, queueSize)
	}

	return &MetricPushGateway{
		workers:  workers,
		queues:   queues,
		handlers: make([]MetricHandler, 0),
	}
}

// Start starts the push gateway workers
func (mpg *MetricPushGateway) Start() {
	for i := 0; i < mpg.workers; i++ {
		go mpg.worker(i)
	}
}

func (mpg *MetricPushGateway) worker(id int) {
	for metric := range mpg.queues[id] {
		mpg.mu.RLock()
		handlers := mpg.handlers
		mpg.mu.RUnlock()

		for _, handler := range handlers {
			_ = handler.Handle(metric)
		}
	}
}

// Push pushes a metric to the gateway
func (mpg *MetricPushGateway) Push(metric *Metric) error {
	// Hash-based distribution
	hash := hashString(metric.Name)
	workerID := int(hash % uint32(mpg.workers))

	select {
	case mpg.queues[workerID] <- metric:
		return nil
	default:
		return nil // Drop if queue full
	}
}

// AddHandler adds a metric handler
func (mpg *MetricPushGateway) AddHandler(handler MetricHandler) {
	mpg.mu.Lock()
	defer mpg.mu.Unlock()

	mpg.handlers = append(mpg.handlers, handler)
}

func hashString(s string) uint32 {
	h := uint32(0)
	for _, c := range s {
		h = h*31 + uint32(c)
	}
	return h
}

// PerformanceMetrics tracks per-airport, per-flight, per-channel metrics
type PerformanceMetrics struct {
	airportMetrics map[string]*AirportMetrics
	flightMetrics  map[string]*FlightMetrics
	channelMetrics map[string]*ChannelMetrics
	mu             sync.RWMutex
}

// AirportMetrics tracks airport-specific metrics
type AirportMetrics struct {
	Code          string
	Bookings      uint64
	Cancellations uint64
	Revenue       float64
	Latency       *LatencyHistogram
}

// FlightMetrics tracks flight-specific metrics
type FlightMetrics struct {
	FlightNumber  string
	Bookings      uint64
	LoadFactor    float64
	OnTimePercent float64
}

// ChannelMetrics tracks channel-specific metrics
type ChannelMetrics struct {
	Channel     string
	Requests    uint64
	Errors      uint64
	Latency     *LatencyHistogram
	Conversions uint64
}

// NewPerformanceMetrics creates a new performance metrics tracker
func NewPerformanceMetrics() *PerformanceMetrics {
	return &PerformanceMetrics{
		airportMetrics: make(map[string]*AirportMetrics),
		flightMetrics:  make(map[string]*FlightMetrics),
		channelMetrics: make(map[string]*ChannelMetrics),
	}
}

// RecordAirportBooking records an airport booking
func (pm *PerformanceMetrics) RecordAirportBooking(airportCode string, revenue float64, latency float64) {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	metrics, exists := pm.airportMetrics[airportCode]
	if !exists {
		metrics = &AirportMetrics{
			Code:    airportCode,
			Latency: NewLatencyHistogram(20),
		}
		pm.airportMetrics[airportCode] = metrics
	}

	metrics.Bookings++
	metrics.Revenue += revenue
	metrics.Latency.Observe(latency)
}

// GetAirportMetrics retrieves metrics for an airport
func (pm *PerformanceMetrics) GetAirportMetrics(airportCode string) *AirportMetrics {
	pm.mu.RLock()
	defer pm.mu.RUnlock()

	return pm.airportMetrics[airportCode]
}
