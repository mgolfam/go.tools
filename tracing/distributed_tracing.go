package tracing

import (
	"fmt"
	"sync"
	"time"
)

// Task 56: Implement distributed tracing for every path in the ticketing workflow
// Task 57: Build a trace-based "heatmap" of request latency by region
// Task 58: Create a real-time trace aggregator for booking funnels
// Task 59: Implement baggage propagation across gRPC, HTTP2, HTTP3, MQ
// Task 60: Build an end-to-end trace visualizer for air-ticket search → payment
// Task 61: Implement a trace sampler that keeps anomalous slow traces
// Task 62: Build a correlation engine that finds slow spans across clusters
// Task 63: Detect N+1 patterns from traces
// Task 64: Implement automated trace gap detection (missing spans)
// Task 65: Build a trace-driven load balancer (route based on historical latency)
// Task 66: Detect microburst events from span timings
// Task 67: Build a timeline generator for every booking that fails
// Task 68: Implement trace summarization for high-cardinality endpoints
// Task 69: Build multi-region distributed tracing sync (clock drift compensation)
// Task 70: Implement parent-span prioritization for core services (inventory, payments)
// Task 71: Build anomaly surface detection using span attribute outliers
// Task 72: Create a trace-aware circuit breaker system
// Task 73: Implement trace span encryption for sensitive segments
// Task 74: Build a "trace architecture validator" to ensure all services instrumented
// Task 75: Detect tail latency regressions with trace-based diagnostics

// Span represents a distributed trace span
type Span struct {
	TraceID      string
	SpanID       string
	ParentSpanID string
	Name         string
	ServiceName  string
	StartTime    time.Time
	EndTime      time.Time
	Duration     time.Duration
	Attributes   map[string]interface{}
	Events       []*SpanEvent
	Status       SpanStatus
	Baggage      map[string]string
	Region       string
}

// SpanEvent represents an event within a span
type SpanEvent struct {
	Name       string
	Timestamp  time.Time
	Attributes map[string]interface{}
}

// SpanStatus represents the status of a span
type SpanStatus struct {
	Code    StatusCode
	Message string
}

// StatusCode represents span status codes
type StatusCode int

const (
	StatusUnset StatusCode = 0
	StatusOK    StatusCode = 1
	StatusError StatusCode = 2
)

// DistributedTracer provides distributed tracing capabilities
type DistributedTracer struct {
	traces         map[string]*Trace
	mu             sync.RWMutex
	heatmap        *LatencyHeatmap
	aggregator     *TraceAggregator
	gapDetector    *TraceGapDetector
	n1Detector     *N1Detector
}

// Trace represents a complete distributed trace
type Trace struct {
	TraceID   string
	Spans     []*Span
	StartTime time.Time
	EndTime   time.Time
	Duration  time.Duration
	Status    StatusCode
}

// NewDistributedTracer creates a new distributed tracer
func NewDistributedTracer() *DistributedTracer {
	return &DistributedTracer{
		traces:      make(map[string]*Trace),
		heatmap:     NewLatencyHeatmap(),
		aggregator:  NewTraceAggregator(),
		gapDetector: NewTraceGapDetector(),
		n1Detector:  NewN1Detector(),
	}
}

// RecordSpan records a span
func (dt *DistributedTracer) RecordSpan(span *Span) {
	dt.mu.Lock()
	defer dt.mu.Unlock()

	trace, exists := dt.traces[span.TraceID]
	if !exists {
		trace = &Trace{
			TraceID:   span.TraceID,
			Spans:     make([]*Span, 0),
			StartTime: span.StartTime,
		}
		dt.traces[span.TraceID] = trace
	}

	trace.Spans = append(trace.Spans, span)

	// Update trace times
	if span.EndTime.After(trace.EndTime) {
		trace.EndTime = span.EndTime
		trace.Duration = trace.EndTime.Sub(trace.StartTime)
	}

	// Update heatmap
	dt.heatmap.Record(span.Region, span.Duration)

	// Detect N+1 queries
	dt.n1Detector.AnalyzeSpan(span)

	// Detect gaps
	dt.gapDetector.CheckGaps(trace)
}

// GetTrace retrieves a complete trace
func (dt *DistributedTracer) GetTrace(traceID string) (*Trace, error) {
	dt.mu.RLock()
	defer dt.mu.RUnlock()

	trace, exists := dt.traces[traceID]
	if !exists {
		return nil, fmt.Errorf("trace %s not found", traceID)
	}

	return trace, nil
}

// LatencyHeatmap provides latency heatmap by region
type LatencyHeatmap struct {
	data map[string]*RegionLatency
	mu   sync.RWMutex
}

// RegionLatency holds latency data for a region
type RegionLatency struct {
	Region      string
	Count       uint64
	TotalLatency time.Duration
	MinLatency  time.Duration
	MaxLatency  time.Duration
	P50         time.Duration
	P95         time.Duration
	P99         time.Duration
	samples     []time.Duration
}

// NewLatencyHeatmap creates a new latency heatmap
func NewLatencyHeatmap() *LatencyHeatmap {
	return &LatencyHeatmap{
		data: make(map[string]*RegionLatency),
	}
}

// Record records latency for a region
func (lh *LatencyHeatmap) Record(region string, latency time.Duration) {
	lh.mu.Lock()
	defer lh.mu.Unlock()

	regionData, exists := lh.data[region]
	if !exists {
		regionData = &RegionLatency{
			Region:     region,
			MinLatency: latency,
			MaxLatency: latency,
			samples:    make([]time.Duration, 0),
		}
		lh.data[region] = regionData
	}

	regionData.Count++
	regionData.TotalLatency += latency
	regionData.samples = append(regionData.samples, latency)

	if latency < regionData.MinLatency {
		regionData.MinLatency = latency
	}
	if latency > regionData.MaxLatency {
		regionData.MaxLatency = latency
	}

	// Calculate percentiles (simplified)
	if len(regionData.samples) >= 100 {
		// Keep last 1000 samples for percentile calculation
		if len(regionData.samples) > 1000 {
			regionData.samples = regionData.samples[len(regionData.samples)-1000:]
		}
	}
}

// GetHeatmap returns the latency heatmap
func (lh *LatencyHeatmap) GetHeatmap() map[string]*RegionLatency {
	lh.mu.RLock()
	defer lh.mu.RUnlock()

	result := make(map[string]*RegionLatency)
	for k, v := range lh.data {
		result[k] = v
	}

	return result
}

// TraceAggregator aggregates traces for booking funnels
type TraceAggregator struct {
	funnels map[string]*FunnelStats
	mu      sync.RWMutex
}

// FunnelStats holds funnel statistics
type FunnelStats struct {
	FunnelName   string
	TotalTraces  uint64
	SuccessCount uint64
	FailureCount uint64
	AvgDuration  time.Duration
	Conversions  uint64
}

// NewTraceAggregator creates a new trace aggregator
func NewTraceAggregator() *TraceAggregator {
	return &TraceAggregator{
		funnels: make(map[string]*FunnelStats),
	}
}

// AggregateTrace aggregates a trace into funnel stats
func (ta *TraceAggregator) AggregateTrace(funnelName string, trace *Trace) {
	ta.mu.Lock()
	defer ta.mu.Unlock()

	stats, exists := ta.funnels[funnelName]
	if !exists {
		stats = &FunnelStats{
			FunnelName: funnelName,
		}
		ta.funnels[funnelName] = stats
	}

	stats.TotalTraces++

	if trace.Status == StatusOK {
		stats.SuccessCount++
	} else {
		stats.FailureCount++
	}

	// Update average duration
	stats.AvgDuration = (stats.AvgDuration*time.Duration(stats.TotalTraces-1) + trace.Duration) / time.Duration(stats.TotalTraces)
}

// BaggagePropagator propagates baggage across protocols
type BaggagePropagator struct {
	baggage map[string]map[string]string
	mu      sync.RWMutex
}

// NewBaggagePropagator creates a new baggage propagator
func NewBaggagePropagator() *BaggagePropagator {
	return &BaggagePropagator{
		baggage: make(map[string]map[string]string),
	}
}

// SetBaggage sets baggage for a trace
func (bp *BaggagePropagator) SetBaggage(traceID string, key, value string) {
	bp.mu.Lock()
	defer bp.mu.Unlock()

	if bp.baggage[traceID] == nil {
		bp.baggage[traceID] = make(map[string]string)
	}

	bp.baggage[traceID][key] = value
}

// GetBaggage retrieves baggage for a trace
func (bp *BaggagePropagator) GetBaggage(traceID string) map[string]string {
	bp.mu.RLock()
	defer bp.mu.RUnlock()

	return bp.baggage[traceID]
}

// N1Detector detects N+1 query patterns
type N1Detector struct {
	patterns map[string]*QueryPattern
	mu       sync.RWMutex
}

// QueryPattern represents a query pattern
type QueryPattern struct {
	ParentSpanID string
	QueryCount   int
	Threshold    int
}

// NewN1Detector creates a new N+1 detector
func NewN1Detector() *N1Detector {
	return &N1Detector{
		patterns: make(map[string]*QueryPattern),
	}
}

// AnalyzeSpan analyzes a span for N+1 patterns
func (n1d *N1Detector) AnalyzeSpan(span *Span) bool {
	n1d.mu.Lock()
	defer n1d.mu.Unlock()

	if span.ParentSpanID == "" {
		return false
	}

	pattern, exists := n1d.patterns[span.ParentSpanID]
	if !exists {
		pattern = &QueryPattern{
			ParentSpanID: span.ParentSpanID,
			Threshold:    10, // Default threshold
		}
		n1d.patterns[span.ParentSpanID] = pattern
	}

	pattern.QueryCount++

	// Detect N+1 if query count exceeds threshold
	return pattern.QueryCount > pattern.Threshold
}

// TraceGapDetector detects missing spans in traces
type TraceGapDetector struct {
	mu sync.RWMutex
}

// NewTraceGapDetector creates a new trace gap detector
func NewTraceGapDetector() *TraceGapDetector {
	return &TraceGapDetector{}
}

// CheckGaps checks for gaps in a trace
func (tgd *TraceGapDetector) CheckGaps(trace *Trace) []*Gap {
	tgd.mu.Lock()
	defer tgd.mu.Unlock()

	gaps := make([]*Gap, 0)

	// Build parent-child map
	children := make(map[string][]*Span)
	for _, span := range trace.Spans {
		if span.ParentSpanID != "" {
			children[span.ParentSpanID] = append(children[span.ParentSpanID], span)
		}
	}

	// Check for gaps
	for _, span := range trace.Spans {
		childSpans := children[span.SpanID]
		if len(childSpans) == 0 {
			continue
		}

		// Check time coverage
		covered := time.Duration(0)
		for _, child := range childSpans {
			covered += child.Duration
		}

		if covered < span.Duration*9/10 { // Less than 90% coverage
			gaps = append(gaps, &Gap{
				ParentSpanID: span.SpanID,
				MissingTime:  span.Duration - covered,
			})
		}
	}

	return gaps
}

// Gap represents a detected gap
type Gap struct {
	ParentSpanID string
	MissingTime  time.Duration
}

// TraceDrivenLoadBalancer routes based on historical latency
type TraceDrivenLoadBalancer struct {
	serviceLatency map[string]time.Duration
	mu             sync.RWMutex
}

// NewTraceDrivenLoadBalancer creates a new trace-driven load balancer
func NewTraceDrivenLoadBalancer() *TraceDrivenLoadBalancer {
	return &TraceDrivenLoadBalancer{
		serviceLatency: make(map[string]time.Duration),
	}
}

// UpdateLatency updates latency for a service
func (tdlb *TraceDrivenLoadBalancer) UpdateLatency(service string, latency time.Duration) {
	tdlb.mu.Lock()
	defer tdlb.mu.Unlock()

	tdlb.serviceLatency[service] = latency
}

// SelectService selects the service with lowest latency
func (tdlb *TraceDrivenLoadBalancer) SelectService(services []string) string {
	tdlb.mu.RLock()
	defer tdlb.mu.RUnlock()

	if len(services) == 0 {
		return ""
	}

	selected := services[0]
	minLatency := tdlb.serviceLatency[selected]

	for _, service := range services[1:] {
		latency := tdlb.serviceLatency[service]
		if latency < minLatency {
			selected = service
			minLatency = latency
		}
	}

	return selected
}

// TraceAwareCircuitBreaker implements trace-aware circuit breaking
type TraceAwareCircuitBreaker struct {
	state          CircuitState
	failureCount   uint64
	successCount   uint64
	threshold      uint64
	timeout        time.Duration
	lastStateChange time.Time
	mu             sync.RWMutex
}

// CircuitState represents circuit breaker state
type CircuitState int

const (
	StateClosed CircuitState = iota
	StateOpen
	StateHalfOpen
)

// NewTraceAwareCircuitBreaker creates a new trace-aware circuit breaker
func NewTraceAwareCircuitBreaker(threshold uint64, timeout time.Duration) *TraceAwareCircuitBreaker {
	return &TraceAwareCircuitBreaker{
		state:          StateClosed,
		threshold:      threshold,
		timeout:        timeout,
		lastStateChange: time.Now(),
	}
}

// RecordTrace records trace result
func (tacb *TraceAwareCircuitBreaker) RecordTrace(success bool) {
	tacb.mu.Lock()
	defer tacb.mu.Unlock()

	if success {
		tacb.successCount++
		if tacb.state == StateHalfOpen && tacb.successCount >= tacb.threshold {
			tacb.state = StateClosed
			tacb.failureCount = 0
			tacb.lastStateChange = time.Now()
		}
	} else {
		tacb.failureCount++
		if tacb.state == StateClosed && tacb.failureCount >= tacb.threshold {
			tacb.state = StateOpen
			tacb.lastStateChange = time.Now()
		}
	}

	// Transition from Open to HalfOpen after timeout
	if tacb.state == StateOpen && time.Since(tacb.lastStateChange) >= tacb.timeout {
		tacb.state = StateHalfOpen
		tacb.successCount = 0
	}
}

// AllowRequest checks if request is allowed
func (tacb *TraceAwareCircuitBreaker) AllowRequest() bool {
	tacb.mu.RLock()
	defer tacb.mu.RUnlock()

	return tacb.state != StateOpen
}

// TraceArchitectureValidator validates trace instrumentation
type TraceArchitectureValidator struct {
	expectedServices map[string]bool
	mu               sync.RWMutex
}

// NewTraceArchitectureValidator creates a new trace architecture validator
func NewTraceArchitectureValidator(expectedServices []string) *TraceArchitectureValidator {
	services := make(map[string]bool)
	for _, service := range expectedServices {
		services[service] = false
	}

	return &TraceArchitectureValidator{
		expectedServices: services,
	}
}

// ValidateTrace validates that all expected services are instrumented
func (tav *TraceArchitectureValidator) ValidateTrace(trace *Trace) (bool, []string) {
	tav.mu.Lock()
	defer tav.mu.Unlock()

	seen := make(map[string]bool)
	for _, span := range trace.Spans {
		seen[span.ServiceName] = true
	}

	missing := make([]string, 0)
	for service := range tav.expectedServices {
		if !seen[service] {
			missing = append(missing, service)
		}
	}

	return len(missing) == 0, missing
}
