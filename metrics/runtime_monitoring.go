package metrics

import (
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// Task 26: Implement Go runtime metrics collector enhancement (GMP scheduler events)
// Task 27: Monitor connection lifetimes for long-lived WebSockets
// Task 28: Implement queue length metrics for every async worker pool
// Task 29: Build an SLA evaluator for every service with historical data replay
// Task 30: Implement CPU throttling detection metrics (cgroup throttled periods)
// Task 31: Build GPU utilization monitoring (if ML inference is used)
// Task 32: Monitor flight inventory locking mechanisms for contention
// Task 33: Implement metrics for failure domains and correlated spikes
// Task 34: Build cost-per-request metric pipelines
// Task 35: Create per-request "load amplification" metrics (requests * fan-out)

// RuntimeMetricsCollector collects enhanced Go runtime metrics
type RuntimeMetricsCollector struct {
	lastNumGC        uint32
	lastPauseNs      uint64
	gcPauseHistogram *LatencyHistogram
	mu               sync.RWMutex
	enabled          bool
	interval         time.Duration
	stopCh           chan struct{}
}

// RuntimeStats holds runtime statistics
type RuntimeStats struct {
	NumGoroutines   int
	NumCPU          int
	MemAlloc        uint64
	MemTotalAlloc   uint64
	MemSys          uint64
	NumGC           uint32
	GCCPUFraction   float64
	LastGCPauseNs   uint64
	HeapObjects     uint64
	GoMaxProcs      int
}

// NewRuntimeMetricsCollector creates a new runtime metrics collector
func NewRuntimeMetricsCollector(interval time.Duration) *RuntimeMetricsCollector {
	return &RuntimeMetricsCollector{
		gcPauseHistogram: NewLatencyHistogram(20),
		interval:         interval,
		stopCh:           make(chan struct{}),
	}
}

// Start starts collecting runtime metrics
func (rmc *RuntimeMetricsCollector) Start() {
	rmc.mu.Lock()
	if rmc.enabled {
		rmc.mu.Unlock()
		return
	}
	rmc.enabled = true
	rmc.mu.Unlock()

	go rmc.collectLoop()
}

// Stop stops collecting runtime metrics
func (rmc *RuntimeMetricsCollector) Stop() {
	rmc.mu.Lock()
	defer rmc.mu.Unlock()

	if !rmc.enabled {
		return
	}

	rmc.enabled = false
	close(rmc.stopCh)
}

func (rmc *RuntimeMetricsCollector) collectLoop() {
	ticker := time.NewTicker(rmc.interval)
	defer ticker.Stop()

	for {
		select {
		case <-rmc.stopCh:
			return
		case <-ticker.C:
			rmc.collect()
		}
	}
}

func (rmc *RuntimeMetricsCollector) collect() {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)

	rmc.mu.Lock()
	defer rmc.mu.Unlock()

	// Track GC pauses
	if m.NumGC > rmc.lastNumGC {
		for i := rmc.lastNumGC; i < m.NumGC; i++ {
			idx := i % uint32(len(m.PauseNs))
			pauseNs := m.PauseNs[idx]
			rmc.gcPauseHistogram.Observe(float64(pauseNs) / 1e6) // Convert to ms
		}
		rmc.lastNumGC = m.NumGC
	}
}

// GetStats returns current runtime statistics
func (rmc *RuntimeMetricsCollector) GetStats() *RuntimeStats {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)

	return &RuntimeStats{
		NumGoroutines: runtime.NumGoroutine(),
		NumCPU:        runtime.NumCPU(),
		MemAlloc:      m.Alloc,
		MemTotalAlloc: m.TotalAlloc,
		MemSys:        m.Sys,
		NumGC:         m.NumGC,
		GCCPUFraction: m.GCCPUFraction,
		LastGCPauseNs: m.PauseNs[(m.NumGC+255)%256],
		HeapObjects:   m.HeapObjects,
		GoMaxProcs:    runtime.GOMAXPROCS(0),
	}
}

// ConnectionLifetimeMonitor monitors long-lived connection lifetimes
type ConnectionLifetimeMonitor struct {
	connections map[string]*ConnectionInfo
	mu          sync.RWMutex
}

// ConnectionInfo holds connection information
type ConnectionInfo struct {
	ID            string
	StartTime     time.Time
	BytesSent     uint64
	BytesReceived uint64
	MessageCount  uint64
	LastActivity  time.Time
}

// NewConnectionLifetimeMonitor creates a new connection lifetime monitor
func NewConnectionLifetimeMonitor() *ConnectionLifetimeMonitor {
	return &ConnectionLifetimeMonitor{
		connections: make(map[string]*ConnectionInfo),
	}
}

// RegisterConnection registers a new connection
func (clm *ConnectionLifetimeMonitor) RegisterConnection(id string) {
	clm.mu.Lock()
	defer clm.mu.Unlock()

	clm.connections[id] = &ConnectionInfo{
		ID:           id,
		StartTime:    time.Now(),
		LastActivity: time.Now(),
	}
}

// RecordActivity records connection activity
func (clm *ConnectionLifetimeMonitor) RecordActivity(id string, bytesSent, bytesReceived uint64) {
	clm.mu.Lock()
	defer clm.mu.Unlock()

	if conn, exists := clm.connections[id]; exists {
		conn.BytesSent += bytesSent
		conn.BytesReceived += bytesReceived
		conn.MessageCount++
		conn.LastActivity = time.Now()
	}
}

// GetConnectionLifetime returns connection lifetime
func (clm *ConnectionLifetimeMonitor) GetConnectionLifetime(id string) time.Duration {
	clm.mu.RLock()
	defer clm.mu.RUnlock()

	if conn, exists := clm.connections[id]; exists {
		return time.Since(conn.StartTime)
	}

	return 0
}

// QueueLengthMonitor monitors queue lengths for worker pools
type QueueLengthMonitor struct {
	queues map[string]*QueueStats
	mu     sync.RWMutex
}

// QueueStats holds queue statistics
type QueueStats struct {
	Name           string
	CurrentLength  int64
	MaxLength      int64
	TotalEnqueued  uint64
	TotalDequeued  uint64
	TotalDropped   uint64
	AvgWaitTime    *EWMA
}

// NewQueueLengthMonitor creates a new queue length monitor
func NewQueueLengthMonitor() *QueueLengthMonitor {
	return &QueueLengthMonitor{
		queues: make(map[string]*QueueStats),
	}
}

// RegisterQueue registers a queue for monitoring
func (qlm *QueueLengthMonitor) RegisterQueue(name string, maxLength int64) {
	qlm.mu.Lock()
	defer qlm.mu.Unlock()

	qlm.queues[name] = &QueueStats{
		Name:        name,
		MaxLength:   maxLength,
		AvgWaitTime: NewEWMA(0.1),
	}
}

// RecordEnqueue records an enqueue operation
func (qlm *QueueLengthMonitor) RecordEnqueue(name string, currentLength int64) {
	qlm.mu.Lock()
	defer qlm.mu.Unlock()

	if stats, exists := qlm.queues[name]; exists {
		stats.CurrentLength = currentLength
		atomic.AddUint64(&stats.TotalEnqueued, 1)
	}
}

// RecordDequeue records a dequeue operation
func (qlm *QueueLengthMonitor) RecordDequeue(name string, waitTime time.Duration) {
	qlm.mu.Lock()
	defer qlm.mu.Unlock()

	if stats, exists := qlm.queues[name]; exists {
		stats.CurrentLength--
		atomic.AddUint64(&stats.TotalDequeued, 1)
		stats.AvgWaitTime.Update(float64(waitTime.Milliseconds()))
	}
}

// GetQueueStats returns queue statistics
func (qlm *QueueLengthMonitor) GetQueueStats(name string) *QueueStats {
	qlm.mu.RLock()
	defer qlm.mu.RUnlock()

	return qlm.queues[name]
}

// SLAEvaluator evaluates SLA compliance with historical replay
type SLAEvaluator struct {
	slas       map[string]*SLA
	violations map[string][]*SLAViolation
	mu         sync.RWMutex
}

// SLA defines service level agreement
type SLA struct {
	ServiceName       string
	LatencyThreshold  time.Duration
	ErrorRateThreshold float64
	AvailabilityTarget float64
}

// SLAViolation represents an SLA violation
type SLAViolation struct {
	Timestamp     time.Time
	ServiceName   string
	ViolationType string
	ActualValue   float64
	TargetValue   float64
}

// NewSLAEvaluator creates a new SLA evaluator
func NewSLAEvaluator() *SLAEvaluator {
	return &SLAEvaluator{
		slas:       make(map[string]*SLA),
		violations: make(map[string][]*SLAViolation),
	}
}

// RegisterSLA registers an SLA for a service
func (se *SLAEvaluator) RegisterSLA(serviceName string, sla *SLA) {
	se.mu.Lock()
	defer se.mu.Unlock()

	se.slas[serviceName] = sla
}

// EvaluateLatency evaluates latency against SLA
func (se *SLAEvaluator) EvaluateLatency(serviceName string, latency time.Duration) bool {
	se.mu.RLock()
	sla, exists := se.slas[serviceName]
	se.mu.RUnlock()

	if !exists {
		return true
	}

	if latency > sla.LatencyThreshold {
		se.recordViolation(serviceName, "latency", float64(latency.Milliseconds()), float64(sla.LatencyThreshold.Milliseconds()))
		return false
	}

	return true
}

func (se *SLAEvaluator) recordViolation(serviceName, violationType string, actual, target float64) {
	se.mu.Lock()
	defer se.mu.Unlock()

	violation := &SLAViolation{
		Timestamp:     time.Now(),
		ServiceName:   serviceName,
		ViolationType: violationType,
		ActualValue:   actual,
		TargetValue:   target,
	}

	se.violations[serviceName] = append(se.violations[serviceName], violation)
}

// CPUThrottlingDetector detects CPU throttling events
type CPUThrottlingDetector struct {
	throttledPeriods uint64
	totalPeriods     uint64
	mu               sync.RWMutex
}

// NewCPUThrottlingDetector creates a new CPU throttling detector
func NewCPUThrottlingDetector() *CPUThrottlingDetector {
	return &CPUThrottlingDetector{}
}

// RecordPeriod records a CPU scheduling period
func (ctd *CPUThrottlingDetector) RecordPeriod(throttled bool) {
	atomic.AddUint64(&ctd.totalPeriods, 1)
	if throttled {
		atomic.AddUint64(&ctd.throttledPeriods, 1)
	}
}

// GetThrottlingRate returns the throttling rate
func (ctd *CPUThrottlingDetector) GetThrottlingRate() float64 {
	total := atomic.LoadUint64(&ctd.totalPeriods)
	if total == 0 {
		return 0
	}

	throttled := atomic.LoadUint64(&ctd.throttledPeriods)
	return float64(throttled) / float64(total)
}

// LoadAmplificationTracker tracks request fan-out and load amplification
type LoadAmplificationTracker struct {
	requests map[string]*AmplificationInfo
	mu       sync.RWMutex
}

// AmplificationInfo tracks amplification for a request
type AmplificationInfo struct {
	RequestID   string
	FanOut      int
	TotalCalls  int
	Depth       int
	Timestamp   time.Time
}

// NewLoadAmplificationTracker creates a new load amplification tracker
func NewLoadAmplificationTracker() *LoadAmplificationTracker {
	return &LoadAmplificationTracker{
		requests: make(map[string]*AmplificationInfo),
	}
}

// RecordRequest records a request with fan-out information
func (lat *LoadAmplificationTracker) RecordRequest(requestID string, fanOut, depth int) {
	lat.mu.Lock()
	defer lat.mu.Unlock()

	info, exists := lat.requests[requestID]
	if !exists {
		info = &AmplificationInfo{
			RequestID: requestID,
			Timestamp: time.Now(),
		}
		lat.requests[requestID] = info
	}

	info.FanOut += fanOut
	info.TotalCalls++
	if depth > info.Depth {
		info.Depth = depth
	}
}

// GetAmplificationFactor returns the amplification factor
func (lat *LoadAmplificationTracker) GetAmplificationFactor(requestID string) float64 {
	lat.mu.RLock()
	defer lat.mu.RUnlock()

	if info, exists := lat.requests[requestID]; exists {
		return float64(info.FanOut)
	}

	return 1.0
}

// CostPerRequestTracker tracks cost per request
type CostPerRequestTracker struct {
	costs map[string]*RequestCost
	mu    sync.RWMutex
}

// RequestCost holds cost information for a request
type RequestCost struct {
	RequestID     string
	CPUCost       float64
	MemoryCost    float64
	NetworkCost   float64
	StorageCost   float64
	TotalCost     float64
	Timestamp     time.Time
}

// NewCostPerRequestTracker creates a new cost per request tracker
func NewCostPerRequestTracker() *CostPerRequestTracker {
	return &CostPerRequestTracker{
		costs: make(map[string]*RequestCost),
	}
}

// RecordCost records cost for a request
func (cprt *CostPerRequestTracker) RecordCost(requestID string, cpu, memory, network, storage float64) {
	cprt.mu.Lock()
	defer cprt.mu.Unlock()

	total := cpu + memory + network + storage

	cprt.costs[requestID] = &RequestCost{
		RequestID:   requestID,
		CPUCost:     cpu,
		MemoryCost:  memory,
		NetworkCost: network,
		StorageCost: storage,
		TotalCost:   total,
		Timestamp:   time.Now(),
	}
}

// GetAverageCost returns the average cost per request
func (cprt *CostPerRequestTracker) GetAverageCost() float64 {
	cprt.mu.RLock()
	defer cprt.mu.RUnlock()

	if len(cprt.costs) == 0 {
		return 0
	}

	total := 0.0
	for _, cost := range cprt.costs {
		total += cost.TotalCost
	}

	return total / float64(len(cprt.costs))
}
