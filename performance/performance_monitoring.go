package performance

import (
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Task 91: Build full application-level p99, p99.9 latency prediction models
// Task 92: Implement async queue delay monitoring (lag, throughput, stall detection)
// Task 93: Build load-aware autoscalers tied to booking traffic
// Task 94: Model peak-hour airline load with predictive scaling
// Task 95: Build CPU headroom predictors per microservice
// Task 96: Implement memory fragmentation monitors in Go
// Task 97: Create network jitter and packet loss detectors for critical API clusters
// Task 98: Monitor MQ brokers (Kafka/Rabbit/NATS) for backpressure & consumer lag
// Task 99: Build a congestion control monitoring dashboard for high-QPS services
// Task 100: Implement real-time "system pressure index" combining CPU, mem, GC, net, queue load

// LatencyPredictor predicts p99 and p99.9 latencies
type LatencyPredictor struct {
	samples    []float64
	mu         sync.RWMutex
	windowSize int
	model      *PredictionModel
}

// PredictionModel holds prediction model parameters
type PredictionModel struct {
	Coefficients []float64
	Intercept    float64
}

// NewLatencyPredictor creates a new latency predictor
func NewLatencyPredictor(windowSize int) *LatencyPredictor {
	return &LatencyPredictor{
		samples:    make([]float64, 0, windowSize),
		windowSize: windowSize,
		model:      &PredictionModel{},
	}
}

// AddSample adds a latency sample
func (lp *LatencyPredictor) AddSample(latency float64) {
	lp.mu.Lock()
	defer lp.mu.Unlock()

	lp.samples = append(lp.samples, latency)

	// Keep window size
	if len(lp.samples) > lp.windowSize {
		lp.samples = lp.samples[len(lp.samples)-lp.windowSize:]
	}
}

// PredictP99 predicts p99 latency
func (lp *LatencyPredictor) PredictP99() float64 {
	lp.mu.RLock()
	defer lp.mu.RUnlock()

	if len(lp.samples) == 0 {
		return 0
	}

	sorted := make([]float64, len(lp.samples))
	copy(sorted, lp.samples)
	sort.Float64s(sorted)

	idx := int(float64(len(sorted)) * 0.99)
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}

	return sorted[idx]
}

// PredictP999 predicts p99.9 latency
func (lp *LatencyPredictor) PredictP999() float64 {
	lp.mu.RLock()
	defer lp.mu.RUnlock()

	if len(lp.samples) == 0 {
		return 0
	}

	sorted := make([]float64, len(lp.samples))
	copy(sorted, lp.samples)
	sort.Float64s(sorted)

	idx := int(float64(len(sorted)) * 0.999)
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}

	return sorted[idx]
}

// QueueDelayMonitor monitors async queue delays
type QueueDelayMonitor struct {
	queues map[string]*QueueMetrics
	mu     sync.RWMutex
}

// QueueMetrics holds queue performance metrics
type QueueMetrics struct {
	Name              string
	CurrentDepth      int64
	MaxDepth          int64
	Enqueued          uint64
	Dequeued          uint64
	AverageDelay      float64
	ThroughputPerSec  float64
	LastStallTime     time.Time
	StallDetected     bool
	ConsumerLag       int64
}

// NewQueueDelayMonitor creates a new queue delay monitor
func NewQueueDelayMonitor() *QueueDelayMonitor {
	return &QueueDelayMonitor{
		queues: make(map[string]*QueueMetrics),
	}
}

// RegisterQueue registers a queue for monitoring
func (qdm *QueueDelayMonitor) RegisterQueue(name string, maxDepth int64) {
	qdm.mu.Lock()
	defer qdm.mu.Unlock()

	qdm.queues[name] = &QueueMetrics{
		Name:     name,
		MaxDepth: maxDepth,
	}
}

// RecordEnqueue records an enqueue operation
func (qdm *QueueDelayMonitor) RecordEnqueue(name string, depth int64) {
	qdm.mu.Lock()
	defer qdm.mu.Unlock()

	if metrics, exists := qdm.queues[name]; exists {
		atomic.AddUint64(&metrics.Enqueued, 1)
		atomic.StoreInt64(&metrics.CurrentDepth, depth)

		// Detect stalls
		if depth >= metrics.MaxDepth*9/10 {
			metrics.StallDetected = true
			metrics.LastStallTime = time.Now()
		}
	}
}

// RecordDequeue records a dequeue operation
func (qdm *QueueDelayMonitor) RecordDequeue(name string, delay time.Duration) {
	qdm.mu.Lock()
	defer qdm.mu.Unlock()

	if metrics, exists := qdm.queues[name]; exists {
		atomic.AddUint64(&metrics.Dequeued, 1)
		atomic.AddInt64(&metrics.CurrentDepth, -1)

		// Update average delay (EWMA)
		alpha := 0.1
		metrics.AverageDelay = alpha*delay.Seconds() + (1-alpha)*metrics.AverageDelay
	}
}

// GetMetrics returns metrics for a queue
func (qdm *QueueDelayMonitor) GetMetrics(name string) *QueueMetrics {
	qdm.mu.RLock()
	defer qdm.mu.RUnlock()

	return qdm.queues[name]
}

// LoadAwareAutoscaler implements load-aware autoscaling
type LoadAwareAutoscaler struct {
	currentReplicas int32
	minReplicas     int32
	maxReplicas     int32
	targetLoad      float64
	currentLoad     float64
	mu              sync.RWMutex
	cooldown        time.Duration
	lastScale       time.Time
}

// NewLoadAwareAutoscaler creates a new load-aware autoscaler
func NewLoadAwareAutoscaler(min, max int32, targetLoad float64) *LoadAwareAutoscaler {
	return &LoadAwareAutoscaler{
		currentReplicas: min,
		minReplicas:     min,
		maxReplicas:     max,
		targetLoad:      targetLoad,
		cooldown:        time.Minute,
		lastScale:       time.Now(),
	}
}

// UpdateLoad updates current load
func (laa *LoadAwareAutoscaler) UpdateLoad(load float64) {
	laa.mu.Lock()
	defer laa.mu.Unlock()

	laa.currentLoad = load
}

// Scale calculates desired replica count
func (laa *LoadAwareAutoscaler) Scale() int32 {
	laa.mu.Lock()
	defer laa.mu.Unlock()

	// Check cooldown
	if time.Since(laa.lastScale) < laa.cooldown {
		return laa.currentReplicas
	}

	// Calculate desired replicas
	if laa.targetLoad == 0 {
		return laa.currentReplicas
	}

	ratio := laa.currentLoad / laa.targetLoad
	desired := int32(math.Ceil(float64(laa.currentReplicas) * ratio))

	// Clamp to min/max
	if desired < laa.minReplicas {
		desired = laa.minReplicas
	}
	if desired > laa.maxReplicas {
		desired = laa.maxReplicas
	}

	// Only scale if change is significant
	if desired != laa.currentReplicas {
		laa.currentReplicas = desired
		laa.lastScale = time.Now()
	}

	return laa.currentReplicas
}

// PeakLoadPredictor predicts peak load with time series analysis
type PeakLoadPredictor struct {
	historicalLoad map[int]*HourlyLoad // hour -> load
	mu             sync.RWMutex
}

// HourlyLoad holds load data for an hour
type HourlyLoad struct {
	Hour        int
	AverageLoad float64
	MaxLoad     float64
	Samples     []float64
}

// NewPeakLoadPredictor creates a new peak load predictor
func NewPeakLoadPredictor() *PeakLoadPredictor {
	return &PeakLoadPredictor{
		historicalLoad: make(map[int]*HourlyLoad),
	}
}

// RecordLoad records load for current hour
func (plp *PeakLoadPredictor) RecordLoad(load float64) {
	plp.mu.Lock()
	defer plp.mu.Unlock()

	hour := time.Now().Hour()

	hourlyLoad, exists := plp.historicalLoad[hour]
	if !exists {
		hourlyLoad = &HourlyLoad{
			Hour:    hour,
			Samples: make([]float64, 0),
		}
		plp.historicalLoad[hour] = hourlyLoad
	}

	hourlyLoad.Samples = append(hourlyLoad.Samples, load)

	// Update statistics
	sum := 0.0
	max := 0.0
	for _, sample := range hourlyLoad.Samples {
		sum += sample
		if sample > max {
			max = sample
		}
	}

	hourlyLoad.AverageLoad = sum / float64(len(hourlyLoad.Samples))
	hourlyLoad.MaxLoad = max
}

// PredictPeakLoad predicts peak load for an hour
func (plp *PeakLoadPredictor) PredictPeakLoad(hour int) float64 {
	plp.mu.RLock()
	defer plp.mu.RUnlock()

	if hourlyLoad, exists := plp.historicalLoad[hour]; exists {
		// Use max load with safety margin
		return hourlyLoad.MaxLoad * 1.2
	}

	return 0
}

// CPUHeadroomPredictor predicts CPU headroom
type CPUHeadroomPredictor struct {
	cpuUsageHistory []float64
	mu              sync.RWMutex
	windowSize      int
}

// NewCPUHeadroomPredictor creates a new CPU headroom predictor
func NewCPUHeadroomPredictor(windowSize int) *CPUHeadroomPredictor {
	return &CPUHeadroomPredictor{
		cpuUsageHistory: make([]float64, 0, windowSize),
		windowSize:      windowSize,
	}
}

// RecordCPUUsage records CPU usage
func (chp *CPUHeadroomPredictor) RecordCPUUsage(usage float64) {
	chp.mu.Lock()
	defer chp.mu.Unlock()

	chp.cpuUsageHistory = append(chp.cpuUsageHistory, usage)

	if len(chp.cpuUsageHistory) > chp.windowSize {
		chp.cpuUsageHistory = chp.cpuUsageHistory[len(chp.cpuUsageHistory)-chp.windowSize:]
	}
}

// PredictHeadroom predicts remaining CPU headroom
func (chp *CPUHeadroomPredictor) PredictHeadroom() float64 {
	chp.mu.RLock()
	defer chp.mu.RUnlock()

	if len(chp.cpuUsageHistory) == 0 {
		return 100.0
	}

	// Calculate average usage
	sum := 0.0
	for _, usage := range chp.cpuUsageHistory {
		sum += usage
	}

	avgUsage := sum / float64(len(chp.cpuUsageHistory))

	return 100.0 - avgUsage
}

// MemoryFragmentationMonitor monitors memory fragmentation
type MemoryFragmentationMonitor struct {
	allocatedBytes   uint64
	inUseBytes       uint64
	fragmentationPct float64
	mu               sync.RWMutex
}

// NewMemoryFragmentationMonitor creates a new memory fragmentation monitor
func NewMemoryFragmentationMonitor() *MemoryFragmentationMonitor {
	return &MemoryFragmentationMonitor{}
}

// RecordMemoryStats records memory statistics
func (mfm *MemoryFragmentationMonitor) RecordMemoryStats(allocated, inUse uint64) {
	mfm.mu.Lock()
	defer mfm.mu.Unlock()

	atomic.StoreUint64(&mfm.allocatedBytes, allocated)
	atomic.StoreUint64(&mfm.inUseBytes, inUse)

	if allocated > 0 {
		mfm.fragmentationPct = float64(allocated-inUse) / float64(allocated) * 100.0
	}
}

// GetFragmentation returns fragmentation percentage
func (mfm *MemoryFragmentationMonitor) GetFragmentation() float64 {
	mfm.mu.RLock()
	defer mfm.mu.RUnlock()

	return mfm.fragmentationPct
}

// NetworkJitterDetector detects network jitter and packet loss
type NetworkJitterDetector struct {
	latencySamples []time.Duration
	packetLoss     float64
	mu             sync.RWMutex
	windowSize     int
}

// NewNetworkJitterDetector creates a new network jitter detector
func NewNetworkJitterDetector(windowSize int) *NetworkJitterDetector {
	return &NetworkJitterDetector{
		latencySamples: make([]time.Duration, 0, windowSize),
		windowSize:     windowSize,
	}
}

// RecordLatency records network latency
func (njd *NetworkJitterDetector) RecordLatency(latency time.Duration) {
	njd.mu.Lock()
	defer njd.mu.Unlock()

	njd.latencySamples = append(njd.latencySamples, latency)

	if len(njd.latencySamples) > njd.windowSize {
		njd.latencySamples = njd.latencySamples[len(njd.latencySamples)-njd.windowSize:]
	}
}

// CalculateJitter calculates network jitter
func (njd *NetworkJitterDetector) CalculateJitter() time.Duration {
	njd.mu.RLock()
	defer njd.mu.RUnlock()

	if len(njd.latencySamples) < 2 {
		return 0
	}

	// Calculate variance
	sum := time.Duration(0)
	for _, sample := range njd.latencySamples {
		sum += sample
	}
	mean := sum / time.Duration(len(njd.latencySamples))

	variance := float64(0)
	for _, sample := range njd.latencySamples {
		diff := float64(sample - mean)
		variance += diff * diff
	}
	variance /= float64(len(njd.latencySamples))

	return time.Duration(math.Sqrt(variance))
}

// MQBrokerMonitor monitors message queue brokers
type MQBrokerMonitor struct {
	topics map[string]*TopicMetrics
	mu     sync.RWMutex
}

// TopicMetrics holds topic metrics
type TopicMetrics struct {
	TopicName      string
	ProducerRate   float64
	ConsumerRate   float64
	ConsumerLag    int64
	BackpressureDetected bool
	LastUpdate     time.Time
}

// NewMQBrokerMonitor creates a new MQ broker monitor
func NewMQBrokerMonitor() *MQBrokerMonitor {
	return &MQBrokerMonitor{
		topics: make(map[string]*TopicMetrics),
	}
}

// UpdateMetrics updates metrics for a topic
func (mqm *MQBrokerMonitor) UpdateMetrics(topic string, producerRate, consumerRate float64, lag int64) {
	mqm.mu.Lock()
	defer mqm.mu.Unlock()

	metrics, exists := mqm.topics[topic]
	if !exists {
		metrics = &TopicMetrics{
			TopicName: topic,
		}
		mqm.topics[topic] = metrics
	}

	metrics.ProducerRate = producerRate
	metrics.ConsumerRate = consumerRate
	metrics.ConsumerLag = lag
	metrics.BackpressureDetected = producerRate > consumerRate*2
	metrics.LastUpdate = time.Now()
}

// GetMetrics returns metrics for a topic
func (mqm *MQBrokerMonitor) GetMetrics(topic string) *TopicMetrics {
	mqm.mu.RLock()
	defer mqm.mu.RUnlock()

	return mqm.topics[topic]
}

// CongestionMonitor monitors system congestion
type CongestionMonitor struct {
	qps            float64
	errorRate      float64
	latencyP99     time.Duration
	congestionLevel float64
	mu             sync.RWMutex
}

// NewCongestionMonitor creates a new congestion monitor
func NewCongestionMonitor() *CongestionMonitor {
	return &CongestionMonitor{}
}

// UpdateMetrics updates congestion metrics
func (cm *CongestionMonitor) UpdateMetrics(qps, errorRate float64, latencyP99 time.Duration) {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	cm.qps = qps
	cm.errorRate = errorRate
	cm.latencyP99 = latencyP99

	// Calculate congestion level (0-1)
	latencyScore := math.Min(1.0, float64(latencyP99.Milliseconds())/1000.0)
	errorScore := math.Min(1.0, errorRate*10)

	cm.congestionLevel = (latencyScore*0.6 + errorScore*0.4)
}

// GetCongestionLevel returns current congestion level
func (cm *CongestionMonitor) GetCongestionLevel() float64 {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	return cm.congestionLevel
}

// SystemPressureIndex calculates real-time system pressure
type SystemPressureIndex struct {
	cpuUsage        float64
	memoryUsage     float64
	gcPausePct      float64
	networkUtilPct  float64
	queueDepthPct   float64
	pressureIndex   float64
	mu              sync.RWMutex
}

// NewSystemPressureIndex creates a new system pressure index
func NewSystemPressureIndex() *SystemPressureIndex {
	return &SystemPressureIndex{}
}

// UpdateMetrics updates all system metrics
func (spi *SystemPressureIndex) UpdateMetrics(cpu, memory, gcPause, network, queueDepth float64) {
	spi.mu.Lock()
	defer spi.mu.Unlock()

	spi.cpuUsage = cpu
	spi.memoryUsage = memory
	spi.gcPausePct = gcPause
	spi.networkUtilPct = network
	spi.queueDepthPct = queueDepth

	// Calculate weighted pressure index
	spi.pressureIndex = (cpu*0.3 +
		memory*0.25 +
		gcPause*0.2 +
		network*0.15 +
		queueDepth*0.1)
}

// GetPressureIndex returns current pressure index (0-100)
func (spi *SystemPressureIndex) GetPressureIndex() float64 {
	spi.mu.RLock()
	defer spi.mu.RUnlock()

	return spi.pressureIndex
}

// GetPressureLevel returns pressure level category
func (spi *SystemPressureIndex) GetPressureLevel() string {
	pressure := spi.GetPressureIndex()

	if pressure < 30 {
		return "low"
	} else if pressure < 60 {
		return "medium"
	} else if pressure < 80 {
		return "high"
	} else {
		return "critical"
	}
}

// IsOverloaded checks if system is overloaded
func (spi *SystemPressureIndex) IsOverloaded() bool {
	return spi.GetPressureIndex() > 80
}
