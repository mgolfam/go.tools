package optimization

import (
	"fmt"
	"hash/fnv"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

// Task 31: Adaptive Load-Shedding Engine
type LoadSheddingStrategy int

const (
	StrategyRejectNew LoadSheddingStrategy = iota
	StrategyDropOldest
	StrategyPriority
)

type LoadShedder struct {
	maxConcurrency int64
	current        atomic.Int64
	strategy       LoadSheddingStrategy
	mu             sync.RWMutex
}

func NewLoadShedder(maxConcurrency int64, strategy LoadSheddingStrategy) *LoadShedder {
	return &LoadShedder{
		maxConcurrency: maxConcurrency,
		strategy:       strategy,
	}
}

func (ls *LoadShedder) Acquire() bool {
	current := ls.current.Load()
	if current >= ls.maxConcurrency {
		return false
	}
	ls.current.Add(1)
	return true
}

func (ls *LoadShedder) Release() {
	ls.current.Add(-1)
}

func (ls *LoadShedder) CurrentLoad() int64 {
	return ls.current.Load()
}

func (ls *LoadShedder) AdjustLimit(newLimit int64) {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	ls.maxConcurrency = newLimit
}

// Task 32: Auto-Tuning Batched I/O System
type BatchConfig struct {
	MinSize      int
	MaxSize      int
	MaxLatency   time.Duration
	CurrentSize  atomic.Int32
}

type BatchedIO struct {
	config  *BatchConfig
	buffer  [][]byte
	mu      sync.Mutex
	pending chan []byte
	output  chan [][]byte
	stats   *BatchStats
}

type BatchStats struct {
	TotalBatches   atomic.Int64
	TotalItems     atomic.Int64
	AvgBatchSize   atomic.Int64
	AvgLatency     atomic.Int64
}

func NewBatchedIO(config *BatchConfig) *BatchedIO {
	bio := &BatchedIO{
		config:  config,
		buffer:  make([][]byte, 0, config.MaxSize),
		pending: make(chan []byte, 1000),
		output:  make(chan [][]byte, 10),
		stats:   &BatchStats{},
	}
	go bio.process()
	return bio
}

func (bio *BatchedIO) Write(data []byte) {
	bio.pending <- data
}

func (bio *BatchedIO) process() {
	ticker := time.NewTicker(bio.config.MaxLatency)
	defer ticker.Stop()

	for {
		select {
		case data := <-bio.pending:
			bio.mu.Lock()
			bio.buffer = append(bio.buffer, data)

			if len(bio.buffer) >= int(bio.config.CurrentSize.Load()) {
				bio.flush()
			}
			bio.mu.Unlock()

		case <-ticker.C:
			bio.mu.Lock()
			if len(bio.buffer) > 0 {
				bio.flush()
			}
			bio.mu.Unlock()
		}
	}
}

func (bio *BatchedIO) flush() {
	if len(bio.buffer) == 0 {
		return
	}

	batch := make([][]byte, len(bio.buffer))
	copy(batch, bio.buffer)

	bio.stats.TotalBatches.Add(1)
	bio.stats.TotalItems.Add(int64(len(batch)))

	// Auto-tune batch size
	bio.adjustBatchSize(len(batch))

	bio.output <- batch
	bio.buffer = bio.buffer[:0]
}

func (bio *BatchedIO) adjustBatchSize(actualSize int) {
	current := bio.config.CurrentSize.Load()

	// Gradually adjust toward optimal size
	if actualSize > int(current) && current < int32(bio.config.MaxSize) {
		bio.config.CurrentSize.Store(current + 1)
	} else if actualSize < int(current/2) && current > int32(bio.config.MinSize) {
		bio.config.CurrentSize.Store(current - 1)
	}
}

func (bio *BatchedIO) GetBatch() [][]byte {
	return <-bio.output
}

// Task 33: CPU Affinity Manager
type CPUAffinityManager struct {
	cpuCount   int
	goroutines map[uint64]int
	mu         sync.RWMutex
}

func NewCPUAffinityManager() *CPUAffinityManager {
	return &CPUAffinityManager{
		cpuCount:   runtime.NumCPU(),
		goroutines: make(map[uint64]int),
	}
}

func (cam *CPUAffinityManager) PinToCPU(goroutineID uint64, cpuID int) error {
	cam.mu.Lock()
	defer cam.mu.Unlock()

	if cpuID >= cam.cpuCount {
		return fmt.Errorf("invalid CPU ID: %d (max: %d)", cpuID, cam.cpuCount-1)
	}

	cam.goroutines[goroutineID] = cpuID
	runtime.LockOSThread()
	return nil
}

func (cam *CPUAffinityManager) UnpinCPU(goroutineID uint64) {
	cam.mu.Lock()
	defer cam.mu.Unlock()

	delete(cam.goroutines, goroutineID)
	runtime.UnlockOSThread()
}

func (cam *CPUAffinityManager) GetAffinity(goroutineID uint64) (int, bool) {
	cam.mu.RLock()
	defer cam.mu.RUnlock()

	cpuID, exists := cam.goroutines[goroutineID]
	return cpuID, exists
}

// Task 34: Network Throughput Optimization Tool
type SysctlParam struct {
	Name  string
	Value string
}

type ThroughputOptimizer struct {
	params map[string]string
	mu     sync.RWMutex
}

func NewThroughputOptimizer() *ThroughputOptimizer {
	return &ThroughputOptimizer{
		params: make(map[string]string),
	}
}

func (to *ThroughputOptimizer) OptimizeFor(scenario string) []SysctlParam {
	to.mu.Lock()
	defer to.mu.Unlock()

	var params []SysctlParam

	switch scenario {
	case "high-throughput":
		params = []SysctlParam{
			{Name: "net.core.rmem_max", Value: "134217728"},
			{Name: "net.core.wmem_max", Value: "134217728"},
			{Name: "net.ipv4.tcp_rmem", Value: "4096 87380 134217728"},
			{Name: "net.ipv4.tcp_wmem", Value: "4096 65536 134217728"},
		}
	case "low-latency":
		params = []SysctlParam{
			{Name: "net.ipv4.tcp_low_latency", Value: "1"},
			{Name: "net.ipv4.tcp_nodelay", Value: "1"},
		}
	}

	for _, p := range params {
		to.params[p.Name] = p.Value
	}

	return params
}

func (to *ThroughputOptimizer) GetParams() map[string]string {
	to.mu.RLock()
	defer to.mu.RUnlock()

	result := make(map[string]string)
	for k, v := range to.params {
		result[k] = v
	}
	return result
}

// Task 35: Congestion Forecasting using EWMA
type CongestionForecast struct {
	ewma      float64
	alpha     float64
	threshold float64
	samples   []float64
	mu        sync.RWMutex
}

func NewCongestionForecast(alpha, threshold float64) *CongestionForecast {
	return &CongestionForecast{
		alpha:     alpha,
		threshold: threshold,
		samples:   make([]float64, 0),
	}
}

func (cf *CongestionForecast) Update(queueDepth float64) {
	cf.mu.Lock()
	defer cf.mu.Unlock()

	cf.ewma = cf.alpha*queueDepth + (1-cf.alpha)*cf.ewma
	cf.samples = append(cf.samples, queueDepth)

	// Keep only last 1000 samples
	if len(cf.samples) > 1000 {
		cf.samples = cf.samples[1:]
	}
}

func (cf *CongestionForecast) Predict() float64 {
	cf.mu.RLock()
	defer cf.mu.RUnlock()
	return cf.ewma
}

func (cf *CongestionForecast) IsCongested() bool {
	cf.mu.RLock()
	defer cf.mu.RUnlock()
	return cf.ewma > cf.threshold
}

func (cf *CongestionForecast) GetStats() (float64, float64, float64) {
	cf.mu.RLock()
	defer cf.mu.RUnlock()

	if len(cf.samples) == 0 {
		return 0, 0, 0
	}

	// Calculate min, max, avg
	min := cf.samples[0]
	max := cf.samples[0]
	sum := 0.0

	for _, s := range cf.samples {
		if s < min {
			min = s
		}
		if s > max {
			max = s
		}
		sum += s
	}

	avg := sum / float64(len(cf.samples))
	return min, max, avg
}

// Task 36: Go Profiler with Flamegraphs
type ProfileSample struct {
	FunctionName string
	Duration     time.Duration
	Timestamp    time.Time
}

type Profiler struct {
	samples []ProfileSample
	running atomic.Bool
	mu      sync.RWMutex
}

func NewProfiler() *Profiler {
	return &Profiler{
		samples: make([]ProfileSample, 0),
	}
}

func (p *Profiler) Start() {
	p.running.Store(true)
}

func (p *Profiler) Stop() {
	p.running.Store(false)
}

func (p *Profiler) Sample(functionName string, duration time.Duration) {
	if !p.running.Load() {
		return
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	sample := ProfileSample{
		FunctionName: functionName,
		Duration:     duration,
		Timestamp:    time.Now(),
	}
	p.samples = append(p.samples, sample)
}

func (p *Profiler) GetSamples() []ProfileSample {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return append([]ProfileSample{}, p.samples...)
}

func (p *Profiler) GenerateFlamegraph() map[string]time.Duration {
	p.mu.RLock()
	defer p.mu.RUnlock()

	result := make(map[string]time.Duration)
	for _, sample := range p.samples {
		result[sample.FunctionName] += sample.Duration
	}
	return result
}

// Task 37: Lock-Free Ring Buffer
type RingBuffer struct {
	buffer []unsafe.Pointer
	head   atomic.Uint64
	tail   atomic.Uint64
	size   uint64
}

func NewRingBuffer(size uint64) *RingBuffer {
	return &RingBuffer{
		buffer: make([]unsafe.Pointer, size),
		size:   size,
	}
}

func (rb *RingBuffer) Push(item interface{}) bool {
	for {
		head := rb.head.Load()
		tail := rb.tail.Load()

		if (head+1)%rb.size == tail {
			return false // Buffer full
		}

		if rb.head.CompareAndSwap(head, (head+1)%rb.size) {
			rb.buffer[head] = unsafe.Pointer(&item)
			return true
		}
	}
}

func (rb *RingBuffer) Pop() (interface{}, bool) {
	for {
		head := rb.head.Load()
		tail := rb.tail.Load()

		if tail == head {
			return nil, false // Buffer empty
		}

		item := rb.buffer[tail]
		if rb.tail.CompareAndSwap(tail, (tail+1)%rb.size) {
			if item == nil {
				return nil, false
			}
			return *(*interface{})(item), true
		}
	}
}

func (rb *RingBuffer) Size() uint64 {
	head := rb.head.Load()
	tail := rb.tail.Load()

	if head >= tail {
		return head - tail
	}
	return rb.size - tail + head
}

// Task 38: High-QPS Server Optimization (Sharded State)
type ShardedState[K comparable, V any] struct {
	shards    []*Shard[K, V]
	numShards int
}

type Shard[K comparable, V any] struct {
	data map[K]V
	mu   sync.RWMutex
}

func NewShardedState[K comparable, V any](numShards int) *ShardedState[K, V] {
	shards := make([]*Shard[K, V], numShards)
	for i := 0; i < numShards; i++ {
		shards[i] = &Shard[K, V]{
			data: make(map[K]V),
		}
	}

	return &ShardedState[K, V]{
		shards:    shards,
		numShards: numShards,
	}
}

func (ss *ShardedState[K, V]) getShard(key K) *Shard[K, V] {
	h := fnv.New32a()
	fmt.Fprintf(h, "%v", key)
	hash := h.Sum32()
	return ss.shards[hash%uint32(ss.numShards)]
}

func (ss *ShardedState[K, V]) Set(key K, value V) {
	shard := ss.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	shard.data[key] = value
}

func (ss *ShardedState[K, V]) Get(key K) (V, bool) {
	shard := ss.getShard(key)
	shard.mu.RLock()
	defer shard.mu.RUnlock()
	val, ok := shard.data[key]
	return val, ok
}

func (ss *ShardedState[K, V]) Delete(key K) {
	shard := ss.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	delete(shard.data, key)
}

// Task 39: High-Speed LRU Cache with Generics
type LRUNode[K comparable, V any] struct {
	key   K
	value V
	prev  *LRUNode[K, V]
	next  *LRUNode[K, V]
}

type LRUCache[K comparable, V any] struct {
	capacity int
	cache    map[K]*LRUNode[K, V]
	head     *LRUNode[K, V]
	tail     *LRUNode[K, V]
	mu       sync.RWMutex
}

func NewLRUCache[K comparable, V any](capacity int) *LRUCache[K, V] {
	lru := &LRUCache[K, V]{
		capacity: capacity,
		cache:    make(map[K]*LRUNode[K, V]),
		head:     &LRUNode[K, V]{},
		tail:     &LRUNode[K, V]{},
	}
	lru.head.next = lru.tail
	lru.tail.prev = lru.head
	return lru
}

func (lru *LRUCache[K, V]) Get(key K) (V, bool) {
	lru.mu.Lock()
	defer lru.mu.Unlock()

	if node, exists := lru.cache[key]; exists {
		lru.moveToFront(node)
		return node.value, true
	}

	var zero V
	return zero, false
}

func (lru *LRUCache[K, V]) Put(key K, value V) {
	lru.mu.Lock()
	defer lru.mu.Unlock()

	if node, exists := lru.cache[key]; exists {
		node.value = value
		lru.moveToFront(node)
		return
	}

	node := &LRUNode[K, V]{key: key, value: value}
	lru.cache[key] = node
	lru.addToFront(node)

	if len(lru.cache) > lru.capacity {
		removed := lru.removeLast()
		delete(lru.cache, removed.key)
	}
}

func (lru *LRUCache[K, V]) moveToFront(node *LRUNode[K, V]) {
	lru.removeNode(node)
	lru.addToFront(node)
}

func (lru *LRUCache[K, V]) addToFront(node *LRUNode[K, V]) {
	node.next = lru.head.next
	node.prev = lru.head
	lru.head.next.prev = node
	lru.head.next = node
}

func (lru *LRUCache[K, V]) removeNode(node *LRUNode[K, V]) {
	node.prev.next = node.next
	node.next.prev = node.prev
}

func (lru *LRUCache[K, V]) removeLast() *LRUNode[K, V] {
	node := lru.tail.prev
	lru.removeNode(node)
	return node
}

func (lru *LRUCache[K, V]) Size() int {
	lru.mu.RLock()
	defer lru.mu.RUnlock()
	return len(lru.cache)
}

// Task 40: Streaming Parser with Minimal Allocations
type StreamParser struct {
	buffer    []byte
	pos       int
	chunkSize int
}

func NewStreamParser(chunkSize int) *StreamParser {
	return &StreamParser{
		buffer:    make([]byte, 0, chunkSize),
		chunkSize: chunkSize,
	}
}

func (sp *StreamParser) Parse(data []byte) [][]byte {
	frames := make([][]byte, 0)

	// Append to buffer
	sp.buffer = append(sp.buffer, data...)

	// Parse frames (simple delimiter-based)
	delimiter := byte('\n')
	start := 0

	for i := 0; i < len(sp.buffer); i++ {
		if sp.buffer[i] == delimiter {
			// Found frame - use slice, no allocation
			frame := sp.buffer[start:i]
			frames = append(frames, frame)
			start = i + 1
		}
	}

	// Keep unparsed data in buffer
	if start < len(sp.buffer) {
		copy(sp.buffer, sp.buffer[start:])
		sp.buffer = sp.buffer[:len(sp.buffer)-start]
	} else {
		sp.buffer = sp.buffer[:0]
	}

	return frames
}

func (sp *StreamParser) Reset() {
	sp.buffer = sp.buffer[:0]
	sp.pos = 0
}

func (sp *StreamParser) BufferSize() int {
	return len(sp.buffer)
}

// Helper: Memory Pool for reducing allocations
type MemoryPool struct {
	pool sync.Pool
	size int
}

func NewMemoryPool(size int) *MemoryPool {
	return &MemoryPool{
		size: size,
		pool: sync.Pool{
			New: func() interface{} {
				return make([]byte, size)
			},
		},
	}
}

func (mp *MemoryPool) Get() []byte {
	return mp.pool.Get().([]byte)
}

func (mp *MemoryPool) Put(buf []byte) {
	if len(buf) == mp.size {
		mp.pool.Put(buf)
	}
}

// Helper: Zero-copy string conversion
func BytesToString(b []byte) string {
	return *(*string)(unsafe.Pointer(&b))
}

func StringToBytes(s string) []byte {
	return unsafe.Slice(unsafe.StringData(s), len(s))
}

// Helper: Fast hash function
func FastHash(data []byte) uint64 {
	h := fnv.New64a()
	h.Write(data)
	return h.Sum64()
}

// Benchmark helpers
type BenchmarkResult struct {
	Operations int64
	Duration   time.Duration
	OpsPerSec  float64
}

func Benchmark(fn func(), iterations int) BenchmarkResult {
	start := time.Now()

	for i := 0; i < iterations; i++ {
		fn()
	}

	duration := time.Since(start)
	opsPerSec := float64(iterations) / duration.Seconds()

	return BenchmarkResult{
		Operations: int64(iterations),
		Duration:   duration,
		OpsPerSec:  opsPerSec,
	}
}
