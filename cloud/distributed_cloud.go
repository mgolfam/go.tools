package cloud

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Task 21: Distributed Tracing System
type Span struct {
	TraceID      string
	SpanID       string
	ParentSpanID string
	Operation    string
	StartTime    time.Time
	EndTime      time.Time
	Tags         map[string]string
}

type Trace struct {
	TraceID string
	Spans   []*Span
}

type TracingCollector struct {
	traces map[string]*Trace
	mu     sync.RWMutex
}

func NewTracingCollector() *TracingCollector {
	return &TracingCollector{
		traces: make(map[string]*Trace),
	}
}

func (tc *TracingCollector) StartSpan(traceID, spanID, operation string) *Span {
	span := &Span{
		TraceID:   traceID,
		SpanID:    spanID,
		Operation: operation,
		StartTime: time.Now(),
		Tags:      make(map[string]string),
	}

	tc.mu.Lock()
	defer tc.mu.Unlock()

	if _, exists := tc.traces[traceID]; !exists {
		tc.traces[traceID] = &Trace{
			TraceID: traceID,
			Spans:   make([]*Span, 0),
		}
	}

	tc.traces[traceID].Spans = append(tc.traces[traceID].Spans, span)
	return span
}

func (tc *TracingCollector) EndSpan(span *Span) {
	span.EndTime = time.Now()
}

func (tc *TracingCollector) GetTrace(traceID string) *Trace {
	tc.mu.RLock()
	defer tc.mu.RUnlock()
	return tc.traces[traceID]
}

// Task 22: Service Discovery System
type ServiceInstance struct {
	ID       string
	Address  string
	Port     int
	Metadata map[string]string
	LastSeen time.Time
}

type ServiceRegistry struct {
	services map[string][]*ServiceInstance
	mu       sync.RWMutex
	timeout  time.Duration
}

func NewServiceRegistry(timeout time.Duration) *ServiceRegistry {
	sr := &ServiceRegistry{
		services: make(map[string][]*ServiceInstance),
		timeout:  timeout,
	}
	go sr.cleanupExpired()
	return sr
}

func (sr *ServiceRegistry) Register(serviceName string, instance *ServiceInstance) {
	sr.mu.Lock()
	defer sr.mu.Unlock()

	instance.LastSeen = time.Now()
	sr.services[serviceName] = append(sr.services[serviceName], instance)
}

func (sr *ServiceRegistry) Heartbeat(serviceName, instanceID string) error {
	sr.mu.Lock()
	defer sr.mu.Unlock()

	instances, exists := sr.services[serviceName]
	if !exists {
		return fmt.Errorf("service not found: %s", serviceName)
	}

	for _, inst := range instances {
		if inst.ID == instanceID {
			inst.LastSeen = time.Now()
			return nil
		}
	}

	return fmt.Errorf("instance not found: %s", instanceID)
}

func (sr *ServiceRegistry) Discover(serviceName string) []*ServiceInstance {
	sr.mu.RLock()
	defer sr.mu.RUnlock()

	instances := sr.services[serviceName]
	result := make([]*ServiceInstance, 0)

	for _, inst := range instances {
		if time.Since(inst.LastSeen) < sr.timeout {
			result = append(result, inst)
		}
	}

	return result
}

func (sr *ServiceRegistry) cleanupExpired() {
	ticker := time.NewTicker(sr.timeout / 2)
	defer ticker.Stop()

	for range ticker.C {
		sr.mu.Lock()
		for serviceName, instances := range sr.services {
			active := make([]*ServiceInstance, 0)
			for _, inst := range instances {
				if time.Since(inst.LastSeen) < sr.timeout {
					active = append(active, inst)
				}
			}
			sr.services[serviceName] = active
		}
		sr.mu.Unlock()
	}
}

// Task 23: Custom API Gateway
type Route struct {
	Path    string
	Backend string
	Method  string
}

type RateLimiter struct {
	requests map[string]*atomic.Int64
	limit    int64
	window   time.Duration
	mu       sync.RWMutex
}

func NewRateLimiter(limit int64, window time.Duration) *RateLimiter {
	return &RateLimiter{
		requests: make(map[string]*atomic.Int64),
		limit:    limit,
		window:   window,
	}
}

func (rl *RateLimiter) Allow(clientID string) bool {
	rl.mu.Lock()
	counter, exists := rl.requests[clientID]
	if !exists {
		counter = &atomic.Int64{}
		rl.requests[clientID] = counter
	}
	rl.mu.Unlock()

	count := counter.Add(1)
	return count <= rl.limit
}

type APIGateway struct {
	routes      map[string]*Route
	rateLimiter *RateLimiter
	mu          sync.RWMutex
}

func NewAPIGateway(rateLimit int64, window time.Duration) *APIGateway {
	return &APIGateway{
		routes:      make(map[string]*Route),
		rateLimiter: NewRateLimiter(rateLimit, window),
	}
}

func (ag *APIGateway) AddRoute(route *Route) {
	ag.mu.Lock()
	defer ag.mu.Unlock()
	key := fmt.Sprintf("%s:%s", route.Method, route.Path)
	ag.routes[key] = route
}

func (ag *APIGateway) HandleRequest(method, path, clientID string) error {
	if !ag.rateLimiter.Allow(clientID) {
		return fmt.Errorf("rate limit exceeded")
	}

	ag.mu.RLock()
	key := fmt.Sprintf("%s:%s", method, path)
	route, exists := ag.routes[key]
	ag.mu.RUnlock()

	if !exists {
		return fmt.Errorf("route not found: %s", path)
	}

	// Forward to backend
	_ = route.Backend
	return nil
}

// Task 24: Distributed Lock Manager
type Lock struct {
	Key       string
	Owner     string
	ExpiresAt time.Time
}

type LockManager struct {
	locks map[string]*Lock
	mu    sync.RWMutex
}

func NewLockManager() *LockManager {
	return &LockManager{
		locks: make(map[string]*Lock),
	}
}

func (lm *LockManager) Acquire(key, owner string, ttl time.Duration) (bool, error) {
	lm.mu.Lock()
	defer lm.mu.Unlock()

	lock, exists := lm.locks[key]
	if exists {
		if time.Now().Before(lock.ExpiresAt) {
			return false, nil
		}
	}

	lm.locks[key] = &Lock{
		Key:       key,
		Owner:     owner,
		ExpiresAt: time.Now().Add(ttl),
	}

	return true, nil
}

func (lm *LockManager) Release(key, owner string) error {
	lm.mu.Lock()
	defer lm.mu.Unlock()

	lock, exists := lm.locks[key]
	if !exists {
		return fmt.Errorf("lock not found: %s", key)
	}

	if lock.Owner != owner {
		return fmt.Errorf("lock owned by different owner")
	}

	delete(lm.locks, key)
	return nil
}

func (lm *LockManager) Extend(key, owner string, ttl time.Duration) error {
	lm.mu.Lock()
	defer lm.mu.Unlock()

	lock, exists := lm.locks[key]
	if !exists {
		return fmt.Errorf("lock not found: %s", key)
	}

	if lock.Owner != owner {
		return fmt.Errorf("lock owned by different owner")
	}

	lock.ExpiresAt = time.Now().Add(ttl)
	return nil
}

// Task 25: S3-Compatible Object Storage
type S3Object struct {
	Key      string
	Data     []byte
	Metadata map[string]string
	ETag     string
	Created  time.Time
}

type Bucket struct {
	Name    string
	Objects map[string]*S3Object
	mu      sync.RWMutex
}

type ObjectStorage struct {
	buckets map[string]*Bucket
	mu      sync.RWMutex
}

func NewObjectStorage() *ObjectStorage {
	return &ObjectStorage{
		buckets: make(map[string]*Bucket),
	}
}

func (os *ObjectStorage) CreateBucket(name string) error {
	os.mu.Lock()
	defer os.mu.Unlock()

	if _, exists := os.buckets[name]; exists {
		return fmt.Errorf("bucket already exists: %s", name)
	}

	os.buckets[name] = &Bucket{
		Name:    name,
		Objects: make(map[string]*S3Object),
	}

	return nil
}

func (os *ObjectStorage) PutObject(bucket, key string, data []byte) error {
	os.mu.RLock()
	b, exists := os.buckets[bucket]
	os.mu.RUnlock()

	if !exists {
		return fmt.Errorf("bucket not found: %s", bucket)
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	hash := sha256.Sum256(data)
	etag := fmt.Sprintf("%x", hash)

	obj := &S3Object{
		Key:      key,
		Data:     data,
		Metadata: make(map[string]string),
		ETag:     etag,
		Created:  time.Now(),
	}

	b.Objects[key] = obj
	return nil
}

func (os *ObjectStorage) GetObject(bucket, key string) (*S3Object, error) {
	os.mu.RLock()
	b, exists := os.buckets[bucket]
	os.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("bucket not found: %s", bucket)
	}

	b.mu.RLock()
	defer b.mu.RUnlock()

	obj, exists := b.Objects[key]
	if !exists {
		return nil, fmt.Errorf("object not found: %s", key)
	}

	return obj, nil
}

// Task 26: MVCC Engine (already exists in distributed package, simplified version here)
type MVCCVersion struct {
	Value     []byte
	Version   uint64
	Timestamp time.Time
}

type MVCCEngine struct {
	data    map[string][]*MVCCVersion
	version atomic.Uint64
	mu      sync.RWMutex
}

func NewMVCCEngine() *MVCCEngine {
	return &MVCCEngine{
		data: make(map[string][]*MVCCVersion),
	}
}

func (me *MVCCEngine) Put(key string, value []byte) uint64 {
	me.mu.Lock()
	defer me.mu.Unlock()

	version := me.version.Add(1)
	mv := &MVCCVersion{
		Value:     value,
		Version:   version,
		Timestamp: time.Now(),
	}

	me.data[key] = append(me.data[key], mv)
	return version
}

func (me *MVCCEngine) Get(key string, version uint64) ([]byte, error) {
	me.mu.RLock()
	defer me.mu.RUnlock()

	versions, exists := me.data[key]
	if !exists {
		return nil, fmt.Errorf("key not found: %s", key)
	}

	// Find the version <= requested version
	for i := len(versions) - 1; i >= 0; i-- {
		if versions[i].Version <= version {
			return versions[i].Value, nil
		}
	}

	return nil, fmt.Errorf("version not found")
}

// Task 27: Distributed Scheduler
type JobStatus int

const (
	JobPending JobStatus = iota
	JobRunning
	JobCompleted
	JobFailed
)

type Job struct {
	ID       string
	Priority int
	Status   JobStatus
	NodeID   string
	Created  time.Time
	Started  time.Time
	Completed time.Time
}

type Node struct {
	ID        string
	Capacity  int
	Available int
}

type Scheduler struct {
	jobs  map[string]*Job
	queue []*Job
	nodes map[string]*Node
	mu    sync.RWMutex
}

func NewScheduler() *Scheduler {
	return &Scheduler{
		jobs:  make(map[string]*Job),
		queue: make([]*Job, 0),
		nodes: make(map[string]*Node),
	}
}

func (s *Scheduler) RegisterNode(node *Node) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nodes[node.ID] = node
}

func (s *Scheduler) SubmitJob(job *Job) {
	s.mu.Lock()
	defer s.mu.Unlock()

	job.Status = JobPending
	job.Created = time.Now()
	s.jobs[job.ID] = job
	s.queue = append(s.queue, job)
}

func (s *Scheduler) Schedule() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.queue) == 0 {
		return
	}

	// Find available node
	for _, node := range s.nodes {
		if node.Available > 0 && len(s.queue) > 0 {
			job := s.queue[0]
			s.queue = s.queue[1:]

			job.Status = JobRunning
			job.NodeID = node.ID
			job.Started = time.Now()
			node.Available--
		}
	}
}

func (s *Scheduler) CompleteJob(jobID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	job, exists := s.jobs[jobID]
	if !exists {
		return fmt.Errorf("job not found: %s", jobID)
	}

	job.Status = JobCompleted
	job.Completed = time.Now()

	// Free up node capacity
	if node, exists := s.nodes[job.NodeID]; exists {
		node.Available++
	}

	return nil
}

// Task 28: Consistent Snapshots & Checkpointing
type Snapshot struct {
	ID        string
	Timestamp time.Time
	Data      map[string][]byte
	Checksum  string
}

type CheckpointManager struct {
	snapshots map[string]*Snapshot
	mu        sync.RWMutex
}

func NewCheckpointManager() *CheckpointManager {
	return &CheckpointManager{
		snapshots: make(map[string]*Snapshot),
	}
}

func (cm *CheckpointManager) CreateSnapshot(id string, data map[string][]byte) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	// Calculate checksum
	hash := sha256.New()
	for key, value := range data {
		hash.Write([]byte(key))
		hash.Write(value)
	}
	checksum := fmt.Sprintf("%x", hash.Sum(nil))

	snapshot := &Snapshot{
		ID:        id,
		Timestamp: time.Now(),
		Data:      data,
		Checksum:  checksum,
	}

	cm.snapshots[id] = snapshot
	return nil
}

func (cm *CheckpointManager) RestoreSnapshot(id string) (*Snapshot, error) {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	snapshot, exists := cm.snapshots[id]
	if !exists {
		return nil, fmt.Errorf("snapshot not found: %s", id)
	}

	return snapshot, nil
}

// Task 29: Distributed Message Queue
type Message struct {
	ID        string
	Topic     string
	Partition int
	Offset    int64
	Data      []byte
	Timestamp time.Time
}

type Partition struct {
	ID       int
	Messages []*Message
	Offset   atomic.Int64
	mu       sync.RWMutex
}

type MessageQueue struct {
	topics map[string][]*Partition
	mu     sync.RWMutex
}

func NewMessageQueue() *MessageQueue {
	return &MessageQueue{
		topics: make(map[string][]*Partition),
	}
}

func (mq *MessageQueue) CreateTopic(topic string, numPartitions int) {
	mq.mu.Lock()
	defer mq.mu.Unlock()

	partitions := make([]*Partition, numPartitions)
	for i := 0; i < numPartitions; i++ {
		partitions[i] = &Partition{
			ID:       i,
			Messages: make([]*Message, 0),
		}
	}

	mq.topics[topic] = partitions
}

func (mq *MessageQueue) Produce(msg *Message) error {
	mq.mu.RLock()
	partitions, exists := mq.topics[msg.Topic]
	mq.mu.RUnlock()

	if !exists {
		return fmt.Errorf("topic not found: %s", msg.Topic)
	}

	partition := partitions[msg.Partition]
	partition.mu.Lock()
	defer partition.mu.Unlock()

	offset := partition.Offset.Add(1)
	msg.Offset = offset
	msg.Timestamp = time.Now()
	partition.Messages = append(partition.Messages, msg)

	return nil
}

func (mq *MessageQueue) Consume(topic string, partition int, offset int64) (*Message, error) {
	mq.mu.RLock()
	partitions, exists := mq.topics[topic]
	mq.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("topic not found: %s", topic)
	}

	if partition >= len(partitions) {
		return nil, fmt.Errorf("invalid partition: %d", partition)
	}

	p := partitions[partition]
	p.mu.RLock()
	defer p.mu.RUnlock()

	for _, msg := range p.Messages {
		if msg.Offset == offset {
			return msg, nil
		}
	}

	return nil, fmt.Errorf("message not found at offset: %d", offset)
}

// Task 30: Global Rate Limiting with Token Buckets
type TokenBucket struct {
	tokens     atomic.Int64
	capacity   int64
	refillRate int64
	lastRefill atomic.Int64
	mu         sync.Mutex
}

func NewTokenBucket(capacity, refillRate int64) *TokenBucket {
	tb := &TokenBucket{
		capacity:   capacity,
		refillRate: refillRate,
	}
	tb.tokens.Store(capacity)
	tb.lastRefill.Store(time.Now().UnixNano())
	go tb.refill()
	return tb
}

func (tb *TokenBucket) refill() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for range ticker.C {
		tb.mu.Lock()
		current := tb.tokens.Load()
		if current < tb.capacity {
			newTokens := current + tb.refillRate
			if newTokens > tb.capacity {
				newTokens = tb.capacity
			}
			tb.tokens.Store(newTokens)
		}
		tb.lastRefill.Store(time.Now().UnixNano())
		tb.mu.Unlock()
	}
}

func (tb *TokenBucket) Take(count int64) bool {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	current := tb.tokens.Load()
	if current >= count {
		tb.tokens.Store(current - count)
		return true
	}
	return false
}

func (tb *TokenBucket) Available() int64 {
	return tb.tokens.Load()
}

type GlobalRateLimiter struct {
	buckets map[string]*TokenBucket
	mu      sync.RWMutex
}

func NewGlobalRateLimiter() *GlobalRateLimiter {
	return &GlobalRateLimiter{
		buckets: make(map[string]*TokenBucket),
	}
}

func (grl *GlobalRateLimiter) CreateLimiter(id string, capacity, refillRate int64) {
	grl.mu.Lock()
	defer grl.mu.Unlock()
	grl.buckets[id] = NewTokenBucket(capacity, refillRate)
}

func (grl *GlobalRateLimiter) Allow(id string, count int64) bool {
	grl.mu.RLock()
	bucket, exists := grl.buckets[id]
	grl.mu.RUnlock()

	if !exists {
		return false
	}

	return bucket.Take(count)
}

// Helper functions for HTTP API integration
func (ag *APIGateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	clientID := r.RemoteAddr
	err := ag.HandleRequest(r.Method, r.URL.Path, clientID)

	if err != nil {
		if err.Error() == "rate limit exceeded" {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusNotFound)
		return
	}

	w.WriteHeader(http.StatusOK)
}

func (os *ObjectStorage) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Parse bucket and key from URL
	// Simplified implementation
	w.WriteHeader(http.StatusOK)
}

// JSON serialization helpers
func (s *Span) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		TraceID   string            `json:"trace_id"`
		SpanID    string            `json:"span_id"`
		Operation string            `json:"operation"`
		Start     time.Time         `json:"start"`
		End       time.Time         `json:"end"`
		Tags      map[string]string `json:"tags"`
	}{
		TraceID:   s.TraceID,
		SpanID:    s.SpanID,
		Operation: s.Operation,
		Start:     s.StartTime,
		End:       s.EndTime,
		Tags:      s.Tags,
	})
}

// Context integration for tracing
func StartSpanFromContext(ctx context.Context, tc *TracingCollector, operation string) (*Span, context.Context) {
	traceID := fmt.Sprintf("trace-%d", time.Now().UnixNano())
	spanID := fmt.Sprintf("span-%d", time.Now().UnixNano())
	span := tc.StartSpan(traceID, spanID, operation)
	return span, context.WithValue(ctx, "span", span)
}

// Copy helpers for safe access
func CopyServiceInstances(instances []*ServiceInstance) []*ServiceInstance {
	result := make([]*ServiceInstance, len(instances))
	copy(result, instances)
	return result
}

// Cleanup helper
func (mq *MessageQueue) Cleanup(topic string, retentionDuration time.Duration) {
	mq.mu.RLock()
	partitions, exists := mq.topics[topic]
	mq.mu.RUnlock()

	if !exists {
		return
	}

	cutoff := time.Now().Add(-retentionDuration)
	for _, partition := range partitions {
		partition.mu.Lock()
		kept := make([]*Message, 0)
		for _, msg := range partition.Messages {
			if msg.Timestamp.After(cutoff) {
				kept = append(kept, msg)
			}
		}
		partition.Messages = kept
		partition.mu.Unlock()
	}
}

// Helper for computing ETag
func ComputeETag(data io.Reader) (string, error) {
	hash := sha256.New()
	if _, err := io.Copy(hash, data); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", hash.Sum(nil)), nil
}
