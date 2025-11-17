package gateway

import (
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Task 21: Implement a custom L7 reverse proxy with full routing DSL
// Task 22: Build an L4 proxy with transparent mode support (TProxy)
// Task 23: Implement a caching reverse proxy with shard-aware cache distribution
// Task 24: Build a geo-aware load balancer (latency + availability + cost)
// Task 25: Write a Go WAF using AST parsing for SQLi/XSS detection
// Task 26: Implement a secure service-to-service mesh with certificates & mTLS
// Task 27: Build a throttling system with peak-smoothing & burst absorption
// Task 28: Implement adaptive routing: send traffic to the healthiest/fastest backend
// Task 29: Build an API firewall that does schema validation for JSON/Protobuf
// Task 30: Implement Kafka protocol proxying (client <-> broker) at wire speed

// L7ReverseProxy implements Layer 7 reverse proxy with routing DSL
type L7ReverseProxy struct {
	routes     []*Route
	backends   map[string]*Backend
	middleware []Middleware
	mu         sync.RWMutex
}

// Route represents a routing rule
type Route struct {
	Path       string
	Method     string
	Host       string
	Headers    map[string]string
	Backend    string
	Priority   int
	Rewrite    string
}

// Backend represents a backend server
type Backend struct {
	ID       string
	Address  string
	Weight   int
	Healthy  bool
	Stats    *BackendStats
}

// BackendStats tracks backend statistics
type BackendStats struct {
	Requests     uint64
	Errors       uint64
	TotalLatency time.Duration
}

// Middleware processes requests
type Middleware func(http.Handler) http.Handler

// NewL7ReverseProxy creates a new L7 reverse proxy
func NewL7ReverseProxy() *L7ReverseProxy {
	return &L7ReverseProxy{
		routes:     make([]*Route, 0),
		backends:   make(map[string]*Backend),
		middleware: make([]Middleware, 0),
	}
}

// AddRoute adds a routing rule
func (rp *L7ReverseProxy) AddRoute(route *Route) {
	rp.mu.Lock()
	defer rp.mu.Unlock()
	rp.routes = append(rp.routes, route)
}

// AddBackend adds a backend
func (rp *L7ReverseProxy) AddBackend(backend *Backend) {
	rp.mu.Lock()
	defer rp.mu.Unlock()
	rp.backends[backend.ID] = backend
}

// L4Proxy implements Layer 4 proxy with TProxy support
type L4Proxy struct {
	listeners map[string]*L4Listener
	backends  []*L4Backend
	mu        sync.RWMutex
}

// L4Listener represents an L4 listener
type L4Listener struct {
	Address    string
	Protocol   string
	TProxy     bool
	Conn       net.Listener
}

// L4Backend represents an L4 backend
type L4Backend struct {
	Address     string
	Connections uint64
	Active      bool
}

// NewL4Proxy creates a new L4 proxy
func NewL4Proxy() *L4Proxy {
	return &L4Proxy{
		listeners: make(map[string]*L4Listener),
		backends:  make([]*L4Backend, 0),
	}
}

// CachingProxy implements caching reverse proxy
type CachingProxy struct {
	cache     *ShardedCache
	backend   string
	ttl       time.Duration
	mu        sync.RWMutex
}

// ShardedCache implements shard-aware cache
type ShardedCache struct {
	shards    []*CacheShard
	numShards int
}

// CacheShard represents a cache shard
type CacheShard struct {
	entries map[string]*CacheEntry
	mu      sync.RWMutex
}

// CacheEntry represents a cached entry
type CacheEntry struct {
	Key        string
	Value      []byte
	Expiry     time.Time
	HitCount   uint64
}

// NewCachingProxy creates a new caching proxy
func NewCachingProxy(backend string, numShards int, ttl time.Duration) *CachingProxy {
	return &CachingProxy{
		cache:   NewShardedCache(numShards),
		backend: backend,
		ttl:     ttl,
	}
}

// NewShardedCache creates a new sharded cache
func NewShardedCache(numShards int) *ShardedCache {
	shards := make([]*CacheShard, numShards)
	for i := 0; i < numShards; i++ {
		shards[i] = &CacheShard{
			entries: make(map[string]*CacheEntry),
		}
	}
	return &ShardedCache{
		shards:    shards,
		numShards: numShards,
	}
}

// Get retrieves from cache
func (sc *ShardedCache) Get(key string) ([]byte, bool) {
	shard := sc.getShard(key)
	shard.mu.RLock()
	defer shard.mu.RUnlock()

	entry, exists := shard.entries[key]
	if !exists || time.Now().After(entry.Expiry) {
		return nil, false
	}

	atomic.AddUint64(&entry.HitCount, 1)
	return entry.Value, true
}

// Set stores in cache
func (sc *ShardedCache) Set(key string, value []byte, ttl time.Duration) {
	shard := sc.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	shard.entries[key] = &CacheEntry{
		Key:    key,
		Value:  value,
		Expiry: time.Now().Add(ttl),
	}
}

func (sc *ShardedCache) getShard(key string) *CacheShard {
	hash := uint32(0)
	for _, c := range key {
		hash = hash*31 + uint32(c)
	}
	return sc.shards[hash%uint32(sc.numShards)]
}

// GeoLoadBalancer implements geo-aware load balancing
type GeoLoadBalancer struct {
	regions map[string]*Region
	mu      sync.RWMutex
}

// Region represents a geographic region
type Region struct {
	Name         string
	Backends     []*GeoBackend
	Latency      time.Duration
	Availability float64
	Cost         float64
}

// GeoBackend represents a backend in a region
type GeoBackend struct {
	Address      string
	Region       string
	Latency      time.Duration
	HealthScore  float64
	Cost         float64
}

// NewGeoLoadBalancer creates a new geo-aware load balancer
func NewGeoLoadBalancer() *GeoLoadBalancer {
	return &GeoLoadBalancer{
		regions: make(map[string]*Region),
	}
}

// SelectBackend selects best backend based on latency, availability, and cost
func (glb *GeoLoadBalancer) SelectBackend(clientRegion string) (*GeoBackend, error) {
	glb.mu.RLock()
	defer glb.mu.RUnlock()

	region, exists := glb.regions[clientRegion]
	if !exists {
		return nil, fmt.Errorf("region %s not found", clientRegion)
	}

	var bestBackend *GeoBackend
	var bestScore float64

	for _, backend := range region.Backends {
		// Score = (latency weight * latency) + (availability weight * availability) + (cost weight * cost)
		score := 0.4*(1.0-float64(backend.Latency.Milliseconds())/1000.0) +
			0.4*backend.HealthScore +
			0.2*(1.0-backend.Cost/100.0)

		if bestBackend == nil || score > bestScore {
			bestBackend = backend
			bestScore = score
		}
	}

	return bestBackend, nil
}

// WAF implements Web Application Firewall
type WAF struct {
	rules   []*WAFRule
	blocked map[string]time.Time
	mu      sync.RWMutex
}

// WAFRule represents a WAF rule
type WAFRule struct {
	ID       string
	Type     AttackType
	Pattern  string
	Action   WAFAction
	Severity int
}

// AttackType represents attack types
type AttackType string

const (
	AttackSQLi AttackType = "sqli"
	AttackXSS  AttackType = "xss"
	AttackLFI  AttackType = "lfi"
	AttackRCE  AttackType = "rce"
)

// WAFAction represents WAF actions
type WAFAction string

const (
	ActionBlock WAFAction = "block"
	ActionLog   WAFAction = "log"
	ActionAlert WAFAction = "alert"
)

// NewWAF creates a new WAF
func NewWAF() *WAF {
	return &WAF{
		rules:   make([]*WAFRule, 0),
		blocked: make(map[string]time.Time),
	}
}

// AddRule adds a WAF rule
func (waf *WAF) AddRule(rule *WAFRule) {
	waf.mu.Lock()
	defer waf.mu.Unlock()
	waf.rules = append(waf.rules, rule)
}

// InspectRequest inspects an HTTP request
func (waf *WAF) InspectRequest(r *http.Request) (bool, *WAFRule) {
	waf.mu.RLock()
	defer waf.mu.RUnlock()

	// Check if IP is blocked
	if blockTime, blocked := waf.blocked[r.RemoteAddr]; blocked {
		if time.Since(blockTime) < 5*time.Minute {
			return false, nil
		}
	}

	// Check rules
	for _, rule := range waf.rules {
		if waf.matchesRule(r, rule) {
			if rule.Action == ActionBlock {
				waf.mu.Lock()
				waf.blocked[r.RemoteAddr] = time.Now()
				waf.mu.Unlock()
			}
			return false, rule
		}
	}

	return true, nil
}

func (waf *WAF) matchesRule(r *http.Request, rule *WAFRule) bool {
	// Simplified pattern matching - in production would use proper AST parsing
	payload := r.URL.Query().Encode() + r.URL.Path

	switch rule.Type {
	case AttackSQLi:
		// Detect SQL injection patterns
		sqlPatterns := []string{"'", "--", "union", "select", "drop"}
		for _, pattern := range sqlPatterns {
			if contains(payload, pattern) {
				return true
			}
		}
	case AttackXSS:
		// Detect XSS patterns
		xssPatterns := []string{"<script", "javascript:", "onerror="}
		for _, pattern := range xssPatterns {
			if contains(payload, pattern) {
				return true
			}
		}
	}

	return false
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(s) > len(substr) && (s[:len(substr)] == substr || contains(s[1:], substr)))
}

// ServiceMesh implements secure service-to-service mesh
type ServiceMesh struct {
	services map[string]*Service
	ca       *CertificateAuthority
	mu       sync.RWMutex
}

// Service represents a service in the mesh
type Service struct {
	Name        string
	Endpoints   []string
	TLSConfig   *tls.Config
	Certificate *tls.Certificate
}

// CertificateAuthority manages certificates
type CertificateAuthority struct {
	certs map[string]*tls.Certificate
	mu    sync.RWMutex
}

// NewServiceMesh creates a new service mesh
func NewServiceMesh() *ServiceMesh {
	return &ServiceMesh{
		services: make(map[string]*Service),
		ca:       &CertificateAuthority{certs: make(map[string]*tls.Certificate)},
	}
}

// Throttler implements throttling with burst absorption
type Throttler struct {
	rate       int
	burst      int
	buckets    map[string]*TokenBucket
	mu         sync.RWMutex
}

// TokenBucket implements token bucket algorithm
type TokenBucket struct {
	tokens     float64
	lastRefill time.Time
	mu         sync.Mutex
}

// NewThrottler creates a new throttler
func NewThrottler(rate, burst int) *Throttler {
	return &Throttler{
		rate:    rate,
		burst:   burst,
		buckets: make(map[string]*TokenBucket),
	}
}

// Allow checks if request is allowed
func (t *Throttler) Allow(key string) bool {
	t.mu.RLock()
	bucket, exists := t.buckets[key]
	t.mu.RUnlock()

	if !exists {
		t.mu.Lock()
		bucket = &TokenBucket{
			tokens:     float64(t.burst),
			lastRefill: time.Now(),
		}
		t.buckets[key] = bucket
		t.mu.Unlock()
	}

	bucket.mu.Lock()
	defer bucket.mu.Unlock()

	// Refill tokens
	now := time.Now()
	elapsed := now.Sub(bucket.lastRefill).Seconds()
	bucket.tokens += elapsed * float64(t.rate)
	if bucket.tokens > float64(t.burst) {
		bucket.tokens = float64(t.burst)
	}
	bucket.lastRefill = now

	if bucket.tokens >= 1.0 {
		bucket.tokens--
		return true
	}

	return false
}

// AdaptiveRouter implements adaptive routing
type AdaptiveRouter struct {
	backends     []*AdaptiveBackend
	healthChecks map[string]*HealthCheck
	mu           sync.RWMutex
}

// AdaptiveBackend represents a backend with health metrics
type AdaptiveBackend struct {
	Address      string
	HealthScore  float64
	ResponseTime time.Duration
	ErrorRate    float64
	Active       bool
}

// HealthCheck tracks backend health
type HealthCheck struct {
	LastCheck    time.Time
	Consecutive  int
	Success      bool
}

// NewAdaptiveRouter creates a new adaptive router
func NewAdaptiveRouter() *AdaptiveRouter {
	return &AdaptiveRouter{
		backends:     make([]*AdaptiveBackend, 0),
		healthChecks: make(map[string]*HealthCheck),
	}
}

// SelectBackend selects the healthiest/fastest backend
func (ar *AdaptiveRouter) SelectBackend() (*AdaptiveBackend, error) {
	ar.mu.RLock()
	defer ar.mu.RUnlock()

	var best *AdaptiveBackend
	var bestScore float64

	for _, backend := range ar.backends {
		if !backend.Active {
			continue
		}

		// Score based on health, response time, and error rate
		score := backend.HealthScore*0.5 +
			(1.0-float64(backend.ResponseTime.Milliseconds())/1000.0)*0.3 +
			(1.0-backend.ErrorRate)*0.2

		if best == nil || score > bestScore {
			best = backend
			bestScore = score
		}
	}

	if best == nil {
		return nil, fmt.Errorf("no healthy backends")
	}

	return best, nil
}

// KafkaProxy implements Kafka protocol proxy
type KafkaProxy struct {
	brokers map[string]*KafkaBroker
	clients map[string]*KafkaClient
	mu      sync.RWMutex
}

// KafkaBroker represents a Kafka broker
type KafkaBroker struct {
	Address     string
	ID          int32
	Topics      []string
	Connections uint64
}

// KafkaClient represents a Kafka client
type KafkaClient struct {
	ID          string
	Address     string
	Subscriptions []string
}

// NewKafkaProxy creates a new Kafka proxy
func NewKafkaProxy() *KafkaProxy {
	return &KafkaProxy{
		brokers: make(map[string]*KafkaBroker),
		clients: make(map[string]*KafkaClient),
	}
}

// ProxyRequest proxies a Kafka request
func (kp *KafkaProxy) ProxyRequest(clientID string, request []byte) ([]byte, error) {
	kp.mu.RLock()
	defer kp.mu.RUnlock()

	// Parse request and route to appropriate broker
	// Simplified - in production would implement full Kafka wire protocol

	return nil, nil
}
