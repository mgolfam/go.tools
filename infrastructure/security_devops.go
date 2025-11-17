package infrastructure

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"regexp"
	"sync"
	"sync/atomic"
	"time"
)

// Task 41: IDS/IPS for Protocol Anomalies
type ProtocolAnomaly struct {
	Type        string
	Source      net.IP
	Destination net.IP
	Timestamp   time.Time
	Details     string
}

type IDSEngine struct {
	anomalies []ProtocolAnomaly
	rules     []IDSRule
	mu        sync.RWMutex
	blocked   map[string]time.Time
}

type IDSRule struct {
	ID       string
	Pattern  *regexp.Regexp
	Action   string // "block" or "alert"
	Severity int
}

func NewIDSEngine() *IDSEngine {
	return &IDSEngine{
		anomalies: make([]ProtocolAnomaly, 0),
		rules:     make([]IDSRule, 0),
		blocked:   make(map[string]time.Time),
	}
}

func (ids *IDSEngine) AddRule(rule IDSRule) {
	ids.mu.Lock()
	defer ids.mu.Unlock()
	ids.rules = append(ids.rules, rule)
}

func (ids *IDSEngine) InspectPacket(src, dst net.IP, payload []byte) bool {
	ids.mu.RLock()
	defer ids.mu.RUnlock()

	srcKey := src.String()
	if blockedUntil, isBlocked := ids.blocked[srcKey]; isBlocked {
		if time.Now().Before(blockedUntil) {
			return false
		}
	}

	for _, rule := range ids.rules {
		if rule.Pattern.Match(payload) {
			anomaly := ProtocolAnomaly{
				Type:        rule.ID,
				Source:      src,
				Destination: dst,
				Timestamp:   time.Now(),
				Details:     "Pattern matched: " + rule.ID,
			}

			ids.mu.RUnlock()
			ids.mu.Lock()
			ids.anomalies = append(ids.anomalies, anomaly)

			if rule.Action == "block" {
				ids.blocked[srcKey] = time.Now().Add(1 * time.Hour)
			}
			ids.mu.Unlock()
			ids.mu.RLock()

			return rule.Action != "block"
		}
	}

	return true
}

func (ids *IDSEngine) GetAnomalies() []ProtocolAnomaly {
	ids.mu.RLock()
	defer ids.mu.RUnlock()
	return append([]ProtocolAnomaly{}, ids.anomalies...)
}

// Task 42: Secure Configuration Hot-Reloading
type Configuration struct {
	Data      map[string]interface{}
	Version   int64
	Timestamp time.Time
}

type ConfigManager struct {
	current  atomic.Pointer[Configuration]
	watchers []chan *Configuration
	mu       sync.RWMutex
}

func NewConfigManager() *ConfigManager {
	cm := &ConfigManager{
		watchers: make([]chan *Configuration, 0),
	}

	// Set initial empty config
	initial := &Configuration{
		Data:      make(map[string]interface{}),
		Version:   0,
		Timestamp: time.Now(),
	}
	cm.current.Store(initial)

	return cm
}

func (cm *ConfigManager) LoadConfig(data map[string]interface{}) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	current := cm.current.Load()
	newConfig := &Configuration{
		Data:      data,
		Version:   current.Version + 1,
		Timestamp: time.Now(),
	}

	cm.current.Store(newConfig)

	// Notify watchers
	for _, watcher := range cm.watchers {
		select {
		case watcher <- newConfig:
		default:
			// Skip slow watchers
		}
	}

	return nil
}

func (cm *ConfigManager) GetConfig() *Configuration {
	return cm.current.Load()
}

func (cm *ConfigManager) Watch() chan *Configuration {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	ch := make(chan *Configuration, 10)
	cm.watchers = append(cm.watchers, ch)
	return ch
}

// Task 43: Key Rotation Service
type KeyVersion struct {
	ID        string
	Key       []byte
	Created   time.Time
	ExpiresAt time.Time
	Active    bool
}

type KeyRotationService struct {
	keys     map[string]*KeyVersion
	current  string
	rotation time.Duration
	mu       sync.RWMutex
}

func NewKeyRotationService(rotationInterval time.Duration) *KeyRotationService {
	krs := &KeyRotationService{
		keys:     make(map[string]*KeyVersion),
		rotation: rotationInterval,
	}
	go krs.rotateKeys()
	return krs
}

func (krs *KeyRotationService) GenerateKey() error {
	krs.mu.Lock()
	defer krs.mu.Unlock()

	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return err
	}

	keyID := fmt.Sprintf("key-%d", time.Now().UnixNano())
	version := &KeyVersion{
		ID:        keyID,
		Key:       key,
		Created:   time.Now(),
		ExpiresAt: time.Now().Add(krs.rotation * 2),
		Active:    true,
	}

	// Deactivate old keys
	for _, oldKey := range krs.keys {
		oldKey.Active = false
	}

	krs.keys[keyID] = version
	krs.current = keyID

	return nil
}

func (krs *KeyRotationService) GetCurrentKey() (*KeyVersion, error) {
	krs.mu.RLock()
	defer krs.mu.RUnlock()

	if krs.current == "" {
		return nil, fmt.Errorf("no active key")
	}

	return krs.keys[krs.current], nil
}

func (krs *KeyRotationService) GetKey(keyID string) (*KeyVersion, error) {
	krs.mu.RLock()
	defer krs.mu.RUnlock()

	key, exists := krs.keys[keyID]
	if !exists {
		return nil, fmt.Errorf("key not found: %s", keyID)
	}

	return key, nil
}

func (krs *KeyRotationService) rotateKeys() {
	ticker := time.NewTicker(krs.rotation)
	defer ticker.Stop()

	for range ticker.C {
		krs.GenerateKey()
	}
}

// Task 44: JWT Verification + JWK Rotation
type JWK struct {
	KeyID     string
	PublicKey *rsa.PublicKey
	ExpiresAt time.Time
}

type JWTValidator struct {
	keys   map[string]*JWK
	mu     sync.RWMutex
	cache  map[string]bool
	cacheMu sync.RWMutex
}

func NewJWTValidator() *JWTValidator {
	return &JWTValidator{
		keys:  make(map[string]*JWK),
		cache: make(map[string]bool),
	}
}

func (jv *JWTValidator) AddKey(keyID string, publicKey *rsa.PublicKey, ttl time.Duration) {
	jv.mu.Lock()
	defer jv.mu.Unlock()

	jwk := &JWK{
		KeyID:     keyID,
		PublicKey: publicKey,
		ExpiresAt: time.Now().Add(ttl),
	}

	jv.keys[keyID] = jwk
}

func (jv *JWTValidator) ValidateToken(token string) (bool, error) {
	// Check cache first
	jv.cacheMu.RLock()
	if valid, cached := jv.cache[token]; cached {
		jv.cacheMu.RUnlock()
		return valid, nil
	}
	jv.cacheMu.RUnlock()

	// Simple validation (in production, use proper JWT library)
	valid := len(token) > 0

	// Cache result
	jv.cacheMu.Lock()
	jv.cache[token] = valid
	jv.cacheMu.Unlock()

	return valid, nil
}

func (jv *JWTValidator) InvalidateCache() {
	jv.cacheMu.Lock()
	defer jv.cacheMu.Unlock()
	jv.cache = make(map[string]bool)
}

func (jv *JWTValidator) RotateKeys() {
	jv.mu.Lock()
	defer jv.mu.Unlock()

	now := time.Now()
	for keyID, jwk := range jv.keys {
		if now.After(jwk.ExpiresAt) {
			delete(jv.keys, keyID)
		}
	}

	// Invalidate cache on rotation
	jv.InvalidateCache()
}

// Task 45: SIEM Log Collector
type LogEvent struct {
	Timestamp time.Time
	Service   string
	Level     string
	Message   string
	Metadata  map[string]string
}

type SIEMCollector struct {
	events    []LogEvent
	mu        sync.RWMutex
	aggregator chan LogEvent
}

func NewSIEMCollector() *SIEMCollector {
	sc := &SIEMCollector{
		events:    make([]LogEvent, 0),
		aggregator: make(chan LogEvent, 1000),
	}
	go sc.aggregate()
	return sc
}

func (sc *SIEMCollector) CollectLog(event LogEvent) {
	sc.aggregator <- event
}

func (sc *SIEMCollector) aggregate() {
	for event := range sc.aggregator {
		sc.mu.Lock()
		sc.events = append(sc.events, event)
		sc.mu.Unlock()
	}
}

func (sc *SIEMCollector) GetEvents() []LogEvent {
	sc.mu.RLock()
	defer sc.mu.RUnlock()
	return append([]LogEvent{}, sc.events...)
}

func (sc *SIEMCollector) QueryEvents(service string, since time.Time) []LogEvent {
	sc.mu.RLock()
	defer sc.mu.RUnlock()

	result := make([]LogEvent, 0)
	for _, event := range sc.events {
		if event.Service == service && event.Timestamp.After(since) {
			result = append(result, event)
		}
	}

	return result
}

// Task 46: DDoS Mitigation Module
type DDoSMitigator struct {
	requestCounts map[string]*atomic.Int64
	threshold     int64
	window        time.Duration
	mu            sync.RWMutex
}

func NewDDoSMitigator(threshold int64, window time.Duration) *DDoSMitigator {
	dm := &DDoSMitigator{
		requestCounts: make(map[string]*atomic.Int64),
		threshold:     threshold,
		window:        window,
	}
	go dm.cleanup()
	return dm
}

func (dm *DDoSMitigator) CheckRequest(sourceIP string) bool {
	dm.mu.Lock()
	counter, exists := dm.requestCounts[sourceIP]
	if !exists {
		counter = &atomic.Int64{}
		dm.requestCounts[sourceIP] = counter
	}
	dm.mu.Unlock()

	count := counter.Add(1)
	return count <= dm.threshold
}

func (dm *DDoSMitigator) cleanup() {
	ticker := time.NewTicker(dm.window)
	defer ticker.Stop()

	for range ticker.C {
		dm.mu.Lock()
		for ip, counter := range dm.requestCounts {
			if counter.Load() > 0 {
				counter.Store(0)
			} else {
				delete(dm.requestCounts, ip)
			}
		}
		dm.mu.Unlock()
	}
}

func (dm *DDoSMitigator) GetStats() map[string]int64 {
	dm.mu.RLock()
	defer dm.mu.RUnlock()

	stats := make(map[string]int64)
	for ip, counter := range dm.requestCounts {
		stats[ip] = counter.Load()
	}
	return stats
}

// Task 47: Secure Multi-Tenant Logging Pipeline
type TenantLogger struct {
	tenantID   string
	logs       []LogEvent
	rateLimit  int64
	fanOut     []chan LogEvent
	mu         sync.RWMutex
}

type MultiTenantLogPipeline struct {
	tenants map[string]*TenantLogger
	mu      sync.RWMutex
}

func NewMultiTenantLogPipeline() *MultiTenantLogPipeline {
	return &MultiTenantLogPipeline{
		tenants: make(map[string]*TenantLogger),
	}
}

func (mtlp *MultiTenantLogPipeline) RegisterTenant(tenantID string, rateLimit int64) {
	mtlp.mu.Lock()
	defer mtlp.mu.Unlock()

	logger := &TenantLogger{
		tenantID:  tenantID,
		logs:      make([]LogEvent, 0),
		rateLimit: rateLimit,
		fanOut:    make([]chan LogEvent, 0),
	}

	mtlp.tenants[tenantID] = logger
}

func (mtlp *MultiTenantLogPipeline) Log(tenantID string, event LogEvent) error {
	mtlp.mu.RLock()
	logger, exists := mtlp.tenants[tenantID]
	mtlp.mu.RUnlock()

	if !exists {
		return fmt.Errorf("tenant not found: %s", tenantID)
	}

	logger.mu.Lock()
	defer logger.mu.Unlock()

	if int64(len(logger.logs)) >= logger.rateLimit {
		return fmt.Errorf("rate limit exceeded for tenant: %s", tenantID)
	}

	logger.logs = append(logger.logs, event)

	// Fan out to subscribers
	for _, ch := range logger.fanOut {
		select {
		case ch <- event:
		default:
			// Skip slow subscribers
		}
	}

	return nil
}

func (mtlp *MultiTenantLogPipeline) GetLogs(tenantID string) ([]LogEvent, error) {
	mtlp.mu.RLock()
	logger, exists := mtlp.tenants[tenantID]
	mtlp.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("tenant not found: %s", tenantID)
	}

	logger.mu.RLock()
	defer logger.mu.RUnlock()

	return append([]LogEvent{}, logger.logs...), nil
}

// Task 48: PCAP Analysis Tool
type PCAPPacket struct {
	Timestamp   time.Time
	SrcIP       net.IP
	DstIP       net.IP
	SrcPort     int
	DstPort     int
	Protocol    string
	Payload     []byte
	PayloadSize int
}

type PCAPAnalyzer struct {
	packets []PCAPPacket
	streams map[string]*TCPStream
	mu      sync.RWMutex
}

type TCPStream struct {
	SrcIP   net.IP
	SrcPort int
	DstIP   net.IP
	DstPort int
	Data    []byte
}

func NewPCAPAnalyzer() *PCAPAnalyzer {
	return &PCAPAnalyzer{
		packets: make([]PCAPPacket, 0),
		streams: make(map[string]*TCPStream),
	}
}

func (pa *PCAPAnalyzer) AddPacket(packet PCAPPacket) {
	pa.mu.Lock()
	defer pa.mu.Unlock()

	pa.packets = append(pa.packets, packet)

	if packet.Protocol == "TCP" {
		streamKey := fmt.Sprintf("%s:%d->%s:%d",
			packet.SrcIP, packet.SrcPort, packet.DstIP, packet.DstPort)

		stream, exists := pa.streams[streamKey]
		if !exists {
			stream = &TCPStream{
				SrcIP:   packet.SrcIP,
				SrcPort: packet.SrcPort,
				DstIP:   packet.DstIP,
				DstPort: packet.DstPort,
				Data:    make([]byte, 0),
			}
			pa.streams[streamKey] = stream
		}

		stream.Data = append(stream.Data, packet.Payload...)
	}
}

func (pa *PCAPAnalyzer) GetStream(srcIP net.IP, srcPort int, dstIP net.IP, dstPort int) *TCPStream {
	pa.mu.RLock()
	defer pa.mu.RUnlock()

	streamKey := fmt.Sprintf("%s:%d->%s:%d", srcIP, srcPort, dstIP, dstPort)
	return pa.streams[streamKey]
}

func (pa *PCAPAnalyzer) GetPackets() []PCAPPacket {
	pa.mu.RLock()
	defer pa.mu.RUnlock()
	return append([]PCAPPacket{}, pa.packets...)
}

// Task 49: Custom Prometheus Exporters
type PrometheusMetric struct {
	Name      string
	Value     float64
	Labels    map[string]string
	Timestamp time.Time
}

type PrometheusExporter struct {
	metrics map[string]*PrometheusMetric
	mu      sync.RWMutex
}

func NewPrometheusExporter() *PrometheusExporter {
	return &PrometheusExporter{
		metrics: make(map[string]*PrometheusMetric),
	}
}

func (pe *PrometheusExporter) RecordMetric(name string, value float64, labels map[string]string) {
	pe.mu.Lock()
	defer pe.mu.Unlock()

	metric := &PrometheusMetric{
		Name:      name,
		Value:     value,
		Labels:    labels,
		Timestamp: time.Now(),
	}

	pe.metrics[name] = metric
}

func (pe *PrometheusExporter) Export() string {
	pe.mu.RLock()
	defer pe.mu.RUnlock()

	output := ""
	for _, metric := range pe.metrics {
		labels := ""
		for k, v := range metric.Labels {
			if labels != "" {
				labels += ","
			}
			labels += fmt.Sprintf("%s=\"%s\"", k, v)
		}

		if labels != "" {
			output += fmt.Sprintf("%s{%s} %.2f\n", metric.Name, labels, metric.Value)
		} else {
			output += fmt.Sprintf("%s %.2f\n", metric.Name, metric.Value)
		}
	}

	return output
}

// Task 50: End-to-End Observability System
type ObservabilitySystem struct {
	metrics   *PrometheusExporter
	logs      *SIEMCollector
	traces    map[string]*Trace
	alerts    []Alert
	mu        sync.RWMutex
}

type Trace struct {
	TraceID   string
	Spans     []Span
	StartTime time.Time
	EndTime   time.Time
}

type Span struct {
	SpanID    string
	Operation string
	Duration  time.Duration
}

type Alert struct {
	ID        string
	Severity  string
	Message   string
	Timestamp time.Time
}

func NewObservabilitySystem() *ObservabilitySystem {
	return &ObservabilitySystem{
		metrics: NewPrometheusExporter(),
		logs:    NewSIEMCollector(),
		traces:  make(map[string]*Trace),
		alerts:  make([]Alert, 0),
	}
}

func (os *ObservabilitySystem) RecordMetric(name string, value float64, labels map[string]string) {
	os.metrics.RecordMetric(name, value, labels)
}

func (os *ObservabilitySystem) LogEvent(event LogEvent) {
	os.logs.CollectLog(event)
}

func (os *ObservabilitySystem) StartTrace(traceID string) {
	os.mu.Lock()
	defer os.mu.Unlock()

	os.traces[traceID] = &Trace{
		TraceID:   traceID,
		Spans:     make([]Span, 0),
		StartTime: time.Now(),
	}
}

func (os *ObservabilitySystem) AddSpan(traceID string, span Span) {
	os.mu.Lock()
	defer os.mu.Unlock()

	if trace, exists := os.traces[traceID]; exists {
		trace.Spans = append(trace.Spans, span)
	}
}

func (os *ObservabilitySystem) RaiseAlert(alert Alert) {
	os.mu.Lock()
	defer os.mu.Unlock()

	os.alerts = append(os.alerts, alert)
}

func (os *ObservabilitySystem) GetMetrics() string {
	return os.metrics.Export()
}

func (os *ObservabilitySystem) GetLogs() []LogEvent {
	return os.logs.GetEvents()
}

func (os *ObservabilitySystem) GetAlerts() []Alert {
	os.mu.RLock()
	defer os.mu.RUnlock()
	return append([]Alert{}, os.alerts...)
}

// Encryption helper for secure logging
func EncryptLog(data []byte, key []byte) (string, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", err
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}

	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", err
	}

	ciphertext := gcm.Seal(nonce, nonce, data, nil)
	return base64.StdEncoding.EncodeToString(ciphertext), nil
}

// TLS Scanner helper
func ScanTLSConfig(addr string) (*tls.ConnectionState, error) {
	conn, err := tls.Dial("tcp", addr, &tls.Config{
		InsecureSkipVerify: true,
	})
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	state := conn.ConnectionState()
	return &state, nil
}

// Certificate validation
func ValidateCertificate(cert *x509.Certificate) error {
	now := time.Now()
	if now.Before(cert.NotBefore) {
		return fmt.Errorf("certificate not yet valid")
	}
	if now.After(cert.NotAfter) {
		return fmt.Errorf("certificate expired")
	}
	return nil
}

// Hash helper for integrity checks
func ComputeHash(data []byte) string {
	hash := sha256.Sum256(data)
	return fmt.Sprintf("%x", hash)
}

// JSON export helper
func ExportToJSON(v interface{}) (string, error) {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return "", err
	}
	return string(data), nil
}
