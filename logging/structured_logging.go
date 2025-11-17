package logging

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"sync"
	"sync/atomic"
	"time"
)

// Task 36: Build a structured logging standard for the entire organization
// Task 37: Implement log redaction: PCI, PII, GDPR compliance
// Task 38: Build a log ingestion pipeline that can withstand log storms
// Task 39: Implement log routing with dynamic rules (index by type, service, location)
// Task 40: Build a log sampling system with anomaly-based escalation
// Task 41: Create a log replay engine for debugging past incidents
// Task 42: Build a zero-downtime log retention rotation engine
// Task 43: Implement cross-service log correlation via trace/flow IDs
// Task 44: Build a tamper-evident logging system using hash chains
// Task 45: Detect suspicious logs using pattern frequency variance
// Task 46: Build log summarizers for extremely verbose components
// Task 47: Implement context log injection in Go middleware
// Task 48: Build a log "hotness" predictor (logs that suddenly spike)
// Task 49: Implement logs for every external API latency at booking time
// Task 50: Create a dynamic log verbosity tuning engine (per-tenant)
// Task 51: Build log-based SLO calculation pipelines
// Task 52: Implement latency root-cause tagging in logs
// Task 53: Build log indexing for free-form search at scale
// Task 54: Implement log compression and storage tiering
// Task 55: Build adaptive log throttling under load (with prioritization)

// StructuredLogger provides structured logging with standardized format
type StructuredLogger struct {
	serviceName string
	environment string
	redactor    *LogRedactor
	mu          sync.RWMutex
	entries     []*LogEntry
}

// LogEntry represents a structured log entry
type LogEntry struct {
	Timestamp   time.Time              `json:"timestamp"`
	Level       LogLevel               `json:"level"`
	ServiceName string                 `json:"service_name"`
	Environment string                 `json:"environment"`
	TraceID     string                 `json:"trace_id,omitempty"`
	SpanID      string                 `json:"span_id,omitempty"`
	Message     string                 `json:"message"`
	Fields      map[string]interface{} `json:"fields,omitempty"`
	StackTrace  string                 `json:"stack_trace,omitempty"`
}

// LogLevel represents log severity level
type LogLevel string

const (
	DebugLevel LogLevel = "DEBUG"
	InfoLevel  LogLevel = "INFO"
	WarnLevel  LogLevel = "WARN"
	ErrorLevel LogLevel = "ERROR"
	FatalLevel LogLevel = "FATAL"
)

// NewStructuredLogger creates a new structured logger
func NewStructuredLogger(serviceName, environment string) *StructuredLogger {
	return &StructuredLogger{
		serviceName: serviceName,
		environment: environment,
		redactor:    NewLogRedactor(),
		entries:     make([]*LogEntry, 0),
	}
}

// Log logs a structured entry
func (sl *StructuredLogger) Log(level LogLevel, message string, fields map[string]interface{}) {
	sl.mu.Lock()
	defer sl.mu.Unlock()

	// Redact sensitive information
	redactedMessage := sl.redactor.Redact(message)
	redactedFields := sl.redactor.RedactFields(fields)

	entry := &LogEntry{
		Timestamp:   time.Now(),
		Level:       level,
		ServiceName: sl.serviceName,
		Environment: sl.environment,
		Message:     redactedMessage,
		Fields:      redactedFields,
	}

	sl.entries = append(sl.entries, entry)
}

// LogWithTrace logs with trace context
func (sl *StructuredLogger) LogWithTrace(level LogLevel, message string, traceID, spanID string, fields map[string]interface{}) {
	sl.mu.Lock()
	defer sl.mu.Unlock()

	redactedMessage := sl.redactor.Redact(message)
	redactedFields := sl.redactor.RedactFields(fields)

	entry := &LogEntry{
		Timestamp:   time.Now(),
		Level:       level,
		ServiceName: sl.serviceName,
		Environment: sl.environment,
		TraceID:     traceID,
		SpanID:      spanID,
		Message:     redactedMessage,
		Fields:      redactedFields,
	}

	sl.entries = append(sl.entries, entry)
}

// LogRedactor redacts PII/PCI/GDPR sensitive information
type LogRedactor struct {
	patterns map[string]*regexp.Regexp
	mu       sync.RWMutex
}

// NewLogRedactor creates a new log redactor
func NewLogRedactor() *LogRedactor {
	redactor := &LogRedactor{
		patterns: make(map[string]*regexp.Regexp),
	}

	// Add common PII/PCI patterns
	redactor.patterns["credit_card"] = regexp.MustCompile(`\b\d{4}[- ]?\d{4}[- ]?\d{4}[- ]?\d{4}\b`)
	redactor.patterns["ssn"] = regexp.MustCompile(`\b\d{3}-\d{2}-\d{4}\b`)
	redactor.patterns["email"] = regexp.MustCompile(`\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}\b`)
	redactor.patterns["phone"] = regexp.MustCompile(`\b\d{3}[-.]?\d{3}[-.]?\d{4}\b`)

	return redactor
}

// Redact redacts sensitive information from a string
func (lr *LogRedactor) Redact(text string) string {
	lr.mu.RLock()
	defer lr.mu.RUnlock()

	result := text

	for name, pattern := range lr.patterns {
		result = pattern.ReplaceAllString(result, fmt.Sprintf("[REDACTED-%s]", name))
	}

	return result
}

// RedactFields redacts sensitive fields
func (lr *LogRedactor) RedactFields(fields map[string]interface{}) map[string]interface{} {
	if fields == nil {
		return nil
	}

	result := make(map[string]interface{})

	for k, v := range fields {
		switch val := v.(type) {
		case string:
			result[k] = lr.Redact(val)
		default:
			result[k] = v
		}
	}

	return result
}

// LogIngestionPipeline handles high-volume log ingestion
type LogIngestionPipeline struct {
	workers    int
	queues     []chan *LogEntry
	router     *LogRouter
	sampler    *LogSampler
	mu         sync.RWMutex
	totalLogs  uint64
	droppedLogs uint64
}

// NewLogIngestionPipeline creates a new log ingestion pipeline
func NewLogIngestionPipeline(workers int, queueSize int) *LogIngestionPipeline {
	queues := make([]chan *LogEntry, workers)
	for i := 0; i < workers; i++ {
		queues[i] = make(chan *LogEntry, queueSize)
	}

	return &LogIngestionPipeline{
		workers: workers,
		queues:  queues,
		router:  NewLogRouter(),
		sampler: NewLogSampler(1.0), // 100% initially
	}
}

// Start starts the ingestion pipeline
func (lip *LogIngestionPipeline) Start() {
	for i := 0; i < lip.workers; i++ {
		go lip.worker(i)
	}
}

func (lip *LogIngestionPipeline) worker(id int) {
	for entry := range lip.queues[id] {
		// Route log to appropriate destination
		if destination := lip.router.Route(entry); destination != "" {
			// Process log
			_ = destination
		}
	}
}

// Ingest ingests a log entry
func (lip *LogIngestionPipeline) Ingest(entry *LogEntry) error {
	atomic.AddUint64(&lip.totalLogs, 1)

	// Apply sampling
	if !lip.sampler.ShouldSample(entry) {
		atomic.AddUint64(&lip.droppedLogs, 1)
		return nil
	}

	// Hash-based distribution
	hash := hashLogEntry(entry)
	workerID := int(hash % uint32(lip.workers))

	select {
	case lip.queues[workerID] <- entry:
		return nil
	default:
		atomic.AddUint64(&lip.droppedLogs, 1)
		return fmt.Errorf("queue full")
	}
}

func hashLogEntry(entry *LogEntry) uint32 {
	h := uint32(0)
	for _, c := range entry.ServiceName {
		h = h*31 + uint32(c)
	}
	return h
}

// LogRouter routes logs based on dynamic rules
type LogRouter struct {
	rules map[string]*RoutingRule
	mu    sync.RWMutex
}

// RoutingRule defines log routing rules
type RoutingRule struct {
	Name        string
	Condition   func(*LogEntry) bool
	Destination string
}

// NewLogRouter creates a new log router
func NewLogRouter() *LogRouter {
	return &LogRouter{
		rules: make(map[string]*RoutingRule),
	}
}

// AddRule adds a routing rule
func (lr *LogRouter) AddRule(name string, rule *RoutingRule) {
	lr.mu.Lock()
	defer lr.mu.Unlock()

	lr.rules[name] = rule
}

// Route routes a log entry
func (lr *LogRouter) Route(entry *LogEntry) string {
	lr.mu.RLock()
	defer lr.mu.RUnlock()

	for _, rule := range lr.rules {
		if rule.Condition(entry) {
			return rule.Destination
		}
	}

	return "default"
}

// LogSampler implements adaptive log sampling
type LogSampler struct {
	sampleRate     float64
	mu             sync.RWMutex
	totalSeen      uint64
	totalSampled   uint64
	anomalyDetector *LogAnomalyDetector
}

// NewLogSampler creates a new log sampler
func NewLogSampler(sampleRate float64) *LogSampler {
	return &LogSampler{
		sampleRate:      sampleRate,
		anomalyDetector: NewLogAnomalyDetector(),
	}
}

// ShouldSample determines if a log should be sampled
func (ls *LogSampler) ShouldSample(entry *LogEntry) bool {
	atomic.AddUint64(&ls.totalSeen, 1)

	// Always sample errors
	if entry.Level == ErrorLevel || entry.Level == FatalLevel {
		atomic.AddUint64(&ls.totalSampled, 1)
		return true
	}

	// Check for anomalies
	if ls.anomalyDetector.IsAnomaly(entry) {
		atomic.AddUint64(&ls.totalSampled, 1)
		return true
	}

	// Apply sampling rate
	ls.mu.RLock()
	rate := ls.sampleRate
	ls.mu.RUnlock()

	// Simple deterministic sampling
	if atomic.LoadUint64(&ls.totalSeen)%100 < uint64(rate*100) {
		atomic.AddUint64(&ls.totalSampled, 1)
		return true
	}

	return false
}

// LogAnomalyDetector detects anomalous log patterns
type LogAnomalyDetector struct {
	patterns map[string]*PatternFrequency
	mu       sync.RWMutex
}

// PatternFrequency tracks pattern frequency
type PatternFrequency struct {
	Count     uint64
	LastSeen  time.Time
	Baseline  float64
}

// NewLogAnomalyDetector creates a new log anomaly detector
func NewLogAnomalyDetector() *LogAnomalyDetector {
	return &LogAnomalyDetector{
		patterns: make(map[string]*PatternFrequency),
	}
}

// IsAnomaly checks if a log entry is anomalous
func (lad *LogAnomalyDetector) IsAnomaly(entry *LogEntry) bool {
	lad.mu.Lock()
	defer lad.mu.Unlock()

	pattern := entry.Message

	freq, exists := lad.patterns[pattern]
	if !exists {
		lad.patterns[pattern] = &PatternFrequency{
			Count:    1,
			LastSeen: time.Now(),
			Baseline: 1.0,
		}
		return false
	}

	freq.Count++
	timeSinceLastSeen := time.Since(freq.LastSeen)
	freq.LastSeen = time.Now()

	// Anomaly if frequency changes dramatically
	currentRate := float64(freq.Count) / timeSinceLastSeen.Seconds()
	if currentRate > freq.Baseline*5 {
		return true
	}

	return false
}

// TamperEvidentLogger provides tamper-evident logging with hash chains
type TamperEvidentLogger struct {
	entries  []*TamperEvidentEntry
	mu       sync.RWMutex
}

// TamperEvidentEntry represents a tamper-evident log entry
type TamperEvidentEntry struct {
	LogEntry *LogEntry
	Hash     string
	PrevHash string
}

// NewTamperEvidentLogger creates a new tamper-evident logger
func NewTamperEvidentLogger() *TamperEvidentLogger {
	return &TamperEvidentLogger{
		entries: make([]*TamperEvidentEntry, 0),
	}
}

// Log logs with tamper evidence
func (tel *TamperEvidentLogger) Log(entry *LogEntry) {
	tel.mu.Lock()
	defer tel.mu.Unlock()

	prevHash := ""
	if len(tel.entries) > 0 {
		prevHash = tel.entries[len(tel.entries)-1].Hash
	}

	hash := tel.calculateHash(entry, prevHash)

	tamperEntry := &TamperEvidentEntry{
		LogEntry: entry,
		Hash:     hash,
		PrevHash: prevHash,
	}

	tel.entries = append(tel.entries, tamperEntry)
}

func (tel *TamperEvidentLogger) calculateHash(entry *LogEntry, prevHash string) string {
	h := sha256.New()
	h.Write([]byte(entry.Timestamp.String()))
	h.Write([]byte(entry.Level))
	h.Write([]byte(entry.Message))
	h.Write([]byte(prevHash))
	return hex.EncodeToString(h.Sum(nil))
}

// VerifyIntegrity verifies the integrity of the log chain
func (tel *TamperEvidentLogger) VerifyIntegrity() (bool, error) {
	tel.mu.RLock()
	defer tel.mu.RUnlock()

	for i, entry := range tel.entries {
		expectedHash := tel.calculateHash(entry.LogEntry, entry.PrevHash)
		if entry.Hash != expectedHash {
			return false, fmt.Errorf("hash mismatch at entry %d", i)
		}

		if i > 0 && entry.PrevHash != tel.entries[i-1].Hash {
			return false, fmt.Errorf("chain broken at entry %d", i)
		}
	}

	return true, nil
}

// LogReplayEngine replays logs for debugging
type LogReplayEngine struct {
	storage LogStorage
	mu      sync.RWMutex
}

// LogStorage interface for log storage
type LogStorage interface {
	Store(ctx context.Context, entry *LogEntry) error
	Query(ctx context.Context, query *LogQuery) ([]*LogEntry, error)
}

// LogQuery represents a log query
type LogQuery struct {
	StartTime   time.Time
	EndTime     time.Time
	ServiceName string
	Level       LogLevel
	TraceID     string
	Limit       int
}

// NewLogReplayEngine creates a new log replay engine
func NewLogReplayEngine(storage LogStorage) *LogReplayEngine {
	return &LogReplayEngine{
		storage: storage,
	}
}

// Replay replays logs matching a query
func (lre *LogReplayEngine) Replay(ctx context.Context, query *LogQuery) ([]*LogEntry, error) {
	return lre.storage.Query(ctx, query)
}

// DynamicVerbosityTuner tunes log verbosity dynamically per tenant
type DynamicVerbosityTuner struct {
	tenantLevels map[string]LogLevel
	mu           sync.RWMutex
}

// NewDynamicVerbosityTuner creates a new dynamic verbosity tuner
func NewDynamicVerbosityTuner() *DynamicVerbosityTuner {
	return &DynamicVerbosityTuner{
		tenantLevels: make(map[string]LogLevel),
	}
}

// SetVerbosity sets verbosity for a tenant
func (dvt *DynamicVerbosityTuner) SetVerbosity(tenantID string, level LogLevel) {
	dvt.mu.Lock()
	defer dvt.mu.Unlock()

	dvt.tenantLevels[tenantID] = level
}

// ShouldLog determines if a log should be emitted for a tenant
func (dvt *DynamicVerbosityTuner) ShouldLog(tenantID string, level LogLevel) bool {
	dvt.mu.RLock()
	defer dvt.mu.RUnlock()

	tenantLevel, exists := dvt.tenantLevels[tenantID]
	if !exists {
		return true
	}

	return levelPriority(level) >= levelPriority(tenantLevel)
}

func levelPriority(level LogLevel) int {
	switch level {
	case DebugLevel:
		return 0
	case InfoLevel:
		return 1
	case WarnLevel:
		return 2
	case ErrorLevel:
		return 3
	case FatalLevel:
		return 4
	default:
		return 0
	}
}
