package observability

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"time"
)

// Task 9: Build an audit trail system for financial transaction flows
// Task 10: Design a system-wide correlation ID propagation across 50+ microservices
// Task 11: Implement distributed event logging with causal ordering
// Task 12: Build a unified "Event Timeline" visualizer for incidents
// Task 13: Implement a system for tracking cold-start events across services
// Task 14: Create a service maturity scoring engine (observability debt tracker)
// Task 15: Build a dependency graph generator from distributed traces
// Task 16: Detect missing telemetry using "canary instrumentation checks"
// Task 17: Implement health "shadow checks" in production with synthetic transactions
// Task 18: Build an observability data retention tier (hot, warm, cold)
// Task 19: Implement multi-region telemetry federation (active/active)
// Task 20: Build an alert simulation engine to test alert rules for correctness

// AuditTrail provides immutable audit trail for financial transactions
type AuditTrail struct {
	entries map[string][]*AuditEntry
	mu      sync.RWMutex
	storage AuditStorage
}

// AuditEntry represents a single audit trail entry
type AuditEntry struct {
	ID            string
	Timestamp     time.Time
	TransactionID string
	Action        string
	Actor         string
	Resource      string
	Status        string
	Metadata      map[string]interface{}
	Hash          string
	PrevHash      string
}

// AuditStorage interface for audit storage
type AuditStorage interface {
	Store(ctx context.Context, entry *AuditEntry) error
	Retrieve(ctx context.Context, id string) (*AuditEntry, error)
}

// NewAuditTrail creates a new audit trail
func NewAuditTrail(storage AuditStorage) *AuditTrail {
	return &AuditTrail{
		entries: make(map[string][]*AuditEntry),
		storage: storage,
	}
}

// Record records an audit entry
func (at *AuditTrail) Record(ctx context.Context, entry *AuditEntry) error {
	at.mu.Lock()
	defer at.mu.Unlock()

	// Get previous hash for chain
	entries := at.entries[entry.TransactionID]
	if len(entries) > 0 {
		entry.PrevHash = entries[len(entries)-1].Hash
	}

	// Calculate hash
	entry.Hash = at.calculateHash(entry)

	// Store entry
	if err := at.storage.Store(ctx, entry); err != nil {
		return err
	}

	at.entries[entry.TransactionID] = append(at.entries[entry.TransactionID], entry)

	return nil
}

func (at *AuditTrail) calculateHash(entry *AuditEntry) string {
	h := sha256.New()
	h.Write([]byte(entry.ID))
	h.Write([]byte(entry.Timestamp.String()))
	h.Write([]byte(entry.TransactionID))
	h.Write([]byte(entry.Action))
	h.Write([]byte(entry.PrevHash))
	return hex.EncodeToString(h.Sum(nil))
}

// VerifyChain verifies the integrity of an audit chain
func (at *AuditTrail) VerifyChain(transactionID string) (bool, error) {
	at.mu.RLock()
	defer at.mu.RUnlock()

	entries := at.entries[transactionID]
	if len(entries) == 0 {
		return false, fmt.Errorf("no entries found for transaction %s", transactionID)
	}

	for i, entry := range entries {
		// Verify hash
		expectedHash := at.calculateHash(entry)
		if entry.Hash != expectedHash {
			return false, fmt.Errorf("hash mismatch at entry %d", i)
		}

		// Verify chain
		if i > 0 && entry.PrevHash != entries[i-1].Hash {
			return false, fmt.Errorf("chain broken at entry %d", i)
		}
	}

	return true, nil
}

// CorrelationIDPropagator propagates correlation IDs across microservices
type CorrelationIDPropagator struct {
	correlations map[string]*CorrelationContext
	mu           sync.RWMutex
}

// CorrelationContext holds correlation context
type CorrelationContext struct {
	CorrelationID string
	TraceID       string
	ParentSpanID  string
	ServiceChain  []string
	Timestamp     time.Time
	Metadata      map[string]interface{}
}

// NewCorrelationIDPropagator creates a new correlation ID propagator
func NewCorrelationIDPropagator() *CorrelationIDPropagator {
	return &CorrelationIDPropagator{
		correlations: make(map[string]*CorrelationContext),
	}
}

// Propagate propagates correlation context to next service
func (cp *CorrelationIDPropagator) Propagate(ctx context.Context, correlationID string, service string) (*CorrelationContext, error) {
	cp.mu.Lock()
	defer cp.mu.Unlock()

	correlation, exists := cp.correlations[correlationID]
	if !exists {
		return nil, fmt.Errorf("correlation %s not found", correlationID)
	}

	// Add service to chain
	correlation.ServiceChain = append(correlation.ServiceChain, service)

	return correlation, nil
}

// CreateCorrelation creates a new correlation context
func (cp *CorrelationIDPropagator) CreateCorrelation(correlationID, traceID string) *CorrelationContext {
	cp.mu.Lock()
	defer cp.mu.Unlock()

	correlation := &CorrelationContext{
		CorrelationID: correlationID,
		TraceID:       traceID,
		ServiceChain:  make([]string, 0),
		Timestamp:     time.Now(),
		Metadata:      make(map[string]interface{}),
	}

	cp.correlations[correlationID] = correlation

	return correlation
}

// EventTimeline provides a unified event timeline for incidents
type EventTimeline struct {
	events map[string][]*TimelineEvent
	mu     sync.RWMutex
}

// TimelineEvent represents a timeline event
type TimelineEvent struct {
	ID            string
	Timestamp     time.Time
	EventType     string
	Service       string
	Description   string
	Severity      string
	CorrelationID string
	Metadata      map[string]interface{}
	CausalOrder   int64
}

// NewEventTimeline creates a new event timeline
func NewEventTimeline() *EventTimeline {
	return &EventTimeline{
		events: make(map[string][]*TimelineEvent),
	}
}

// AddEvent adds an event to the timeline
func (et *EventTimeline) AddEvent(incidentID string, event *TimelineEvent) {
	et.mu.Lock()
	defer et.mu.Unlock()

	events := et.events[incidentID]
	event.CausalOrder = int64(len(events))
	et.events[incidentID] = append(events, event)
}

// GetTimeline retrieves events for an incident
func (et *EventTimeline) GetTimeline(incidentID string) []*TimelineEvent {
	et.mu.RLock()
	defer et.mu.RUnlock()

	events := et.events[incidentID]
	result := make([]*TimelineEvent, len(events))
	copy(result, events)

	return result
}

// ServiceMaturityScorer scores service observability maturity
type ServiceMaturityScorer struct {
	scores map[string]*MaturityScore
	mu     sync.RWMutex
}

// MaturityScore represents service maturity score
type MaturityScore struct {
	ServiceName       string
	MetricsScore      float64
	LoggingScore      float64
	TracingScore      float64
	AlertingScore     float64
	DashboardScore    float64
	OverallScore      float64
	LastUpdated       time.Time
}

// NewServiceMaturityScorer creates a new service maturity scorer
func NewServiceMaturityScorer() *ServiceMaturityScorer {
	return &ServiceMaturityScorer{
		scores: make(map[string]*MaturityScore),
	}
}

// ScoreService calculates maturity score for a service
func (sms *ServiceMaturityScorer) ScoreService(serviceName string, metrics, logging, tracing, alerting, dashboard float64) *MaturityScore {
	sms.mu.Lock()
	defer sms.mu.Unlock()

	overall := (metrics + logging + tracing + alerting + dashboard) / 5.0

	score := &MaturityScore{
		ServiceName:    serviceName,
		MetricsScore:   metrics,
		LoggingScore:   logging,
		TracingScore:   tracing,
		AlertingScore:  alerting,
		DashboardScore: dashboard,
		OverallScore:   overall,
		LastUpdated:    time.Now(),
	}

	sms.scores[serviceName] = score

	return score
}

// GetScore retrieves maturity score for a service
func (sms *ServiceMaturityScorer) GetScore(serviceName string) (*MaturityScore, error) {
	sms.mu.RLock()
	defer sms.mu.RUnlock()

	score, exists := sms.scores[serviceName]
	if !exists {
		return nil, fmt.Errorf("score not found for service %s", serviceName)
	}

	return score, nil
}

// DependencyGraph generates dependency graphs from traces
type DependencyGraph struct {
	nodes map[string]*DependencyNode
	edges map[string][]*DependencyEdge
	mu    sync.RWMutex
}

// DependencyNode represents a service node
type DependencyNode struct {
	ServiceName string
	CallCount   int64
	ErrorCount  int64
}

// DependencyEdge represents a service dependency
type DependencyEdge struct {
	From      string
	To        string
	CallCount int64
	Latency   time.Duration
}

// NewDependencyGraph creates a new dependency graph
func NewDependencyGraph() *DependencyGraph {
	return &DependencyGraph{
		nodes: make(map[string]*DependencyNode),
		edges: make(map[string][]*DependencyEdge),
	}
}

// AddDependency adds a dependency from trace data
func (dg *DependencyGraph) AddDependency(from, to string, latency time.Duration) {
	dg.mu.Lock()
	defer dg.mu.Unlock()

	// Add nodes
	if _, exists := dg.nodes[from]; !exists {
		dg.nodes[from] = &DependencyNode{ServiceName: from}
	}
	if _, exists := dg.nodes[to]; !exists {
		dg.nodes[to] = &DependencyNode{ServiceName: to}
	}

	dg.nodes[from].CallCount++

	// Add edge
	edges := dg.edges[from]
	found := false
	for _, edge := range edges {
		if edge.To == to {
			edge.CallCount++
			edge.Latency = (edge.Latency + latency) / 2 // Average
			found = true
			break
		}
	}

	if !found {
		edge := &DependencyEdge{
			From:      from,
			To:        to,
			CallCount: 1,
			Latency:   latency,
		}
		dg.edges[from] = append(dg.edges[from], edge)
	}
}

// GetGraph returns the dependency graph
func (dg *DependencyGraph) GetGraph() (map[string]*DependencyNode, map[string][]*DependencyEdge) {
	dg.mu.RLock()
	defer dg.mu.RUnlock()

	return dg.nodes, dg.edges
}

// RetentionTierManager manages observability data retention tiers
type RetentionTierManager struct {
	hotTier  DataTier
	warmTier DataTier
	coldTier DataTier
	mu       sync.RWMutex
}

// DataTier represents a retention tier
type DataTier interface {
	Store(ctx context.Context, data interface{}) error
	Retrieve(ctx context.Context, id string) (interface{}, error)
	Delete(ctx context.Context, id string) error
}

// RetentionPolicy defines retention policy
type RetentionPolicy struct {
	HotDuration  time.Duration
	WarmDuration time.Duration
	ColdDuration time.Duration
}

// NewRetentionTierManager creates a new retention tier manager
func NewRetentionTierManager(hot, warm, cold DataTier) *RetentionTierManager {
	return &RetentionTierManager{
		hotTier:  hot,
		warmTier: warm,
		coldTier: cold,
	}
}

// Store stores data in the hot tier
func (rtm *RetentionTierManager) Store(ctx context.Context, data interface{}) error {
	rtm.mu.RLock()
	defer rtm.mu.RUnlock()

	return rtm.hotTier.Store(ctx, data)
}

// AlertSimulator simulates alerts to test alert rules
type AlertSimulator struct {
	rules  map[string]*AlertRule
	mu     sync.RWMutex
}

// AlertRule represents an alert rule
type AlertRule struct {
	Name      string
	Condition func(value float64) bool
	Message   string
}

// NewAlertSimulator creates a new alert simulator
func NewAlertSimulator() *AlertSimulator {
	return &AlertSimulator{
		rules: make(map[string]*AlertRule),
	}
}

// AddRule adds an alert rule
func (as *AlertSimulator) AddRule(name string, rule *AlertRule) {
	as.mu.Lock()
	defer as.mu.Unlock()

	as.rules[name] = rule
}

// Simulate simulates alert conditions
func (as *AlertSimulator) Simulate(value float64) []string {
	as.mu.RLock()
	defer as.mu.RUnlock()

	triggered := make([]string, 0)

	for name, rule := range as.rules {
		if rule.Condition(value) {
			triggered = append(triggered, name)
		}
	}

	return triggered
}
