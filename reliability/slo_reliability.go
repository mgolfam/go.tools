package reliability

import (
	"context"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// Task 76: Build per-endpoint SLOs with error/latency budgets
// Task 77: Implement canary deployments with automatic SLO checks
// Task 78: Build an error-budget-aware global traffic router
// Task 79: Implement reliability risk scoring for each microservice
// Task 80: Build a synthetic monitoring system for critical workflows (e.g., flight search)
// Task 81: Implement chaos experiments (network latency, packet loss, DNS failures)
// Task 82: Model MTBF and MTTR for all services
// Task 83: Build an "early warning system" detecting SLA degradation
// Task 84: Implement SLO burn-rate alerts (fast & slow burn)
// Task 85: Build global failover simulation tools (region outage drills)
// Task 86: Implement budget-based progressive delivery gates
// Task 87: Build real-time redundancy scoring for all backend components
// Task 88: Implement availability horizon forecasting using historical data
// Task 89: Monitor rate-limit exhaustion and throttling behavior
// Task 90: Build customer journey monitoring: every click → backend flow tracking

// SLOManager manages Service Level Objectives
type SLOManager struct {
	slos         map[string]*SLO
	measurements map[string]*SLOMeasurement
	mu           sync.RWMutex
}

// SLO defines a service level objective
type SLO struct {
	Name              string
	TargetAvailability float64 // e.g., 0.999 for 99.9%
	TargetLatencyP99  time.Duration
	ErrorBudget       float64 // Remaining error budget (0.0 - 1.0)
	BudgetWindow      time.Duration
}

// SLOMeasurement tracks SLO measurements
type SLOMeasurement struct {
	TotalRequests   uint64
	SuccessRequests uint64
	TotalLatency    time.Duration
	LatencySamples  []time.Duration
	LastReset       time.Time
	mu              sync.RWMutex
}

// NewSLOManager creates a new SLO manager
func NewSLOManager() *SLOManager {
	return &SLOManager{
		slos:         make(map[string]*SLO),
		measurements: make(map[string]*SLOMeasurement),
	}
}

// RegisterSLO registers an SLO
func (sm *SLOManager) RegisterSLO(name string, slo *SLO) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	sm.slos[name] = slo
	sm.measurements[name] = &SLOMeasurement{
		LatencySamples: make([]time.Duration, 0),
		LastReset:      time.Now(),
	}
}

// RecordRequest records a request result
func (sm *SLOManager) RecordRequest(name string, success bool, latency time.Duration) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	measurement, exists := sm.measurements[name]
	if !exists {
		return
	}

	measurement.mu.Lock()
	defer measurement.mu.Unlock()

	atomic.AddUint64(&measurement.TotalRequests, 1)
	if success {
		atomic.AddUint64(&measurement.SuccessRequests, 1)
	}

	measurement.TotalLatency += latency
	measurement.LatencySamples = append(measurement.LatencySamples, latency)

	// Keep last 1000 samples
	if len(measurement.LatencySamples) > 1000 {
		measurement.LatencySamples = measurement.LatencySamples[len(measurement.LatencySamples)-1000:]
	}
}

// GetSLOStatus returns current SLO status
func (sm *SLOManager) GetSLOStatus(name string) (*SLOStatus, error) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	slo, sloExists := sm.slos[name]
	measurement, measurementExists := sm.measurements[name]

	if !sloExists || !measurementExists {
		return nil, fmt.Errorf("SLO %s not found", name)
	}

	measurement.mu.RLock()
	defer measurement.mu.RUnlock()

	totalRequests := atomic.LoadUint64(&measurement.TotalRequests)
	successRequests := atomic.LoadUint64(&measurement.SuccessRequests)

	availability := 0.0
	if totalRequests > 0 {
		availability = float64(successRequests) / float64(totalRequests)
	}

	// Calculate error budget consumption
	errorBudgetConsumed := 0.0
	if slo.TargetAvailability > 0 {
		errorBudgetConsumed = (slo.TargetAvailability - availability) / (1.0 - slo.TargetAvailability)
	}

	return &SLOStatus{
		Name:               name,
		Availability:       availability,
		TargetAvailability: slo.TargetAvailability,
		ErrorBudget:        1.0 - errorBudgetConsumed,
		TotalRequests:      totalRequests,
		SuccessRequests:    successRequests,
	}, nil
}

// SLOStatus represents current SLO status
type SLOStatus struct {
	Name               string
	Availability       float64
	TargetAvailability float64
	ErrorBudget        float64
	TotalRequests      uint64
	SuccessRequests    uint64
}

// CanaryDeployment manages canary deployments with SLO checks
type CanaryDeployment struct {
	canaryTraffic float64
	sloManager    *SLOManager
	autoRollback  bool
	mu            sync.RWMutex
}

// NewCanaryDeployment creates a new canary deployment manager
func NewCanaryDeployment(sloManager *SLOManager) *CanaryDeployment {
	return &CanaryDeployment{
		canaryTraffic: 0.05, // Start with 5%
		sloManager:    sloManager,
		autoRollback:  true,
	}
}

// IncreaseTraffic increases canary traffic if SLOs are met
func (cd *CanaryDeployment) IncreaseTraffic(sloName string) error {
	cd.mu.Lock()
	defer cd.mu.Unlock()

	status, err := cd.sloManager.GetSLOStatus(sloName)
	if err != nil {
		return err
	}

	// Check if SLOs are met
	if status.ErrorBudget < 0.2 { // Less than 20% error budget remaining
		if cd.autoRollback {
			cd.canaryTraffic = 0
			return fmt.Errorf("auto-rollback triggered: error budget too low")
		}
		return fmt.Errorf("cannot increase traffic: error budget too low")
	}

	// Increase traffic gradually
	cd.canaryTraffic = math.Min(1.0, cd.canaryTraffic*2)

	return nil
}

// GetCanaryTraffic returns current canary traffic percentage
func (cd *CanaryDeployment) GetCanaryTraffic() float64 {
	cd.mu.RLock()
	defer cd.mu.RUnlock()

	return cd.canaryTraffic
}

// ErrorBudgetRouter routes traffic based on error budget
type ErrorBudgetRouter struct {
	regions      map[string]*RegionHealth
	mu           sync.RWMutex
}

// RegionHealth tracks region health
type RegionHealth struct {
	Region      string
	ErrorBudget float64
	Latency     time.Duration
	Healthy     bool
}

// NewErrorBudgetRouter creates a new error budget-aware router
func NewErrorBudgetRouter() *ErrorBudgetRouter {
	return &ErrorBudgetRouter{
		regions: make(map[string]*RegionHealth),
	}
}

// UpdateRegionHealth updates health for a region
func (ebr *ErrorBudgetRouter) UpdateRegionHealth(region string, errorBudget float64, latency time.Duration) {
	ebr.mu.Lock()
	defer ebr.mu.Unlock()

	ebr.regions[region] = &RegionHealth{
		Region:      region,
		ErrorBudget: errorBudget,
		Latency:     latency,
		Healthy:     errorBudget > 0.1, // Healthy if >10% error budget
	}
}

// SelectRegion selects the best region based on error budget
func (ebr *ErrorBudgetRouter) SelectRegion() string {
	ebr.mu.RLock()
	defer ebr.mu.RUnlock()

	bestRegion := ""
	bestScore := 0.0

	for _, health := range ebr.regions {
		if !health.Healthy {
			continue
		}

		// Score based on error budget and latency
		score := health.ErrorBudget * (1.0 / float64(health.Latency.Milliseconds()))

		if score > bestScore {
			bestScore = score
			bestRegion = health.Region
		}
	}

	return bestRegion
}

// ReliabilityRiskScorer scores reliability risk for microservices
type ReliabilityRiskScorer struct {
	scores map[string]*RiskScore
	mu     sync.RWMutex
}

// RiskScore represents reliability risk score
type RiskScore struct {
	ServiceName      string
	AvailabilityRisk float64
	LatencyRisk      float64
	DependencyRisk   float64
	OverallRisk      float64
	LastUpdated      time.Time
}

// NewReliabilityRiskScorer creates a new reliability risk scorer
func NewReliabilityRiskScorer() *ReliabilityRiskScorer {
	return &ReliabilityRiskScorer{
		scores: make(map[string]*RiskScore),
	}
}

// CalculateRisk calculates risk score for a service
func (rrs *ReliabilityRiskScorer) CalculateRisk(serviceName string, availability, latencyP99 float64, dependencies int) *RiskScore {
	rrs.mu.Lock()
	defer rrs.mu.Unlock()

	availabilityRisk := 1.0 - availability
	latencyRisk := math.Min(1.0, latencyP99/1000.0) // Normalize to 0-1
	dependencyRisk := math.Min(1.0, float64(dependencies)/20.0)

	overallRisk := (availabilityRisk*0.4 + latencyRisk*0.3 + dependencyRisk*0.3)

	score := &RiskScore{
		ServiceName:      serviceName,
		AvailabilityRisk: availabilityRisk,
		LatencyRisk:      latencyRisk,
		DependencyRisk:   dependencyRisk,
		OverallRisk:      overallRisk,
		LastUpdated:      time.Now(),
	}

	rrs.scores[serviceName] = score

	return score
}

// SyntheticMonitor monitors critical workflows with synthetic transactions
type SyntheticMonitor struct {
	workflows map[string]*Workflow
	results   map[string]*WorkflowResult
	mu        sync.RWMutex
}

// Workflow represents a synthetic workflow
type Workflow struct {
	Name  string
	Steps []WorkflowStep
}

// WorkflowStep represents a step in a workflow
type WorkflowStep struct {
	Name     string
	Execute  func(ctx context.Context) error
	Timeout  time.Duration
}

// WorkflowResult holds workflow execution result
type WorkflowResult struct {
	Success   bool
	Duration  time.Duration
	FailedStep string
	Timestamp time.Time
}

// NewSyntheticMonitor creates a new synthetic monitor
func NewSyntheticMonitor() *SyntheticMonitor {
	return &SyntheticMonitor{
		workflows: make(map[string]*Workflow),
		results:   make(map[string]*WorkflowResult),
	}
}

// RegisterWorkflow registers a synthetic workflow
func (sm *SyntheticMonitor) RegisterWorkflow(name string, workflow *Workflow) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	sm.workflows[name] = workflow
}

// ExecuteWorkflow executes a synthetic workflow
func (sm *SyntheticMonitor) ExecuteWorkflow(ctx context.Context, name string) (*WorkflowResult, error) {
	sm.mu.RLock()
	workflow, exists := sm.workflows[name]
	sm.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("workflow %s not found", name)
	}

	start := time.Now()
	result := &WorkflowResult{
		Success:   true,
		Timestamp: start,
	}

	for _, step := range workflow.Steps {
		stepCtx, cancel := context.WithTimeout(ctx, step.Timeout)
		err := step.Execute(stepCtx)
		cancel()

		if err != nil {
			result.Success = false
			result.FailedStep = step.Name
			break
		}
	}

	result.Duration = time.Since(start)

	sm.mu.Lock()
	sm.results[name] = result
	sm.mu.Unlock()

	return result, nil
}

// ChaosExperimenter runs chaos experiments
type ChaosExperimenter struct {
	experiments map[string]*ChaosExperiment
	active      bool
	mu          sync.RWMutex
}

// ChaosExperiment defines a chaos experiment
type ChaosExperiment struct {
	Name         string
	Type         ExperimentType
	Target       string
	Parameters   map[string]interface{}
	Duration     time.Duration
}

// ExperimentType defines type of chaos experiment
type ExperimentType string

const (
	ExperimentNetworkLatency ExperimentType = "network_latency"
	ExperimentPacketLoss     ExperimentType = "packet_loss"
	ExperimentDNSFailure     ExperimentType = "dns_failure"
	ExperimentCPUStress      ExperimentType = "cpu_stress"
	ExperimentMemoryStress   ExperimentType = "memory_stress"
)

// NewChaosExperimenter creates a new chaos experimenter
func NewChaosExperimenter() *ChaosExperimenter {
	return &ChaosExperimenter{
		experiments: make(map[string]*ChaosExperiment),
	}
}

// RunExperiment runs a chaos experiment
func (ce *ChaosExperimenter) RunExperiment(ctx context.Context, experiment *ChaosExperiment) error {
	ce.mu.Lock()
	ce.active = true
	ce.experiments[experiment.Name] = experiment
	ce.mu.Unlock()

	// Simulate experiment
	time.Sleep(experiment.Duration)

	ce.mu.Lock()
	ce.active = false
	delete(ce.experiments, experiment.Name)
	ce.mu.Unlock()

	return nil
}

// MTBFMTTRCalculator calculates MTBF and MTTR
type MTBFMTTRCalculator struct {
	incidents map[string][]*Incident
	mu        sync.RWMutex
}

// Incident represents a service incident
type Incident struct {
	ServiceName string
	StartTime   time.Time
	EndTime     time.Time
	Duration    time.Duration
	Resolved    bool
}

// NewMTBFMTTRCalculator creates a new MTBF/MTTR calculator
func NewMTBFMTTRCalculator() *MTBFMTTRCalculator {
	return &MTBFMTTRCalculator{
		incidents: make(map[string][]*Incident),
	}
}

// RecordIncident records a service incident
func (mc *MTBFMTTRCalculator) RecordIncident(incident *Incident) {
	mc.mu.Lock()
	defer mc.mu.Unlock()

	mc.incidents[incident.ServiceName] = append(mc.incidents[incident.ServiceName], incident)
}

// CalculateMTBF calculates Mean Time Between Failures
func (mc *MTBFMTTRCalculator) CalculateMTBF(serviceName string, period time.Duration) time.Duration {
	mc.mu.RLock()
	defer mc.mu.RUnlock()

	incidents := mc.incidents[serviceName]
	if len(incidents) <= 1 {
		return period
	}

	return period / time.Duration(len(incidents))
}

// CalculateMTTR calculates Mean Time To Recover
func (mc *MTBFMTTRCalculator) CalculateMTTR(serviceName string) time.Duration {
	mc.mu.RLock()
	defer mc.mu.RUnlock()

	incidents := mc.incidents[serviceName]
	if len(incidents) == 0 {
		return 0
	}

	totalDuration := time.Duration(0)
	count := 0

	for _, incident := range incidents {
		if incident.Resolved {
			totalDuration += incident.Duration
			count++
		}
	}

	if count == 0 {
		return 0
	}

	return totalDuration / time.Duration(count)
}

// SLOBurnRateAlerter alerts on SLO burn rate
type SLOBurnRateAlerter struct {
	burnRates map[string]*BurnRate
	mu        sync.RWMutex
}

// BurnRate tracks error budget burn rate
type BurnRate struct {
	ServiceName  string
	FastBurnRate float64 // 1-hour window
	SlowBurnRate float64 // 24-hour window
	Threshold    float64
}

// NewSLOBurnRateAlerter creates a new SLO burn rate alerter
func NewSLOBurnRateAlerter() *SLOBurnRateAlerter {
	return &SLOBurnRateAlerter{
		burnRates: make(map[string]*BurnRate),
	}
}

// CheckBurnRate checks if burn rate exceeds threshold
func (sbra *SLOBurnRateAlerter) CheckBurnRate(serviceName string, errorBudgetConsumed, timeElapsed float64) (bool, string) {
	sbra.mu.Lock()
	defer sbra.mu.Unlock()

	burnRate := errorBudgetConsumed / timeElapsed

	// Fast burn: consuming >2% per hour
	if burnRate > 0.02 {
		return true, "fast"
	}

	// Slow burn: consuming >0.1% per hour
	if burnRate > 0.001 {
		return true, "slow"
	}

	return false, ""
}

// FailoverSimulator simulates global failovers
type FailoverSimulator struct {
	regions map[string]*Region
	mu      sync.RWMutex
}

// Region represents a region in failover simulation
type Region struct {
	Name    string
	Healthy bool
	Capacity int
	Load     int
}

// NewFailoverSimulator creates a new failover simulator
func NewFailoverSimulator() *FailoverSimulator {
	return &FailoverSimulator{
		regions: make(map[string]*Region),
	}
}

// SimulateOutage simulates a region outage
func (fs *FailoverSimulator) SimulateOutage(regionName string) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	region, exists := fs.regions[regionName]
	if !exists {
		return fmt.Errorf("region %s not found", regionName)
	}

	region.Healthy = false

	// Redistribute load to healthy regions
	load := region.Load
	healthyRegions := make([]*Region, 0)

	for _, r := range fs.regions {
		if r.Healthy && r.Name != regionName {
			healthyRegions = append(healthyRegions, r)
		}
	}

	if len(healthyRegions) == 0 {
		return fmt.Errorf("no healthy regions available")
	}

	loadPerRegion := load / len(healthyRegions)
	for _, r := range healthyRegions {
		r.Load += loadPerRegion
	}

	return nil
}

// CustomerJourneyMonitor monitors customer journeys
type CustomerJourneyMonitor struct {
	journeys map[string]*Journey
	mu       sync.RWMutex
}

// Journey represents a customer journey
type Journey struct {
	JourneyID    string
	CustomerID   string
	Events       []*JourneyEvent
	StartTime    time.Time
	LastActivity time.Time
	Completed    bool
}

// JourneyEvent represents an event in a journey
type JourneyEvent struct {
	EventType   string
	Timestamp   time.Time
	ServiceName string
	TraceID     string
	Success     bool
	Latency     time.Duration
}

// NewCustomerJourneyMonitor creates a new customer journey monitor
func NewCustomerJourneyMonitor() *CustomerJourneyMonitor {
	return &CustomerJourneyMonitor{
		journeys: make(map[string]*Journey),
	}
}

// StartJourney starts a new customer journey
func (cjm *CustomerJourneyMonitor) StartJourney(journeyID, customerID string) {
	cjm.mu.Lock()
	defer cjm.mu.Unlock()

	cjm.journeys[journeyID] = &Journey{
		JourneyID:    journeyID,
		CustomerID:   customerID,
		Events:       make([]*JourneyEvent, 0),
		StartTime:    time.Now(),
		LastActivity: time.Now(),
	}
}

// RecordEvent records an event in a journey
func (cjm *CustomerJourneyMonitor) RecordEvent(journeyID string, event *JourneyEvent) {
	cjm.mu.Lock()
	defer cjm.mu.Unlock()

	journey, exists := cjm.journeys[journeyID]
	if !exists {
		return
	}

	journey.Events = append(journey.Events, event)
	journey.LastActivity = time.Now()
}
