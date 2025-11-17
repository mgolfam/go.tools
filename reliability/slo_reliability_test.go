package reliability

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSLOManager(t *testing.T) {
	manager := NewSLOManager()

	slo := &SLO{
		Name:               "api",
		TargetAvailability: 0.999,
		TargetLatencyP99:   100 * time.Millisecond,
		ErrorBudget:        1.0,
		BudgetWindow:       24 * time.Hour,
	}

	manager.RegisterSLO("api", slo)

	// Record requests
	manager.RecordRequest("api", true, 50*time.Millisecond)
	manager.RecordRequest("api", true, 60*time.Millisecond)
	manager.RecordRequest("api", false, 200*time.Millisecond)

	status, err := manager.GetSLOStatus("api")
	require.NoError(t, err)
	assert.NotNil(t, status)
	assert.Equal(t, uint64(3), status.TotalRequests)
	assert.Equal(t, uint64(2), status.SuccessRequests)
}

func TestCanaryDeployment(t *testing.T) {
	manager := NewSLOManager()
	canary := NewCanaryDeployment(manager)

	slo := &SLO{
		Name:               "canary",
		TargetAvailability: 0.99,
		ErrorBudget:        1.0,
		BudgetWindow:       time.Hour,
	}

	manager.RegisterSLO("canary", slo)

	// Record successful requests
	for i := 0; i < 100; i++ {
		manager.RecordRequest("canary", true, 50*time.Millisecond)
	}

	traffic := canary.GetCanaryTraffic()
	assert.Greater(t, traffic, 0.0)
}

func TestErrorBudgetRouter(t *testing.T) {
	router := NewErrorBudgetRouter()

	router.UpdateRegionHealth("us-east-1", 0.8, 100*time.Millisecond)
	router.UpdateRegionHealth("us-west-1", 0.5, 150*time.Millisecond)

	selected := router.SelectRegion()
	assert.NotEmpty(t, selected)
}

func TestReliabilityRiskScorer(t *testing.T) {
	scorer := NewReliabilityRiskScorer()

	score := scorer.CalculateRisk("test-service", 0.99, 100.0, 5)
	assert.NotNil(t, score)
	assert.Greater(t, score.OverallRisk, 0.0)
	assert.Less(t, score.OverallRisk, 1.0)
}

func TestMTBFMTTRCalculator(t *testing.T) {
	calc := NewMTBFMTTRCalculator()

	incident := &Incident{
		ServiceName: "test-service",
		StartTime:   time.Now(),
		EndTime:     time.Now().Add(30 * time.Minute),
		Duration:    30 * time.Minute,
		Resolved:    true,
	}

	calc.RecordIncident(incident)

	mttr := calc.CalculateMTTR("test-service")
	assert.Equal(t, 30*time.Minute, mttr)
}

func TestCustomerJourneyMonitor(t *testing.T) {
	monitor := NewCustomerJourneyMonitor()

	monitor.StartJourney("journey-1", "customer-123")

	event := &JourneyEvent{
		EventType:   "search",
		Timestamp:   time.Now(),
		ServiceName: "search-service",
		Success:     true,
	}

	monitor.RecordEvent("journey-1", event)

	journey := monitor.journeys["journey-1"]
	assert.NotNil(t, journey)
	assert.Len(t, journey.Events, 1)
}
