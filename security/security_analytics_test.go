package security

import (
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestSIEMPipeline(t *testing.T) {
	siem := NewSIEMPipeline()
	assert.NotNil(t, siem)

	rule := &AlertRule{
		ID:   "rule1",
		Name: "Test Rule",
		Condition: func(e *SecurityEvent) bool {
			return e.Severity > 5
		},
		Severity: 5,
	}

	siem.AddRule(rule)
	assert.Len(t, siem.rules, 1)
}

func TestTCPStreamReconstructor(t *testing.T) {
	tsr := NewTCPStreamReconstructor()
	assert.NotNil(t, tsr)

	srcIP := net.ParseIP("192.168.1.1")
	dstIP := net.ParseIP("192.168.1.2")

	tsr.AddPacket(srcIP, 12345, dstIP, 80, 1000, []byte("test data"))
	assert.Len(t, tsr.streams, 1)
}

func TestOTelCollector(t *testing.T) {
	collector := NewOTelCollector()
	assert.NotNil(t, collector)

	metric := &OTelMetric{
		Name:      "test.metric",
		Value:     42.0,
		Timestamp: time.Now(),
	}

	collector.CollectMetric(metric)
}

func TestAnomalyDetector(t *testing.T) {
	detector := NewAnomalyDetector()
	assert.NotNil(t, detector)

	// Create baseline with varying values
	for i := 0; i < 100; i++ {
		detector.UpdateBaseline("metric1", 100.0+float64(i%10))
	}

	// Test with normal value
	isAnomaly := detector.IsAnomaly("metric1", 105.0, 3.0)
	assert.False(t, isAnomaly)

	// Test with anomalous value
	isAnomaly = detector.IsAnomaly("metric1", 1000.0, 3.0)
	assert.True(t, isAnomaly)
}

func TestDLPMonitor(t *testing.T) {
	dlp := NewDLPMonitor()
	assert.NotNil(t, dlp)

	data := []byte("sensitive data")
	violated, _ := dlp.InspectData(data, "test-source")
	assert.False(t, violated) // No rules yet
}

func TestSecretsManager(t *testing.T) {
	masterKey := make([]byte, 32)
	sm := NewSecretsManager(masterKey)
	assert.NotNil(t, sm)

	err := sm.StoreSecret("secret1", []byte("my secret data"))
	assert.NoError(t, err)
}

func TestVulnerabilityScanner(t *testing.T) {
	scanner := NewVulnerabilityScanner()
	assert.NotNil(t, scanner)
}

func TestIDSRuleEngine(t *testing.T) {
	ids := NewIDSRuleEngine()
	assert.NotNil(t, ids)
}

func TestLogAggregator(t *testing.T) {
	aggregator := NewLogAggregator()
	assert.NotNil(t, aggregator)

	entry := &LogEntry{
		Timestamp: time.Now(),
		Node:      "node1",
		TraceID:   "trace123",
		Service:   "api",
		Message:   "Test log",
	}

	aggregator.CollectLog(entry)
}
