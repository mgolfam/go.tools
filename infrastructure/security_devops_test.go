package infrastructure

import (
	"net"
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestIDSEngine(t *testing.T) {
	ids := NewIDSEngine()
	assert.NotNil(t, ids)

	rule := IDSRule{
		ID:       "rule1",
		Pattern:  regexp.MustCompile("attack"),
		Action:   "alert",
		Severity: 5,
	}

	ids.AddRule(rule)

	srcIP := net.ParseIP("192.168.1.1")
	dstIP := net.ParseIP("192.168.1.2")

	// Should allow normal traffic
	allowed := ids.InspectPacket(srcIP, dstIP, []byte("normal data"))
	assert.True(t, allowed)

	// Should detect attack
	allowed = ids.InspectPacket(srcIP, dstIP, []byte("attack payload"))
	assert.True(t, allowed) // Alert, not block

	anomalies := ids.GetAnomalies()
	assert.Len(t, anomalies, 1)
}

func TestConfigManager(t *testing.T) {
	cm := NewConfigManager()
	assert.NotNil(t, cm)

	config := map[string]interface{}{
		"key1": "value1",
		"key2": 42,
	}

	err := cm.LoadConfig(config)
	assert.NoError(t, err)

	current := cm.GetConfig()
	assert.NotNil(t, current)
	assert.Equal(t, "value1", current.Data["key1"])
}

func TestConfigManagerWatch(t *testing.T) {
	cm := NewConfigManager()
	watcher := cm.Watch()

	config := map[string]interface{}{
		"test": "value",
	}

	go cm.LoadConfig(config)

	select {
	case newConfig := <-watcher:
		assert.NotNil(t, newConfig)
		assert.Equal(t, "value", newConfig.Data["test"])
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for config update")
	}
}

func TestKeyRotationService(t *testing.T) {
	krs := NewKeyRotationService(100 * time.Millisecond)
	assert.NotNil(t, krs)

	err := krs.GenerateKey()
	assert.NoError(t, err)

	key, err := krs.GetCurrentKey()
	assert.NoError(t, err)
	assert.NotNil(t, key)
	assert.True(t, key.Active)
}

func TestJWTValidator(t *testing.T) {
	jv := NewJWTValidator()
	assert.NotNil(t, jv)

	valid, err := jv.ValidateToken("test.token.here")
	assert.NoError(t, err)
	assert.True(t, valid)

	jv.InvalidateCache()

	jv.RotateKeys()
}

func TestSIEMCollector(t *testing.T) {
	sc := NewSIEMCollector()
	assert.NotNil(t, sc)

	event := LogEvent{
		Timestamp: time.Now(),
		Service:   "api",
		Level:     "info",
		Message:   "Test log",
		Metadata:  make(map[string]string),
	}

	sc.CollectLog(event)

	time.Sleep(50 * time.Millisecond)

	events := sc.GetEvents()
	assert.GreaterOrEqual(t, len(events), 1)

	queried := sc.QueryEvents("api", time.Now().Add(-time.Hour))
	assert.GreaterOrEqual(t, len(queried), 1)
}

func TestDDoSMitigator(t *testing.T) {
	dm := NewDDoSMitigator(10, time.Second)
	assert.NotNil(t, dm)

	// Allow first 10 requests
	for i := 0; i < 10; i++ {
		allowed := dm.CheckRequest("192.168.1.1")
		assert.True(t, allowed)
	}

	// 11th request should be blocked
	allowed := dm.CheckRequest("192.168.1.1")
	assert.False(t, allowed)

	stats := dm.GetStats()
	assert.Greater(t, stats["192.168.1.1"], int64(10))
}

func TestMultiTenantLogPipeline(t *testing.T) {
	mtlp := NewMultiTenantLogPipeline()
	assert.NotNil(t, mtlp)

	mtlp.RegisterTenant("tenant1", 100)

	event := LogEvent{
		Timestamp: time.Now(),
		Service:   "api",
		Level:     "info",
		Message:   "Test log",
		Metadata:  make(map[string]string),
	}

	err := mtlp.Log("tenant1", event)
	assert.NoError(t, err)

	logs, err := mtlp.GetLogs("tenant1")
	assert.NoError(t, err)
	assert.Len(t, logs, 1)
}

func TestPCAPAnalyzer(t *testing.T) {
	pa := NewPCAPAnalyzer()
	assert.NotNil(t, pa)

	packet := PCAPPacket{
		Timestamp:   time.Now(),
		SrcIP:       net.ParseIP("192.168.1.1"),
		DstIP:       net.ParseIP("192.168.1.2"),
		SrcPort:     12345,
		DstPort:     80,
		Protocol:    "TCP",
		Payload:     []byte("GET / HTTP/1.1"),
		PayloadSize: 14,
	}

	pa.AddPacket(packet)

	packets := pa.GetPackets()
	assert.Len(t, packets, 1)

	stream := pa.GetStream(packet.SrcIP, packet.SrcPort, packet.DstIP, packet.DstPort)
	assert.NotNil(t, stream)
	assert.Equal(t, []byte("GET / HTTP/1.1"), stream.Data)
}

func TestPrometheusExporter(t *testing.T) {
	pe := NewPrometheusExporter()
	assert.NotNil(t, pe)

	labels := map[string]string{
		"service": "api",
		"env":     "prod",
	}

	pe.RecordMetric("requests_total", 100, labels)

	output := pe.Export()
	assert.Contains(t, output, "requests_total")
	assert.Contains(t, output, "service=\"api\"")
}

func TestObservabilitySystem(t *testing.T) {
	os := NewObservabilitySystem()
	assert.NotNil(t, os)

	// Test metrics
	os.RecordMetric("cpu_usage", 75.5, map[string]string{"host": "server1"})

	// Test logs
	event := LogEvent{
		Timestamp: time.Now(),
		Service:   "api",
		Level:     "info",
		Message:   "Request processed",
		Metadata:  make(map[string]string),
	}
	os.LogEvent(event)

	// Wait for async log processing
	time.Sleep(50 * time.Millisecond)

	// Test traces
	os.StartTrace("trace123")
	os.AddSpan("trace123", Span{
		SpanID:    "span1",
		Operation: "http.request",
		Duration:  100 * time.Millisecond,
	})

	// Test alerts
	alert := Alert{
		ID:        "alert1",
		Severity:  "high",
		Message:   "CPU usage above threshold",
		Timestamp: time.Now(),
	}
	os.RaiseAlert(alert)

	// Verify
	metrics := os.GetMetrics()
	assert.Contains(t, metrics, "cpu_usage")

	logs := os.GetLogs()
	assert.GreaterOrEqual(t, len(logs), 1)

	alerts := os.GetAlerts()
	assert.Len(t, alerts, 1)
}

func TestEncryptLog(t *testing.T) {
	key := make([]byte, 32)
	data := []byte("sensitive log data")

	encrypted, err := EncryptLog(data, key)
	assert.NoError(t, err)
	assert.NotEmpty(t, encrypted)
}

func TestComputeHash(t *testing.T) {
	data := []byte("test data")
	hash := ComputeHash(data)
	assert.NotEmpty(t, hash)

	// Same data should produce same hash
	hash2 := ComputeHash(data)
	assert.Equal(t, hash, hash2)
}

func TestExportToJSON(t *testing.T) {
	data := map[string]interface{}{
		"key1": "value1",
		"key2": 42,
	}

	json, err := ExportToJSON(data)
	assert.NoError(t, err)
	assert.Contains(t, json, "key1")
	assert.Contains(t, json, "value1")
}
