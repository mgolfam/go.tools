package logging

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestStructuredLogger(t *testing.T) {
	logger := NewStructuredLogger("test-service", "dev")

	fields := map[string]interface{}{
		"user_id": "12345",
		"action":  "login",
	}

	logger.Log(InfoLevel, "User logged in", fields)

	assert.Len(t, logger.entries, 1)
	assert.Equal(t, InfoLevel, logger.entries[0].Level)
	assert.Equal(t, "test-service", logger.entries[0].ServiceName)
}

func TestLogRedactor(t *testing.T) {
	redactor := NewLogRedactor()

	text := "User credit card: 1234-5678-9012-3456"
	redacted := redactor.Redact(text)

	assert.Contains(t, redacted, "[REDACTED-credit_card]")
	assert.NotContains(t, redacted, "1234-5678-9012-3456")
}

func TestLogIngestionPipeline(t *testing.T) {
	pipeline := NewLogIngestionPipeline(4, 1000)
	pipeline.Start()

	entry := &LogEntry{
		Level:       InfoLevel,
		ServiceName: "test",
		Message:     "test message",
	}

	err := pipeline.Ingest(entry)
	assert.NoError(t, err)
}

func TestTamperEvidentLogger(t *testing.T) {
	logger := NewTamperEvidentLogger()

	entry1 := &LogEntry{
		Level:   InfoLevel,
		Message: "First log",
	}

	entry2 := &LogEntry{
		Level:   InfoLevel,
		Message: "Second log",
	}

	logger.Log(entry1)
	logger.Log(entry2)

	valid, err := logger.VerifyIntegrity()
	assert.NoError(t, err)
	assert.True(t, valid)
}

func TestDynamicVerbosityTuner(t *testing.T) {
	tuner := NewDynamicVerbosityTuner()

	tuner.SetVerbosity("tenant-1", WarnLevel)

	// Debug should not be logged
	assert.False(t, tuner.ShouldLog("tenant-1", DebugLevel))

	// Error should be logged
	assert.True(t, tuner.ShouldLog("tenant-1", ErrorLevel))
}
