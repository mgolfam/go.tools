package performance

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestLatencyPredictor(t *testing.T) {
	predictor := NewLatencyPredictor(100)

	// Add samples
	for i := 0; i < 100; i++ {
		predictor.AddSample(float64(i))
	}

	p99 := predictor.PredictP99()
	assert.Greater(t, p99, 90.0)

	p999 := predictor.PredictP999()
	assert.Greater(t, p999, p99)
}

func TestQueueDelayMonitor(t *testing.T) {
	monitor := NewQueueDelayMonitor()

	monitor.RegisterQueue("test-queue", 1000)
	monitor.RecordEnqueue("test-queue", 50)
	monitor.RecordDequeue("test-queue", 10*time.Millisecond)

	metrics := monitor.GetMetrics("test-queue")
	assert.NotNil(t, metrics)
	assert.Equal(t, uint64(1), metrics.Enqueued)
	assert.Equal(t, uint64(1), metrics.Dequeued)
}

func TestLoadAwareAutoscaler(t *testing.T) {
	autoscaler := NewLoadAwareAutoscaler(2, 10, 0.7)

	autoscaler.UpdateLoad(0.9)
	replicas := autoscaler.Scale()

	assert.GreaterOrEqual(t, replicas, int32(2))
	assert.LessOrEqual(t, replicas, int32(10))
}

func TestPeakLoadPredictor(t *testing.T) {
	predictor := NewPeakLoadPredictor()

	// Record load for hour 12
	predictor.RecordLoad(100.0)
	predictor.RecordLoad(120.0)
	predictor.RecordLoad(110.0)

	predicted := predictor.PredictPeakLoad(12)
	assert.Greater(t, predicted, 120.0) // Should be max * 1.2
}

func TestCPUHeadroomPredictor(t *testing.T) {
	predictor := NewCPUHeadroomPredictor(10)

	predictor.RecordCPUUsage(30.0)
	predictor.RecordCPUUsage(40.0)
	predictor.RecordCPUUsage(35.0)

	headroom := predictor.PredictHeadroom()
	assert.Greater(t, headroom, 0.0)
	assert.Less(t, headroom, 100.0)
}

func TestMemoryFragmentationMonitor(t *testing.T) {
	monitor := NewMemoryFragmentationMonitor()

	monitor.RecordMemoryStats(1000, 700)

	fragmentation := monitor.GetFragmentation()
	assert.Equal(t, 30.0, fragmentation)
}

func TestNetworkJitterDetector(t *testing.T) {
	detector := NewNetworkJitterDetector(100)

	detector.RecordLatency(10 * time.Millisecond)
	detector.RecordLatency(20 * time.Millisecond)
	detector.RecordLatency(15 * time.Millisecond)

	jitter := detector.CalculateJitter()
	assert.Greater(t, jitter, time.Duration(0))
}

func TestMQBrokerMonitor(t *testing.T) {
	monitor := NewMQBrokerMonitor()

	monitor.UpdateMetrics("test-topic", 1000.0, 800.0, 200)

	metrics := monitor.GetMetrics("test-topic")
	assert.NotNil(t, metrics)
	assert.Equal(t, 1000.0, metrics.ProducerRate)
	assert.True(t, metrics.BackpressureDetected)
}

func TestCongestionMonitor(t *testing.T) {
	monitor := NewCongestionMonitor()

	monitor.UpdateMetrics(1000.0, 0.05, 500*time.Millisecond)

	level := monitor.GetCongestionLevel()
	assert.GreaterOrEqual(t, level, 0.0)
	assert.LessOrEqual(t, level, 1.0)
}

func TestSystemPressureIndex(t *testing.T) {
	spi := NewSystemPressureIndex()

	spi.UpdateMetrics(50.0, 60.0, 10.0, 40.0, 30.0)

	pressure := spi.GetPressureIndex()
	assert.Greater(t, pressure, 0.0)
	assert.Less(t, pressure, 100.0)

	level := spi.GetPressureLevel()
	assert.Contains(t, []string{"low", "medium", "high", "critical"}, level)

	assert.False(t, spi.IsOverloaded())
}
